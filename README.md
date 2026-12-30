# nexus_cluster

[![demo](https://github.com/apollo-2006/nexus_cluster/actions/workflows/pages.yml/badge.svg)](https://github.com/apollo-2006/nexus_cluster/actions/workflows/pages.yml)
[![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

The Raft consensus algorithm in Python: leader election, log replication and a replicated
key-value store, running as a cluster of processes over TCP. Written to understand how
machines that can crash, stall and lose messages still agree on one ordering of events.

**[Break it in your browser →](https://apollo-2006.github.io/nexus_cluster/)** Five nodes
running `core/raft.py` under Pyodide on a simulated network. Crash the leader, partition
nodes, turn up message loss, and write keys while it happens; the logs, terms, election
timers and every message in flight are drawn live. Partition the leader and then read from
it: the read is refused rather than answered from a copy the rest of the cluster has moved
past.

## What Raft has to solve

A cluster needs one leader, and every node has to agree on which one it is, without any
node being able to tell a crashed peer from a slow one. Raft's answer is terms and
timeouts: time is divided into numbered terms with at most one leader each, and a node
that hears nothing for long enough assumes the leader is gone and stands for election.
Once there is a leader, it alone appends to the log, and an entry is committed once a
majority has stored it.

## Design

`core/raft.py` is the whole algorithm, and it does no I/O. A `RaftNode` never reads the
clock, sleeps or opens a socket: time comes in through `tick(now)`, messages come in
through `handle_request` and `handle_response`, and messages to send come back out. That
one decision is what lets the same file run in three places:

* `core/node.py` drives it with asyncio time and the TCP transport, as a real process.
* `tests/test_raft.py` drives it with a virtual clock and a lossy in-memory network.
* `web/sim.py` drives it inside a browser for the demo.

## How it works

* **Elections.** A follower that hears no valid leader within a randomized 1.5 to 3 second
  timeout becomes a candidate: it increments the term, votes for itself and asks every
  peer for a vote. A fresh timeout is drawn for every election. A fixed one makes two
  nodes that split a vote wake in the same order next term and split it again.
* **Pre-vote.** Before any of that, the node asks every peer whether it *would* vote for
  it in the next term, without moving to that term or casting anything. A peer says yes
  only if the asker's log is at least as up to date as its own and it has not heard from a
  leader for a minimum election timeout. Only a majority of yeses starts the real
  election. Without it, a node cut off on its own times out again and again, raises its
  term each time, and when it reconnects the first message it sends makes a healthy leader
  step down. Section 9.6 of Ongaro's thesis.
* **Voting.** A node grants at most one vote per term, and only to a candidate whose log
  is at least as up to date as its own (a later last term, or the same term and at least
  as long). That rule is why an elected leader always already holds every committed entry.
* **Terms.** Any message carrying a higher term makes the receiver adopt it and step down
  to follower. A stale leader learns it has been replaced the moment it hears from the
  new term.
* **Replication.** The leader sends `AppendEntries` with the entries from each follower's
  `next_index` on, plus the index and term of the entry just before them. A follower whose
  log does not contain that entry rejects the request with a hint of where to back up to,
  and the leader retries immediately rather than waiting a heartbeat. Accepted entries are
  appended, truncating only at the first entry that actually conflicts, so a delayed,
  shorter request cannot erase entries a newer one already added.
* **Commitment.** The leader commits the highest index stored on a majority, but only by
  counting replicas of an entry from its own term (Figure 8 of the paper). An older entry
  can sit on a majority and still be overwritten by a future leader. Each new leader
  appends a no-op in its term so that inherited entries commit without waiting for a
  client write.
* **Persistence.** Term, vote and log reach stable storage *before* the node answers the
  RPC that changed them. Both halves matter: a node that forgets a vote can vote twice in
  one term and elect two leaders, and a node that forgets an entry it acknowledged can
  leave a committed entry held by a minority. `core/storage.py` has three backends behind
  one interface, so the algorithm itself stays free of I/O: files for a real process,
  memory for the tests, nothing at all for the browser. `core/nexus_storage.py` is a
  fourth, described below.
* **Crash and restart.** `load()` brings back term, vote, log and the latest snapshot, and
  nothing else. The node relearns the commit index from the leader and rebuilds its store
  by applying the log again from the snapshot onwards.
* **Snapshots.** Everything at or below `last_applied` has already reached the state
  machine, so `compact()` replaces that prefix of the log with a snapshot of the state.
  Without it the log is the whole history: a restart replays all of it, and a node that has
  been away is caught up one entry per round trip. When a follower needs entries that have
  been compacted away, the leader sends `InstallSnapshot` instead of `AppendEntries`, and
  the follower adopts the state wholesale.
* **Linearizable reads.** A leader cannot tell by itself that it still leads: partition it
  and it keeps its state and keeps calling itself the leader. Before answering a read it
  pins the read to the current commit index and waits for a majority to reply to a round of
  heartbeats started after that point (the read index of section 6). It also waits for its
  own no-op to commit, because a fresh leader does not yet know which inherited entries are
  committed.
* **Sending.** A write goes out to every peer as soon as the leader has it on disk rather
  than with the next heartbeat, and the client is answered the moment a majority has it.
* **Who gets a snapshot.** Only a node that has just rejected an append from the start of
  the leader's log, and one copy at a time. A node that is down rejects nothing, so it costs
  a small message per write and not a copy of the store. The node acknowledges the snapshot
  and nothing it already held past it: those entries may be left over from a leader that
  lost, and counting them would commit something no majority has.
* **Transport.** Messages are length-prefixed JSON over TCP, and every RPC is bounded by a
  timeout: a partitioned peer neither accepts nor refuses, and an unbounded wait on it
  would stall the timer meant to detect it.

## On nexus_db

`--engine nexus` puts a node's whole disk in one [nexus_db](https://github.com/apollo-2006/nexus_db),
the LSM storage engine next door: the Raft log, the vote, and the key-value store the log
drives. Build it beside this repository with `make`, or point `NEXUS_LIB` at the library.

One database rather than three files is what makes the pieces agree after a crash. The
engine has a single write-ahead log, so what survives is always a prefix of what was
written, and a batch of writes survives whole or not at all.

* **Exactly once.** Applying an entry writes its effect and its index in one batch, so a
  restart knows precisely where the store is. Those batches are not synced: the entry they
  came from already is, and the next synced write takes them down with it.
* **No snapshot to write.** The store is on disk already, so compacting the log only deletes
  the entries the store has absorbed. Writing a snapshot file costs more the more there is
  in the store; this does not. On NVMe, with 100 byte values:

  | keys in the store | snapshot file | nexus_db |
  |---|---|---|
  | 1,000 | 11.4 ms | 0.6 ms |
  | 100,000 | 34.8 ms | 0.8 ms |

* **Refusing a log that lost something.** Entries reach the log before their effects reach
  the store, so a store that is ahead of its log means the disk lost an entry the node
  acknowledged. It stops rather than rejoining the vote.

## Run a cluster

Requires Python 3.11 or newer. No dependencies, unless you add `--engine nexus`.

```bash
git clone https://github.com/apollo-2006/nexus_cluster.git
cd nexus_cluster

# five terminals, or background them
python cluster_cli.py node 1
python cluster_cli.py node 2
python cluster_cli.py node 3
python cluster_cli.py node 4
python cluster_cli.py node 5

python cluster_cli.py set color blue   # goes to whichever node is leader
python cluster_cli.py get color
python cluster_cli.py scan a m         # every key from a up to but not including m
python cluster_cli.py status           # each node's term, role, leader, log and store
```

Kill the leader's process and run `status` again: a new leader is elected within a few
seconds with every committed key intact, and writes keep working as long as three of the
five nodes are up.

## Tests

```bash
python -m unittest discover -s tests -t .
```

The tests run five nodes on a virtual clock with an in-memory network that delays, drops
and reorders messages, and can crash or partition nodes. After every simulated 5 ms they
assert Raft's safety properties: at most one leader per term, log matching, leader
completeness (every leader holds every entry committed before its term), and state
machine safety (no index applied as two different commands). Scenarios cover election,
leader failover, a minority partition that must not commit, a healed partition whose
stale leader's entries are overwritten, a restarted node catching up, and 40 seeds of
random loss, crashes and partitions that must end with every store identical.

Recovering a node in the simulation builds a *new* `RaftNode` over the same storage and
loads from it, so a test that sees a term, a vote or an entry after a crash is seeing
something that was really stored. On top of the safety properties, the suite covers the
three things a prototype usually skips: a vote that survives a restart and is not granted
twice in one term, a node caught up by `InstallSnapshot` after the entries it missed were
compacted away, and a partitioned leader that refuses a read it can no longer prove is
current. Ten more seeds run the whole chaos loop with compaction switched on.

Pre-vote has its own: a follower cut off alone for 3 seconds and then reconnected must
come back on the leader's term and leave that leader in place. Without pre-vote that
failed on every one of 100 seeds, the loner coming back 12.8 terms ahead on average; with
it, on none. Over the 40 chaos seeds the highest term reached falls from 20.7 to 4.4 on
average.

To check the tests can fail, each safety rule was deleted from `raft.py` in turn: voting
twice per term, skipping the up-to-date log check, accepting stale-term `AppendEntries`,
skipping the previous-entry consistency check, dropping the new-leader no-op, using a
fixed election timeout, committing old-term entries by count, and truncating logs
unconditionally. Pre-vote was checked the same way later: going straight to an election
fails the reconnect test, and so does granting a pre-vote while a leader is still heard. The random simulation caught six of the eight. The last two need
message orderings it almost never produces, so each has a direct test on hand-built
state, and all eight are now caught.

### Killing real processes

Everything above calls `RaftNode` directly, so none of it can see a mistake in the server
around it. `tests/kill.py` runs five processes on real sockets and disks and sends them
`SIGKILL` at random, the leader more often than chance and sometimes all five at once,
while clients write and read. Each key has one writer and its values only grow, which turns
linearizability into arithmetic: a read returns at least the last value acknowledged before
it started, at most the last one sent before it ended, and never less than a read that
finished before it began.

```bash
python -m tests.kill --engine nexus --seconds 40 --seed 11
```

Six runs of 40 seconds, three on each engine, all five nodes sharing one NVMe drive: 338
kills and 72,195 acknowledged writes, none lost and no stale read. A write takes about 9 ms
at the median while this is going on, and between 14 and 37 ms at p99 depending on the run. The harness works in the temporary
directory, so set `TMPDIR` to a real disk if yours is in memory.

It was written after reading the server turned up bugs that 25 passing tests had nothing
to say about. `InstallSnapshot` was never routed, so a node that fell behind a compaction
came back to 0 of 151 keys and stayed there. An entry appended after a torn one was lost at
the next restart, acknowledged or not. A crash between writing a snapshot and trimming the
log counted the same entries twice. Each of the three has a test, and as with the safety
rules, each fix was taken out again to see its test fail. The socket also opened before the
vote had been read back, a window too short for any of this to hit. The address is claimed
first now, so a node started twice stops before it touches any files, and nothing is
answered until the vote has been read.

`kill -9` leaves the page cache alone, so none of this shows what a power cut would do.
nexus_db simulates one in its own tests, by cutting its logs back to their last sync. For
the file storage the order of the syncs is argued for in the comments, not tested.

## Layout

```
core/raft.py              the algorithm: pre-vote, elections, replication, commitment, snapshots
core/raft_rpc.py          PreVote / RequestVote / AppendEntries / InstallSnapshot payloads
core/storage.py           stable storage: files, memory, or nothing
core/nexus_storage.py     stable storage and the store itself, in one nexus_db
core/nexus.py             the nexus_db shared library through ctypes
core/state_machine.py     the key-value store the log drives
core/node.py              RaftNode as an asyncio TCP server, plus client commands
network/tcp_transport.py  length-prefixed JSON RPC with bounded timeouts
cluster_cli.py            start a node, or set/get/status against the cluster
tests/test_raft.py        deterministic simulation and safety checks
tests/test_storage.py     what each storage holds after a crash
tests/kill.py             real processes under kill -9
web/                      the Pyodide demo
```

## Known limits

* **Fixed membership.** Five nodes on hardcoded ports; no joint consensus for adding or
  removing one.
* **Pre-vote makes failover a little slower.** One extra round trip, and a peer that heard
  the old leader's last heartbeat a few milliseconds later than the node that timed out
  says no, so that node waits out another timeout. In the simulation with 150 to 300 ms
  timeouts, a crashed leader is replaced in 210 ms at the median and 420 ms at p95,
  against 185 and 300 without it. There is no check-quorum either: a leader cut off from
  the majority keeps believing it leads until it hears a higher term, though it can
  neither commit nor answer a read.
* **Snapshots are sent whole.** The paper chunks `InstallSnapshot`; here the state goes in
  one message, which is fine while a state machine is a few thousand keys and would not be
  beyond that.
* **A log truncation rewrites the file.** This is the file storage only. Appends are appended and fsynced, but the rare
  case of a new leader overwriting entries this node never committed rewrites the log
  whole. Honest at these sizes, wrong at real ones.
* **One connection per RPC.** Simple and bounded, but a connection pool would cut
  heartbeat overhead considerably.
* **Writes are not batched.** Each one is its own log entry and its own sync, and the sync
  blocks the node's event loop while the device works.
* **Retries are not deduplicated.** A client that times out cannot know whether its write
  committed. Sending a `SET` again is harmless; an increment would not be.

## License

MIT. See [LICENSE](LICENSE).

## Author

**Abir Deol** · [abirdeol.tech](https://abirdeol.tech)
