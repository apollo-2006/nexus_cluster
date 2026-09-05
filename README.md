# nexus_cluster

An implementation of the Raft consensus algorithm in Python, written to understand how a
cluster of machines agrees on a single ordering of events when any of them can fail.

> **Status: partial.** Election timing and the candidate state machine run. The RPC
> encoding, the TCP transport and the replicated state machine are each implemented and
> individually correct, but `RaftNode` does not call them yet — `request_vote_rpc` is
> still a stub that grants every vote. A node will therefore elect itself and stay
> leader; it is not yet a working cluster. See [Wiring it up](#wiring-it-up).

## What Raft has to solve

A cluster needs one leader and needs every node to agree on which one it is, without a
node ever being able to tell the difference between a peer that has crashed and a peer
that is merely slow. Raft's answer is terms and timeouts: time is divided into numbered
terms, each with at most one leader, and a node that hears nothing for long enough
assumes the leader is gone and stands for election itself.

## What is implemented

* **Randomized election timeouts** (`core/node.py`). Each node waits a random 1.5–3.0s
  for a heartbeat before standing for election, and draws a *fresh* timeout each time.
  A fixed timeout means two nodes that split a vote wake in the same order every term
  and split it again indefinitely.
* **Candidate state transitions.** A node moves follower → candidate → leader, or steps
  back down to follower when it fails to win, so the next timeout starts a clean election
  rather than continuing a lost one.
* **Majority arithmetic.** A candidate needs `⌊N/2⌋ + 1` votes over the full cluster
  size, counting its own vote for itself.
* **RPC payloads** (`core/raft_rpc.py`). `RequestVote` and `AppendEntries` built to the
  field layout in the paper, JSON encoded.
* **TCP transport** (`network/tcp_transport.py`). An asyncio server and client for
  inter-node RPCs. Every call is bounded by a timeout, because a partitioned peer
  neither accepts nor refuses — it simply never answers, and an unbounded await there
  stalls the election timer that is supposed to detect it.
* **Replicated state machine** (`core/state_machine.py`). An append-only log over a
  key-value store, with 1-based log indices as in the paper, applying entries in order
  once they commit.

## Run

Requires Python 3.11 or newer (`asyncio.timeout`).

```bash
git clone https://github.com/apollo-2006/nexus_cluster.git
cd nexus_cluster

python cluster_cli.py 1        # node id, 1 through 5
```

Each node is its own process. The topology is hardcoded as nodes 1–5 at the top of
`cluster_cli.py`.

## Wiring it up

What remains, roughly in order:

1. Give `RaftNode` a `TCPTransport` and a per-node port, and serve incoming RPCs.
2. Replace the `request_vote_rpc` stub with a real `RaftRPC.request_vote` over that
   transport, fanned out concurrently with `asyncio.gather` rather than awaited serially.
3. Implement the receiver side: grant a vote only if the candidate's term is at least
   ours, we have not already voted this term, and the candidate's log is at least as
   up to date as ours.
4. Reset `last_heartbeat` on a valid `AppendEntries`, which is what actually stops a
   follower from timing out under a live leader.
5. Step down to follower whenever any RPC carries a term higher than ours.
6. Frame messages properly. Both sides currently `read(4096)` once, which assumes one
   RPC arrives in one TCP segment. It does not in general; a length prefix is needed.

## Layout

```
cluster_cli.py            entry point, topology, argument validation
core/node.py              election timing, terms, state transitions
core/raft_rpc.py          RequestVote / AppendEntries payloads
core/state_machine.py     replicated log and key-value store
network/tcp_transport.py  asyncio TCP server and bounded RPC client
```

## Author

**Abir Deol**
