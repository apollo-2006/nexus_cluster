"""
The Raft consensus algorithm, as a state machine with no I/O.

A RaftNode never sleeps, never opens a socket and never reads the clock. Time is
passed in (`tick(now)`), messages are passed in (`handle_request`,
`handle_response`), and messages to send are returned. That is what lets the same
code run behind the asyncio TCP transport in node.py, inside a deterministic
simulation in the tests, and in a browser under Pyodide.

Everything here follows Figure 2 of the Raft paper (Ongaro and Ousterhout, 2014).
Log indices are 1-based; index 0 is the empty log, with term 0.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any, Callable

from core.raft_rpc import RaftRPC
from core.state_machine import StateMachine
from core.storage import NullStorage, Storage

FOLLOWER, PRE_CANDIDATE, CANDIDATE, LEADER = "follower", "pre-candidate", "candidate", "leader"

Message = dict[str, Any]

# Every request handle_request answers. Drivers route on this rather than a list
# of their own, so a new RPC cannot reach the tests and get lost on the network.
REQUESTS = ("PreVote", "RequestVote", "AppendEntries", "InstallSnapshot")


@dataclass
class Timing:
    election_min: float = 1.5   # seconds without a leader before standing for election
    election_max: float = 3.0
    heartbeat: float = 0.5      # leader's AppendEntries interval; well under election_min


@dataclass
class LogEntry:
    term: int
    command: dict[str, Any]


@dataclass
class RaftNode:
    node_id: int
    peers: list[int]
    timing: Timing = field(default_factory=Timing)
    rng: random.Random = field(default_factory=random.Random)
    on_apply: Callable[[int, dict[str, Any]], None] | None = None
    # Where the persistent state goes. NullStorage remembers nothing, which is what
    # the browser demo wants; the server uses FileStorage and the tests
    # MemoryStorage, so a recovered node really does come back with what it stored.
    storage: Storage = field(default_factory=NullStorage)
    # Builds the store the log drives, empty or as the disk has it.
    state_machine: Callable[[], StateMachine] = StateMachine

    # Persistent state: on stable storage before this node answers the RPC that
    # changed it. restart() keeps it and discards everything else.
    current_term: int = 0
    voted_for: int | None = None
    log: list[LogEntry] = field(default_factory=list)
    # Everything at or below snapshot_index has been applied and thrown away; the
    # state it produced is in the state machine instead. The log holds indices
    # snapshot_index + 1 onwards.
    snapshot_index: int = 0
    snapshot_term: int = 0
    # Entries to keep past the last applied one before compacting. Zero never
    # compacts, which is what the browser demo and most tests want.
    snapshot_threshold: int = 0

    # Volatile state.
    state: str = FOLLOWER
    leader_id: int | None = None
    commit_index: int = 0
    last_applied: int = 0
    votes: set[int] = field(default_factory=set)
    next_index: dict[int, int] = field(default_factory=dict)
    match_index: dict[int, int] = field(default_factory=dict)
    # Peers with a snapshot on its way to them, and when to give up on it.
    snapshot_deadline: dict[int, float] = field(default_factory=dict)
    election_deadline: float = 0.0
    # When a leader of the current term was last heard from. A node that heard one
    # less than election_min ago turns pre-votes down: as far as it knows the
    # leader is fine, and whoever is asking is the one that has lost touch.
    last_leader_contact: float = float("-inf")
    next_heartbeat: float = 0.0
    kv: StateMachine = field(default_factory=StateMachine)

    # What still has to reach storage before the next reply goes out.
    _state_dirty: bool = False
    _log_dirty_from: int | None = None

    # Leader state for linearizable reads. A round is one batch of heartbeats whose
    # replies prove this node was still the leader when the round started.
    _read_round: int = 0
    _read_acks: set[int] = field(default_factory=set)
    _read_confirmed: int = 0
    _next_read_id: int = 0
    _pending_reads: dict[int, tuple[int, int]] = field(default_factory=dict)  # id -> (round, index)

    # ------------------------------------------------------------------ helpers

    @property
    def cluster_size(self) -> int:
        return len(self.peers) + 1

    @property
    def majority(self) -> int:
        return self.cluster_size // 2 + 1

    def last_log_index(self) -> int:
        return self.snapshot_index + len(self.log)

    def entry_at(self, index: int) -> LogEntry | None:
        """The entry at a 1-based log index, or None if a snapshot swallowed it."""
        position = index - self.snapshot_index - 1
        if position < 0 or position >= len(self.log):
            return None
        return self.log[position]

    def term_at(self, index: int) -> int:
        if index <= 0:
            return 0
        if index == self.snapshot_index:
            return self.snapshot_term
        entry = self.entry_at(index)
        return entry.term if entry else 0

    def reset_election_timer(self, now: float) -> None:
        # A fresh random timeout every time. A fixed one means two nodes that split
        # a vote wake in the same order next term and split it again.
        self.election_deadline = now + self.rng.uniform(self.timing.election_min, self.timing.election_max)

    def start(self, now: float) -> None:
        self.reset_election_timer(now)

    # ------------------------------------------------------------- persistence

    def _mark_state_dirty(self) -> None:
        self._state_dirty = True

    def _mark_log_dirty(self, first_index: int) -> None:
        self._log_dirty_from = first_index if self._log_dirty_from is None else min(self._log_dirty_from, first_index)

    def _flush(self) -> None:
        """Push everything dirty to storage. Called before any reply leaves."""
        if self._state_dirty:
            self.storage.save_state(self.current_term, self.voted_for)
            self._state_dirty = False
        if self._log_dirty_from is not None:
            first = self._log_dirty_from
            entries = [{"term": e.term, "command": e.command} for e in self.log[first - self.snapshot_index - 1:]]
            self.storage.save_log(first, entries, self.snapshot_index)
            self._log_dirty_from = None

    def load(self, now: float) -> None:
        """Come back from storage: term, vote and log, then start the timer."""
        saved = self.storage.load()
        self.current_term = saved.term
        self.voted_for = saved.voted_for
        self.log = [LogEntry(e["term"], e["command"]) for e in saved.entries]
        self.state = FOLLOWER
        self.leader_id = None
        self.last_leader_contact = float("-inf")
        self.kv = self.state_machine()
        self.snapshot_index, self.snapshot_term = saved.snapshot_index, saved.snapshot_term
        if saved.snapshot is not None:
            # The snapshot is the applied prefix of the log, so recovery starts from
            # it rather than from nothing: those commands are not in the log to
            # replay any more.
            self.kv.restore(saved.snapshot)
        # A store that is on disk has already applied further than the snapshot, and
        # only committed entries are ever applied.
        self.last_applied = self.snapshot_index if saved.applied is None else saved.applied
        self.commit_index = self.last_applied
        self.reset_election_timer(now)

    def restart(self, now: float) -> None:
        """Crash and come back: keep term, vote and log; lose everything volatile."""
        self.state = FOLLOWER
        self.leader_id = None
        self.last_leader_contact = float("-inf")
        self.commit_index = 0
        self.last_applied = 0
        self.votes = set()
        self.next_index, self.match_index = {}, {}
        self.kv = self.state_machine()  # rebuilt by re-applying the log as commits are learned
        self.reset_election_timer(now)

    def _become_follower(self, term: int, now: float | None = None) -> None:
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self._mark_state_dirty()
        if self.state != FOLLOWER:
            self.state = FOLLOWER
            self.votes = set()
            # Anything waiting on a read barrier is now somebody else's to answer.
            self._pending_reads = {}
        if now is not None:
            self.reset_election_timer(now)

    # --------------------------------------------------------------------- time

    def tick(self, now: float) -> list[Message]:
        """Advance to `now`. Returns requests to send, each with a 'to' field."""
        if self.state == LEADER:
            if now >= self.next_heartbeat:
                self.next_heartbeat = now + self.timing.heartbeat
                return [self._append_entries_for(peer) for peer in self.peers]
            return []

        if now >= self.election_deadline:
            requests = self._start_pre_vote(now)
            # Only a one-node cluster gets past the pre-vote here. For that one, the
            # term and the vote for itself are on disk before anything goes out, or a
            # crash could let it vote again in the same term for somebody else.
            self._flush()
            return requests
        return []

    def _start_pre_vote(self, now: float) -> list[Message]:
        """Ask whether an election would be won before standing in one.

        Without this, a node cut off from the rest times out again and again, and
        each time it raises its term. When it comes back that term is higher than
        everyone else's, and the first message it sends makes a healthy leader step
        down for an election it had no reason to lose. A pre-vote changes no term
        and no vote anywhere, so the node only moves on once a majority would
        actually vote for it, and a lone node never gets past this step.
        """
        self.state = PRE_CANDIDATE
        self.votes = {self.node_id}
        self.leader_id = None
        self.reset_election_timer(now)
        if len(self.votes) >= self.majority:  # a one-node cluster
            return self._start_election(now)
        request = RaftRPC.pre_vote(self.current_term + 1, self.node_id,
                                   self.last_log_index(), self.term_at(self.last_log_index()))
        return [{**request, "to": peer} for peer in self.peers]

    def _log_is_current(self, msg: Message) -> bool:
        # Only vote for a candidate whose log is at least as up to date as ours: a
        # later last term wins, and on a tie the longer log does. This is what
        # guarantees an elected leader already holds every committed entry.
        my_last = self.last_log_index()
        return (msg["last_log_term"], msg["last_log_index"]) >= (self.term_at(my_last), my_last)

    def _start_election(self, now: float) -> list[Message]:
        self.state = CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        self._mark_state_dirty()
        self.votes = {self.node_id}
        self.leader_id = None
        self.reset_election_timer(now)
        if len(self.votes) >= self.majority:  # a one-node cluster
            self._become_leader(now)
            return []
        request = RaftRPC.request_vote(self.current_term, self.node_id,
                                       self.last_log_index(), self.term_at(self.last_log_index()))
        return [{**request, "to": peer} for peer in self.peers]

    def _become_leader(self, now: float) -> None:
        self.state = LEADER
        self.leader_id = self.node_id
        self.votes = set()
        self._read_round = 0
        self._read_acks = set()
        self._read_confirmed = 0
        self._pending_reads = {}
        self.next_index = {p: self.last_log_index() + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self.snapshot_deadline = {}
        # A no-op entry in the new term (section 8 of the paper). A leader may only
        # commit by counting replicas of an entry from its own term, so without one
        # the entries it inherited stay uncommitted until some client writes.
        self.log.append(LogEntry(self.current_term, {"op": "NOOP"}))
        self._mark_log_dirty(self.last_log_index())
        self._flush()
        self.next_heartbeat = now  # assert leadership on the very next tick

    def _append_entries_for(self, peer: int) -> Message:
        # Never from before the snapshot, whose entries are gone. A peer that needs
        # those rejects this, and the rejection is what earns it the snapshot. One
        # that is down rejects nothing, so it costs a small message and not a copy of
        # the whole store every time there is something to send.
        prev = max(self.next_index[peer] - 1, self.snapshot_index)
        entries = [{"term": e.term, "command": e.command} for e in self.log[prev - self.snapshot_index:]]
        request = RaftRPC.append_entries(self.current_term, self.node_id, prev, self.term_at(prev),
                                         entries, self.commit_index, self._read_round)
        return {**request, "to": peer}

    def _install_snapshot_for(self, peer: int, now: float) -> list[Message]:
        """The state itself, for a peer whose missing entries were compacted away.

        One at a time: the whole store is in it, and every message the peer rejects
        while it is on its way would otherwise ask for another.
        """
        if now < self.snapshot_deadline.get(peer, now):
            return []
        self.snapshot_deadline[peer] = now + self.timing.election_min
        request = RaftRPC.install_snapshot(self.current_term, self.node_id, self.snapshot_index,
                                           self.snapshot_term, self.kv.snapshot())
        return [{**request, "to": peer}]

    # ----------------------------------------------------------------- requests

    def handle_request(self, msg: Message, now: float) -> Message:
        """Answer any request in REQUESTS. Returns the response."""
        if msg["term"] > self.current_term and msg["rpc_type"] != "PreVote":
            # A leader or candidate stepping down restarts its timer; its old deadline
            # has usually passed and would start a pointless election on the next
            # tick. A follower only restarts it for a granted vote or a valid leader.
            # A pre-vote is left out: its term is one nobody has stood for yet, and
            # adopting it would be the very disruption pre-vote is there to stop.
            self._become_follower(msg["term"], now if self.state != FOLLOWER else None)

        if msg["rpc_type"] == "PreVote":
            response = self._handle_pre_vote(msg, now)
        elif msg["rpc_type"] == "RequestVote":
            response = self._handle_request_vote(msg, now)
        elif msg["rpc_type"] == "AppendEntries":
            response = self._handle_append_entries(msg, now)
        elif msg["rpc_type"] == "InstallSnapshot":
            response = self._handle_install_snapshot(msg, now)
        else:
            raise ValueError(f"unknown request {msg['rpc_type']!r}")  # not in REQUESTS

        # Figure 2 is specific about the order: persistent state reaches storage
        # before the reply that depends on it. A vote or an acknowledged entry that
        # only ever lived in memory is one a crash can take back.
        self._flush()
        return response

    def _handle_pre_vote(self, msg: Message, now: float) -> Message:
        # The same test as a real vote, minus the one-vote-per-term rule (nothing is
        # being cast) plus one more: a node that has a leader says no. Without that,
        # a node coming back with a log that is still current would win the
        # pre-vote and depose a leader that did nothing wrong.
        has_leader = self.state == LEADER or now - self.last_leader_contact < self.timing.election_min
        granted = msg["term"] > self.current_term and not has_leader and self._log_is_current(msg)
        # Nothing to flush: no term, vote or timer has moved.
        return RaftRPC.pre_vote_response(self.current_term, granted, self.node_id, msg["term"])

    def _handle_request_vote(self, msg: Message, now: float) -> Message:
        granted = False
        if msg["term"] == self.current_term and self.voted_for in (None, msg["candidate_id"]):
            if self._log_is_current(msg):
                granted = True
                self.voted_for = msg["candidate_id"]
                self._mark_state_dirty()
                self.reset_election_timer(now)
        return RaftRPC.request_vote_response(self.current_term, granted, self.node_id)

    def _handle_append_entries(self, msg: Message, now: float) -> Message:
        read_round = msg.get("read_round", 0)
        if msg["term"] < self.current_term:
            return RaftRPC.append_entries_response(self.current_term, False, 0, self.node_id,
                                                   read_round=read_round)

        # A current leader exists. Candidates concede; everyone restarts the timer.
        self._become_follower(msg["term"], now)
        self.leader_id = msg["leader_id"]
        self.last_leader_contact = now

        prev = msg["prev_log_index"]
        if prev < self.snapshot_index:
            # Everything this leader is offering up to the snapshot is already
            # applied here. Tell it where to carry on from rather than rejecting.
            return RaftRPC.append_entries_response(self.current_term, True, self.snapshot_index, self.node_id,
                                                   read_round=read_round)

        if prev > self.last_log_index() or self.term_at(prev) != msg["prev_log_term"]:
            # Tell the leader where to back up to, so it does not have to walk back
            # one entry per round trip.
            hint = min(prev, self.last_log_index() + 1)
            return RaftRPC.append_entries_response(self.current_term, False, 0, self.node_id, hint, read_round)

        # Append, truncating only at the first real conflict. Truncating
        # unconditionally would let a delayed, shorter AppendEntries erase entries a
        # newer one already added.
        index = prev
        for raw in msg["entries"]:
            index += 1
            if index <= self.last_log_index():
                if self.term_at(index) == raw["term"]:
                    continue
                del self.log[index - self.snapshot_index - 1:]
            self.log.append(LogEntry(raw["term"], raw["command"]))
            self._mark_log_dirty(index)

        if msg["leader_commit"] > self.commit_index:
            self.commit_index = min(msg["leader_commit"], index)
            self._apply_committed()
        return RaftRPC.append_entries_response(self.current_term, True, index, self.node_id,
                                               read_round=read_round)

    def _handle_install_snapshot(self, msg: Message, now: float) -> Message:
        if msg["term"] < self.current_term:
            return RaftRPC.install_snapshot_response(self.current_term, self.node_id, 0)

        self._become_follower(msg["term"], now)
        self.leader_id = msg["leader_id"]
        self.last_leader_contact = now

        last_index, last_term = msg["last_included_index"], msg["last_included_term"]
        if last_index <= self.snapshot_index:
            # Already at least this far along; a delayed snapshot must not move this
            # node backwards.
            return RaftRPC.install_snapshot_response(self.current_term, self.node_id, self.snapshot_index)

        # Keep the tail of the log if it continues from the snapshot, since those
        # entries are newer than it. Otherwise the log is entirely superseded.
        if self.term_at(last_index) == last_term and last_index <= self.last_log_index():
            self.log = self.log[last_index - self.snapshot_index:]
        else:
            self.log = []

        self.kv.restore(msg["state"])
        self.snapshot_index, self.snapshot_term = last_index, last_term
        self.commit_index = max(self.commit_index, last_index)
        self.last_applied = last_index
        self.storage.save_snapshot(last_index, last_term, msg["state"],
                                   [{"term": e.term, "command": e.command} for e in self.log])
        self._log_dirty_from = None
        # The snapshot and no further. Entries kept after it may be left over from a
        # leader that lost, and this one has not compared them with its own. It counts
        # what is reported here as stored, so claiming them could commit an entry that
        # no majority holds.
        return RaftRPC.install_snapshot_response(self.current_term, self.node_id, last_index)

    def compact(self) -> bool:
        """Replace the applied prefix of the log with a snapshot of the state.

        A log that only grows costs a restarting node the whole history and a
        lagging one every entry ever written. Everything at or below last_applied
        has already reached the state machine, so the state machine is a complete
        substitute for it.
        """
        if self.last_applied <= self.snapshot_index:
            return False
        self._flush()
        keep_from = self.last_applied - self.snapshot_index
        self.snapshot_term = self.term_at(self.last_applied)
        self.snapshot_index = self.last_applied
        self.log = self.log[keep_from:]
        if self.kv.durable:
            self.storage.trim(self.snapshot_index, self.snapshot_term)
            return True
        self.storage.save_snapshot(self.snapshot_index, self.snapshot_term, self.kv.snapshot(),
                                   [{"term": e.term, "command": e.command} for e in self.log])
        self._log_dirty_from = None
        return True

    # ---------------------------------------------------------------- responses

    def handle_response(self, msg: Message, now: float) -> list[Message]:
        """Take in a response. May return follow-up requests (a quicker retry)."""
        if msg["rpc_type"] == "PreVoteResponse":
            return self._handle_pre_vote_response(msg, now)
        if msg["term"] > self.current_term:
            self._become_follower(msg["term"], now)
            self._flush()
            return []
        if msg["term"] < self.current_term:
            return []  # a reply to something from an earlier term

        if msg["rpc_type"] == "RequestVoteResponse":
            if self.state == CANDIDATE and msg["vote_granted"]:
                self.votes.add(msg["from"])
                if len(self.votes) >= self.majority:
                    self._become_leader(now)
            return []

        if msg["rpc_type"] == "InstallSnapshotResponse" and self.state == LEADER:
            peer = msg["from"]
            self.snapshot_deadline.pop(peer, None)
            self.match_index[peer] = max(self.match_index[peer], msg["match_index"])
            self.next_index[peer] = self.match_index[peer] + 1
            self._advance_commit()
            return []

        if msg["rpc_type"] == "AppendEntriesResponse" and self.state == LEADER:
            peer = msg["from"]
            # Any reply to the round in flight, successful or not, proves this peer
            # has heard from us this round and still recognises the term.
            if msg.get("read_round", 0) == self._read_round and self._read_round:
                self._read_acks.add(peer)
                if len(self._read_acks) >= self.majority:
                    self._read_confirmed = max(self._read_confirmed, self._read_round)
            if msg["success"]:
                self.match_index[peer] = max(self.match_index[peer], msg["match_index"])
                self.next_index[peer] = self.match_index[peer] + 1
                self._advance_commit()
                return []
            # Back up and retry now rather than waiting a heartbeat. The hint is always
            # before what the peer rejected, so following it and nothing more makes
            # progress, and several rejections of the same message count once.
            self.next_index[peer] = max(1, min(self.next_index[peer], msg.get("conflict_index") or 1))
            if self.next_index[peer] <= self.snapshot_index:
                return self._install_snapshot_for(peer, now)
            return [self._append_entries_for(peer)]
        return []

    def _handle_pre_vote_response(self, msg: Message, now: float) -> list[Message]:
        # Ahead of the general term rule: a yes comes from a node whose term may be
        # behind ours, and that is fine, since it was asked about the next one.
        if msg["term"] > self.current_term:
            # A real higher term, and the only one this node learns from a pre-vote.
            self._become_follower(msg["term"], now)
            self._flush()
            return []
        if self.state != PRE_CANDIDATE or msg["for_term"] != self.current_term + 1 or not msg["vote_granted"]:
            return []
        self.votes.add(msg["from"])
        if len(self.votes) < self.majority:
            return []
        requests = self._start_election(now)
        self._flush()  # the new term and the vote for itself, as in tick()
        return requests

    def _advance_commit(self) -> None:
        # The highest index stored on a majority. Only entries from the current term
        # are committed by counting replicas (Figure 8 in the paper): an older entry
        # on a majority can still be overwritten by a future leader.
        for n in range(self.last_log_index(), max(self.commit_index, self.snapshot_index), -1):
            if self.term_at(n) != self.current_term:
                break
            replicas = 1 + sum(1 for p in self.peers if self.match_index[p] >= n)
            if replicas >= self.majority:
                self.commit_index = n
                self._apply_committed()
                break

    def _apply_committed(self) -> None:
        # The log goes down before its effects do. A store that is on disk would
        # otherwise be able to hold the effect of an entry the log has lost.
        self._flush()
        while self.last_applied < self.commit_index:
            entry = self.entry_at(self.last_applied + 1)
            if entry is None:
                break  # waiting on a snapshot that covers this index
            self.last_applied += 1
            self.kv.apply(entry.command, self.last_applied)
            if self.on_apply:
                self.on_apply(self.last_applied, entry.command)
        if self.snapshot_threshold and self.last_applied - self.snapshot_index >= self.snapshot_threshold:
            self.compact()

    # --------------------------------------------------------------------- reads

    def read_barrier(self, now: float) -> tuple[int | None, list[Message]]:
        """Begin a linearizable read. Returns (read id, heartbeats to send).

        Answering a read from the leader's own state machine is only safe if this
        node is still the leader, and a leader cannot tell that by itself: it may
        have been partitioned away and replaced without hearing about it. So a read
        is pinned to the current commit index and released once a majority has
        answered a round of heartbeats started after that point.

        The commit index also has to belong to this term. A fresh leader holds
        entries it has not yet established are committed (section 8 of the paper),
        and its no-op entry is what settles that.
        """
        if self.state != LEADER:
            return None, []
        if self.commit_index == 0 or self.term_at(self.commit_index) != self.current_term:
            # Nothing committed at all, or nothing committed in this term: either way
            # this leader does not yet know which entries are committed.
            return None, []

        self._next_read_id += 1
        read_id = self._next_read_id
        self._read_round += 1
        self._read_acks = {self.node_id}
        self._pending_reads[read_id] = (self._read_round, self.commit_index)

        if self.cluster_size == 1:
            self._read_confirmed = self._read_round
            return read_id, []
        self.next_heartbeat = now + self.timing.heartbeat
        return read_id, [self._append_entries_for(peer) for peer in self.peers]

    def read_ready(self, read_id: int) -> bool:
        """Whether that read can now be answered from the state machine."""
        pending = self._pending_reads.get(read_id)
        if pending is None or self.state != LEADER:
            return False
        round_number, read_index = pending
        if self._read_confirmed < round_number:
            return False  # no majority has confirmed leadership since the barrier
        if self.last_applied < read_index:
            return False  # the state machine has not caught up to the read index yet
        del self._pending_reads[read_id]
        return True

    def cancel_read(self, read_id: int) -> None:
        self._pending_reads.pop(read_id, None)

    # ------------------------------------------------------------------- client

    def replicate(self, now: float) -> list[Message]:
        """Send what is new to every peer now, instead of at the next heartbeat."""
        if self.state != LEADER:
            return []
        self.next_heartbeat = now + self.timing.heartbeat
        return [self._append_entries_for(peer) for peer in self.peers]

    def propose(self, command: dict[str, Any]) -> int | None:
        """Append a client command. Returns its log index, or None if not leader."""
        if self.state != LEADER:
            return None
        self.log.append(LogEntry(self.current_term, command))
        self._mark_log_dirty(self.last_log_index())
        # The leader counts itself as one of the replicas, so the entry is on its
        # own disk before anybody is told it exists.
        self._flush()
        if self.cluster_size == 1:
            self._advance_commit()
        return self.last_log_index()
