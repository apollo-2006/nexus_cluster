"""
Deterministic simulation tests for core/raft.py.

A virtual clock and an in-memory network drive five RaftNodes. The network delays
every message by a random amount, drops some, and can partition or crash nodes. After
every step the checker asserts Raft's safety properties (Figure 3 of the paper):

  * Election safety:      at most one leader per term.
  * Log matching:         two logs with the same term at an index agree on everything up to it.
  * Leader completeness:  a committed entry is in the log of every later leader.
  * State machine safety: no two nodes apply different commands at the same index.

Everything is a function of the seed. Run with `python -m unittest discover tests`.
"""

import heapq
import os
import random
import shutil
import tempfile
import unittest
from unittest import mock

from core.raft import FOLLOWER, LEADER, PRE_CANDIDATE, LogEntry, RaftNode, Timing
from core.raft_rpc import RaftRPC
from core.state_machine import StateMachine
from core.storage import FileStorage, MemoryStorage

TIMING = Timing(election_min=0.15, election_max=0.30, heartbeat=0.05)


class Simulation:
    def __init__(self, seed: int, n: int = 5, drop: float = 0.0, delay=(0.001, 0.02), snapshot_threshold: int = 0,
                 storage=lambda i: MemoryStorage()):
        self.rng = random.Random(seed)
        self.seed = seed
        self.now = 0.0
        self.drop, self.delay = drop, delay
        self.ids = list(range(1, n + 1))
        self.applied: dict[int, dict[int, dict]] = {i: {} for i in self.ids}
        # One storage per node, kept across a crash. Recovering a node builds a new
        # RaftNode and loads from it, so a test that sees a term, a vote or an entry
        # after a crash is seeing something that was really stored.
        self.snapshot_threshold = snapshot_threshold
        self.storage = {i: storage(i) for i in self.ids}
        self.nodes = {i: self._build(i, seed) for i in self.ids}
        self.down: set[int] = set()
        self.partition: list[set[int]] | None = None
        self.queue: list = []
        self.seq = 0
        self.leaders_by_term: dict[int, int] = {}
        self.committed: dict[int, tuple] = {}  # index -> (term, command) once any node commits it
        for node in self.nodes.values():
            node.start(self.now)

    def _build(self, i: int, seed: int) -> RaftNode:
        return RaftNode(i, [p for p in self.ids if p != i], TIMING, random.Random(seed * 100 + i),
                        on_apply=lambda idx, cmd, i=i: self._record_apply(i, idx, cmd),
                        storage=self.storage[i], snapshot_threshold=self.snapshot_threshold,
                        state_machine=getattr(self.storage[i], "state_machine", StateMachine))

    def _record_apply(self, node: int, index: int, command: dict) -> None:
        self.applied[node][index] = command

    def connected(self, a: int, b: int) -> bool:
        if a in self.down or b in self.down:
            return False
        if self.partition is None:
            return True
        return any(a in side and b in side for side in self.partition)

    def send(self, frm: int, msg: dict, kind: str) -> None:
        if self.rng.random() < self.drop:
            return
        self.seq += 1
        at = self.now + self.rng.uniform(*self.delay)
        heapq.heappush(self.queue, (at, self.seq, frm, msg, kind))

    def run(self, seconds: float, step: float = 0.005) -> None:
        end = self.now + seconds
        while self.now < end:
            self.now += step
            while self.queue and self.queue[0][0] <= self.now:
                _, _, frm, msg, kind = heapq.heappop(self.queue)
                to = msg["to"] if kind == "request" else msg["reply_to"]
                if not self.connected(frm, to):
                    continue
                node = self.nodes[to]
                if kind == "request":
                    body = {k: v for k, v in msg.items() if k != "to"}
                    response = node.handle_request(body, self.now)
                    self.send(to, {**response, "reply_to": frm}, "response")
                else:
                    for follow in node.handle_response(msg, self.now):
                        self.send(to, follow, "request")
            for i, node in self.nodes.items():
                if i in self.down:
                    continue
                for req in node.tick(self.now):
                    self.send(i, req, "request")
            self.check()

    def leader(self) -> RaftNode | None:
        live = [n for i, n in self.nodes.items() if i not in self.down and n.state == LEADER]
        return max(live, key=lambda n: n.current_term) if live else None

    def crash(self, i: int) -> None:
        self.down.add(i)

    def recover(self, i: int) -> None:
        """Come back as a new process would: nothing but what storage holds."""
        self.down.discard(i)
        self.nodes[i] = self._build(i, self.seed)
        self.nodes[i].load(self.now)

    def check(self) -> None:
        nodes = list(self.nodes.values())
        for n in nodes:
            if n.state == LEADER:
                prior = self.leaders_by_term.setdefault(n.current_term, n.node_id)
                assert prior == n.node_id, f"two leaders in term {n.current_term}: {prior} and {n.node_id}"
            for idx in range(n.snapshot_index + 1, n.commit_index + 1):
                held = n.entry_at(idx)
                if held is None:
                    continue
                entry = (held.term, held.command)
                prior = self.committed.setdefault(idx, entry)
                assert prior == entry, f"index {idx} committed as {prior} and {entry}"
        # Log matching.
        for a in nodes:
            for b in nodes:
                if a.node_id >= b.node_id:
                    continue
                # Only the indices both still hold: a snapshot has thrown the rest away.
                low = max(a.snapshot_index, b.snapshot_index) + 1
                upto = min(a.last_log_index(), b.last_log_index())
                for idx in range(upto, low - 1, -1):
                    if a.term_at(idx) == b.term_at(idx):
                        shared = range(low, idx + 1)
                        assert [(a.entry_at(i).term, a.entry_at(i).command) for i in shared] == \
                               [(b.entry_at(i).term, b.entry_at(i).command) for i in shared], \
                            f"logs of {a.node_id} and {b.node_id} share term at {idx} but differ before it"
                        break
        # Leader completeness: a leader holds every entry committed so far.
        for n in nodes:
            if n.state == LEADER and n.node_id not in self.down:
                for idx, (term, command) in self.committed.items():
                    if term < n.current_term and idx > n.snapshot_index:
                        held = n.entry_at(idx)
                        assert held is not None and (held.term, held.command) == (term, command), \
                            f"leader {n.node_id} of term {n.current_term} is missing committed index {idx}"
        # State machine safety.
        for idx in {k for applied in self.applied.values() for k in applied}:
            values = {str(applied[idx]) for applied in self.applied.values() if idx in applied}
            assert len(values) == 1, f"index {idx} applied as {values}"


class TestElection(unittest.TestCase):
    def test_one_leader_is_elected_and_followers_agree(self):
        sim = Simulation(seed=1)
        sim.run(2.0)
        leader = sim.leader()
        self.assertIsNotNone(leader)
        for n in sim.nodes.values():
            self.assertEqual(n.current_term, leader.current_term)
            self.assertEqual(n.leader_id, leader.node_id)

    def test_leader_crash_triggers_a_new_election(self):
        sim = Simulation(seed=2)
        sim.run(2.0)
        old = sim.leader()
        sim.crash(old.node_id)
        sim.run(2.0)
        new = sim.leader()
        self.assertIsNotNone(new)
        self.assertNotEqual(new.node_id, old.node_id)
        self.assertGreater(new.current_term, old.current_term)

    def test_a_minority_partition_cannot_elect(self):
        sim = Simulation(seed=3)
        sim.run(2.0)
        leader = sim.leader()
        minority = {leader.node_id, next(i for i in sim.ids if i != leader.node_id)}
        sim.partition = [minority, set(sim.ids) - minority]
        sim.run(3.0)
        majority_leaders = [n for i, n in sim.nodes.items() if i not in minority and n.state == LEADER]
        self.assertEqual(len(majority_leaders), 1)
        # The old leader may still believe it leads, but it can commit nothing.
        before = sim.nodes[leader.node_id].commit_index
        sim.nodes[leader.node_id].propose({"op": "SET", "key": "stale", "value": "x"})
        sim.run(1.0)
        self.assertEqual(sim.nodes[leader.node_id].commit_index, before)

    def test_a_node_cut_off_alone_rejoins_without_deposing_the_leader(self):
        # Before pre-vote this failed on every seed: the lone node raised its term on
        # every timeout, came back about 13 terms ahead, and the leader stepped down
        # the moment it heard from it.
        for seed in range(1, 21):
            with self.subTest(seed=seed):
                sim = Simulation(seed=seed)
                sim.run(2.0)
                leader = sim.leader()
                term = leader.current_term
                loner = next(i for i in sim.ids if i != leader.node_id)
                sim.partition = [{loner}, set(sim.ids) - {loner}]
                sim.run(3.0)
                self.assertEqual(sim.nodes[loner].current_term, term)
                sim.partition = None
                sim.run(2.0)
                self.assertIs(sim.leader(), leader)
                self.assertEqual(leader.current_term, term)
                self.assertEqual(sim.nodes[loner].leader_id, leader.node_id)

    def test_a_crashed_leader_is_still_replaced_promptly(self):
        # Pre-vote adds a round trip and a node with a leader turns it down, so a
        # real failure must still get through: within two election timeouts.
        for seed in range(1, 21):
            with self.subTest(seed=seed):
                sim = Simulation(seed=seed)
                sim.run(2.0)
                old = sim.leader()
                sim.crash(old.node_id)
                sim.run(2 * TIMING.election_max)
                new = sim.leader()
                self.assertIsNotNone(new)
                self.assertNotEqual(new.node_id, old.node_id)


class TestReplication(unittest.TestCase):
    def propose_all(self, sim, commands):
        for c in commands:
            for _ in range(200):
                leader = sim.leader()
                if leader and leader.propose(c):
                    break
                sim.run(0.05)
            sim.run(0.02)

    def test_commands_commit_and_apply_everywhere(self):
        sim = Simulation(seed=4)
        sim.run(1.0)
        cmds = [{"op": "SET", "key": f"k{i}", "value": str(i)} for i in range(20)]
        self.propose_all(sim, cmds)
        sim.run(1.0)
        for n in sim.nodes.values():
            self.assertEqual(n.kv.kv_store, {f"k{i}": str(i) for i in range(20)})

    def test_healed_partition_overwrites_the_stale_leaders_uncommitted_entries(self):
        sim = Simulation(seed=5)
        sim.run(1.0)
        self.propose_all(sim, [{"op": "SET", "key": "a", "value": "1"}])
        sim.run(0.5)
        old = sim.leader()
        minority = {old.node_id}
        sim.partition = [minority, set(sim.ids) - minority]
        old.propose({"op": "SET", "key": "a", "value": "lost"})
        sim.run(2.0)
        self.propose_all(sim, [{"op": "SET", "key": "a", "value": "2"}])
        sim.partition = None
        sim.run(2.0)
        for n in sim.nodes.values():
            self.assertEqual(n.kv.kv_store.get("a"), "2", f"node {n.node_id}")
            self.assertNotIn("lost", [e.command.get("value") for e in n.log])

    def test_restarted_node_catches_up(self):
        sim = Simulation(seed=6)
        sim.run(1.0)
        victim = next(i for i in sim.ids if sim.nodes[i].state != LEADER)
        sim.crash(victim)
        self.propose_all(sim, [{"op": "SET", "key": f"x{i}", "value": str(i)} for i in range(10)])
        sim.recover(victim)
        sim.run(2.0)
        self.assertEqual(sim.nodes[victim].kv.kv_store, {f"x{i}": str(i) for i in range(10)})


class TestRulesDirectly(unittest.TestCase):
    """Rules the random simulation rarely reaches, checked on hand-built state.

    Both were found by deleting the rule and watching the chaos test still pass.
    """

    def test_leader_does_not_commit_an_old_term_entry_by_counting_replicas(self):
        # Figure 8: entry 1 from term 2 sits on a majority, but the leader is in term
        # 4. Committing it by count is unsafe; a node with a term-3 entry at index 1
        # could still win an election and overwrite it.
        leader = RaftNode(1, [2, 3, 4, 5], TIMING)
        leader.current_term = 4
        leader.state = LEADER
        leader.log = [LogEntry(2, {"op": "SET", "key": "a", "value": "old"}), LogEntry(4, {"op": "NOOP"})]
        leader.next_index = {p: 3 for p in [2, 3, 4, 5]}
        leader.match_index = {2: 1, 3: 1, 4: 0, 5: 0}
        leader._advance_commit()
        self.assertEqual(leader.commit_index, 0)
        leader.match_index = {2: 2, 3: 2, 4: 0, 5: 0}  # the term-4 entry reaches a majority
        leader._advance_commit()
        self.assertEqual(leader.commit_index, 2)       # and commits the old entry with it

    def test_a_delayed_shorter_append_entries_does_not_truncate_the_log(self):
        follower = RaftNode(2, [1, 3], TIMING)
        entries = [{"term": 1, "command": {"op": "SET", "key": str(i), "value": str(i)}} for i in range(3)]
        newer = {"rpc_type": "AppendEntries", "term": 1, "leader_id": 1, "prev_log_index": 0,
                 "prev_log_term": 0, "entries": entries, "leader_commit": 0}
        older = {**newer, "entries": entries[:1]}
        self.assertEqual(follower.handle_request(newer, 0.0)["match_index"], 3)
        follower.handle_request(older, 0.0)  # arrives late
        self.assertEqual(len(follower.log), 3)

    def test_a_snapshot_is_acknowledged_only_as_far_as_it_goes(self):
        # Entries 3 and 4 are left over from a leader that lost. They follow on from
        # the snapshot, so the follower keeps them, but the new leader holds something
        # else at 4 and would commit that on the strength of this answer.
        for already_there in (False, True):
            with self.subTest(already_there=already_there):
                follower = RaftNode(2, [1, 3], TIMING, current_term=3)
                follower.log = [LogEntry(1, {"op": "NOOP"})] * 2 + [LogEntry(2, {"op": "NOOP"})] * 2
                install = RaftRPC.install_snapshot(3, 1, 2, 1, {"kv": {}})
                if already_there:
                    follower.handle_request(install, 0.0)
                answer = follower.handle_request(install, 0.0)
                self.assertEqual(follower.last_log_index(), 4)
                self.assertEqual(answer["match_index"], 2)

    def test_a_pre_vote_moves_no_term_and_casts_no_vote(self):
        storage = MemoryStorage()
        voter = RaftNode(2, [1, 3], TIMING, storage=storage, current_term=3)
        answer = voter.handle_request(RaftRPC.pre_vote(4, 1, 0, 0), 10.0)
        self.assertTrue(answer["vote_granted"])
        self.assertEqual((voter.current_term, voter.voted_for), (3, None))
        self.assertEqual(storage.load().term, 0)  # nothing was written for it
        # And the real vote in term 4 is still free for whoever asks first.
        vote = voter.handle_request(RaftRPC.request_vote(4, 3, 0, 0), 10.0)
        self.assertTrue(vote["vote_granted"])

    def test_a_node_with_a_leader_turns_a_pre_vote_down(self):
        voter = RaftNode(2, [1, 3], TIMING, current_term=3)
        heartbeat = RaftRPC.append_entries(3, 1, 0, 0, [], 0)
        voter.handle_request(heartbeat, 10.0)
        ask = RaftRPC.pre_vote(4, 3, 0, 0)
        self.assertFalse(voter.handle_request(ask, 10.0 + TIMING.election_min / 2)["vote_granted"])
        self.assertTrue(voter.handle_request(ask, 10.0 + TIMING.election_min)["vote_granted"])

    def test_a_pre_vote_is_refused_to_a_log_that_is_behind(self):
        voter = RaftNode(2, [1, 3], TIMING, current_term=3)
        voter.log = [LogEntry(3, {"op": "NOOP"})]
        self.assertFalse(voter.handle_request(RaftRPC.pre_vote(4, 1, 1, 2), 10.0)["vote_granted"])
        self.assertTrue(voter.handle_request(RaftRPC.pre_vote(4, 1, 1, 3), 10.0)["vote_granted"])

    def test_only_a_majority_of_pre_votes_starts_an_election(self):
        node = RaftNode(1, [2, 3, 4, 5], TIMING, current_term=3)
        node.start(0.0)
        asks = node.tick(TIMING.election_max)
        self.assertEqual((node.state, node.current_term), (PRE_CANDIDATE, 3))
        self.assertEqual({m["term"] for m in asks}, {4})
        yes = lambda frm, for_term=4: RaftRPC.pre_vote_response(3, True, frm, for_term)
        self.assertEqual(node.handle_response(yes(2), 1.0), [])
        # A late yes from an earlier round, or the same yes twice, does not count.
        self.assertEqual(node.handle_response(yes(3, for_term=3), 1.0), [])
        self.assertEqual(node.handle_response(yes(2), 1.0), [])
        self.assertEqual(node.current_term, 3)
        votes = node.handle_response(yes(4), 1.0)
        self.assertEqual((node.current_term, node.voted_for), (4, 1))
        self.assertEqual({(m["rpc_type"], m["term"]) for m in votes}, {("RequestVote", 4)})

    def test_a_pre_vote_refusal_from_a_later_term_is_learned(self):
        node = RaftNode(1, [2, 3], TIMING, current_term=3)
        node.start(0.0)
        node.tick(TIMING.election_max)
        node.handle_response(RaftRPC.pre_vote_response(7, False, 2, 4), 1.0)
        self.assertEqual((node.state, node.current_term), (FOLLOWER, 7))


class TestPersistence(unittest.TestCase):
    def test_a_recovered_node_comes_back_with_the_log_it_acknowledged(self):
        sim = Simulation(seed=11)
        sim.run(2.0)
        leader = sim.leader()
        for i in range(5):
            leader.propose({"op": "SET", "key": f"k{i}", "value": str(i)})
            sim.run(0.2)

        follower = next(n for n in sim.nodes.values() if n.node_id != leader.node_id)
        stored = [(e.term, e.command) for e in follower.log]
        self.assertGreater(len(stored), 5)

        sim.crash(follower.node_id)
        sim.recover(follower.node_id)
        recovered = sim.nodes[follower.node_id]

        self.assertEqual([(e.term, e.command) for e in recovered.log], stored)
        self.assertEqual(recovered.current_term, follower.current_term)
        # Nothing volatile survives: the store is rebuilt by applying the log again
        # as the leader tells it what has been committed.
        self.assertEqual(recovered.kv.kv_store, {})
        sim.run(1.0)
        self.assertEqual(recovered.kv.kv_store, sim.leader().kv.kv_store)

    def test_a_vote_survives_a_crash(self):
        # The point of persisting votedFor: a node that forgets it can vote twice in
        # one term, and two candidates can both reach a majority.
        storage = MemoryStorage()
        node = RaftNode(1, [2, 3], TIMING, random.Random(1), storage=storage)
        node.start(0.0)
        granted = node.handle_request(
            {"rpc_type": "RequestVote", "term": 5, "candidate_id": 2, "last_log_index": 0, "last_log_term": 0}, 0.0)
        self.assertTrue(granted["vote_granted"])

        rebooted = RaftNode(1, [2, 3], TIMING, random.Random(1), storage=storage)
        rebooted.load(0.0)
        self.assertEqual((rebooted.current_term, rebooted.voted_for), (5, 2))
        second = rebooted.handle_request(
            {"rpc_type": "RequestVote", "term": 5, "candidate_id": 3, "last_log_index": 0, "last_log_term": 0}, 0.0)
        self.assertFalse(second["vote_granted"], "voted twice in one term after a restart")

    def test_a_conflicting_suffix_is_replaced_on_disk_too(self):
        storage = MemoryStorage()
        node = RaftNode(1, [2, 3], TIMING, random.Random(1), storage=storage)
        node.start(0.0)
        three = [{"term": 1, "command": {"op": "SET", "key": "a", "value": str(i)}} for i in range(3)]
        node.handle_request({"rpc_type": "AppendEntries", "term": 1, "leader_id": 2, "prev_log_index": 0,
                             "prev_log_term": 0, "entries": three, "leader_commit": 0}, 0.0)
        self.assertEqual(len(storage.load().entries), 3)

        # A new leader overwrites from index 2 on.
        replacement = [{"term": 2, "command": {"op": "SET", "key": "b", "value": "new"}}]
        node.handle_request({"rpc_type": "AppendEntries", "term": 2, "leader_id": 3, "prev_log_index": 1,
                             "prev_log_term": 1, "entries": replacement, "leader_commit": 0}, 0.0)
        stored = storage.load().entries
        self.assertEqual(len(stored), 2)
        self.assertEqual(stored[1]["command"]["key"], "b")


class TestSnapshots(unittest.TestCase):
    def write(self, sim, count, prefix="k"):
        for i in range(count):
            for _ in range(200):
                leader = sim.leader()
                if leader and leader.propose({"op": "SET", "key": f"{prefix}{i}", "value": str(i)}):
                    break
                sim.run(0.05)
            sim.run(0.02)

    def test_compaction_drops_the_applied_prefix_and_reads_still_work(self):
        sim = Simulation(seed=21, snapshot_threshold=10)
        sim.run(2.0)
        self.write(sim, 40)
        sim.run(1.0)

        leader = sim.leader()
        self.assertGreater(leader.snapshot_index, 0, "nothing was compacted")
        self.assertLess(len(leader.log), 40, "the log still holds the applied prefix")
        self.assertEqual(leader.last_log_index(), leader.snapshot_index + len(leader.log))
        # The state the discarded entries produced is still there.
        self.assertEqual(leader.kv.get("k0"), "0")
        self.assertEqual(leader.kv.get("k39"), "39")

    def test_a_node_that_missed_the_compacted_entries_is_sent_a_snapshot(self):
        sim = Simulation(seed=22, snapshot_threshold=5)
        sim.run(2.0)
        follower = next(n for n in sim.nodes.values() if n.state != LEADER)
        sim.crash(follower.node_id)

        # Long enough that everything it missed has been compacted away.
        self.write(sim, 40)
        sim.run(1.0)
        leader = sim.leader()
        self.assertGreater(leader.snapshot_index, 1)

        sim.recover(follower.node_id)
        sim.run(2.0)
        caught_up = sim.nodes[follower.node_id]
        self.assertGreater(caught_up.snapshot_index, 0, "was not sent a snapshot")
        self.assertEqual(caught_up.kv.kv_store, sim.leader().kv.kv_store)

    def compacted_leader(self):
        """Leads nodes 2 and 3 with ten entries, all of them compacted away."""
        leader = RaftNode(1, [2, 3], TIMING, random.Random(1), current_term=1)
        leader.log = [LogEntry(1, {"op": "SET", "key": f"k{i}", "value": i}) for i in range(10)]
        leader.commit_index = 10
        leader._apply_committed()
        leader.compact()
        leader._start_election(0.0)
        leader._become_leader(0.0)
        return leader

    def test_a_node_that_is_down_is_not_sent_the_store_with_every_write(self):
        leader = self.compacted_leader()
        leader.next_index[3] = 1  # far behind, and not answering
        with mock.patch.object(leader.kv, "snapshot", side_effect=AssertionError("copied the store")):
            for i in range(5):
                leader.propose({"op": "SET", "key": "x", "value": i})
                kinds = [m["rpc_type"] for m in leader.replicate(0.0)]
                self.assertEqual(kinds, ["AppendEntries", "AppendEntries"])

    def test_a_node_that_is_behind_is_sent_one_snapshot_at_a_time(self):
        leader, behind = self.compacted_leader(), RaftNode(3, [1, 2], TIMING, random.Random(3))

        def rejected(now):
            request = next(m for m in leader.replicate(now) if m["to"] == 3)
            return leader.handle_response(behind.handle_request(request, now), now)

        (snapshot,) = rejected(0.0)
        self.assertEqual(snapshot["rpc_type"], "InstallSnapshot")
        self.assertEqual(rejected(0.01), [])  # that one is still on its way
        (again,) = rejected(TIMING.election_min)  # or was lost
        self.assertEqual(again["rpc_type"], "InstallSnapshot")

        now = TIMING.election_min
        leader.handle_response(behind.handle_request(again, now), now)
        self.assertEqual(rejected(now), [])
        self.assertEqual(leader.match_index[3], leader.last_log_index())

    def test_a_message_rejected_twice_backs_up_once(self):
        # A write and a heartbeat can both be in flight to a node whose log conflicts.
        # Backing up for each would walk past the entry the two logs agree on.
        leader, follower = self.compacted_leader(), RaftNode(3, [1, 2], TIMING, current_term=1)
        leader.propose({"op": "NOOP"})
        follower.log = [LogEntry(1, {"op": "SET", "key": f"k{i}", "value": i}) for i in range(10)]
        follower.log += [LogEntry(1, {"op": "stale"})] * 2
        leader.next_index[3] = 12
        answers = [follower.handle_request(m, 0.0) for _ in range(2) for m in leader.replicate(0.0) if m["to"] == 3]
        self.assertEqual([a["success"] for a in answers], [False, False])
        for answer in answers:
            leader.handle_response(answer, 0.0)
        self.assertEqual(leader.next_index[3], 11)

    def test_a_delayed_snapshot_does_not_move_a_node_backwards(self):
        node = RaftNode(1, [2, 3], TIMING, random.Random(1))
        node.start(0.0)
        for index in (5, 3):
            node.handle_request({"rpc_type": "InstallSnapshot", "term": 1, "leader_id": 2,
                                 "last_included_index": index, "last_included_term": 1,
                                 "state": {"kv": {"at": str(index)}}}, 0.0)
        self.assertEqual(node.snapshot_index, 5)
        self.assertEqual(node.kv.get("at"), "5")

    def test_a_restart_recovers_from_the_snapshot_and_the_entries_after_it(self):
        storage = MemoryStorage()
        node = RaftNode(1, [2, 3], TIMING, random.Random(1), storage=storage, snapshot_threshold=3)
        node.start(0.0)
        entries = [{"term": 1, "command": {"op": "SET", "key": f"k{i}", "value": str(i)}} for i in range(5)]
        node.handle_request({"rpc_type": "AppendEntries", "term": 1, "leader_id": 2, "prev_log_index": 0,
                             "prev_log_term": 0, "entries": entries, "leader_commit": 4}, 0.0)
        self.assertEqual(node.snapshot_index, 4, "the applied prefix should have been compacted")

        rebooted = RaftNode(1, [2, 3], TIMING, random.Random(1), storage=storage)
        rebooted.load(0.0)
        self.assertEqual(rebooted.snapshot_index, 4)
        self.assertEqual(rebooted.last_applied, 4)
        # Four of the five commands come back through the snapshot rather than the
        # log, which no longer holds them.
        self.assertEqual(rebooted.kv.get("k0"), "0")
        self.assertEqual(rebooted.last_log_index(), 5)

    def test_safety_holds_with_compaction_on(self):
        for seed in range(50, 60):
            sim = Simulation(seed=seed, drop=0.1, delay=(0.001, 0.05), snapshot_threshold=5)
            rng = random.Random(seed)
            for step in range(40):
                event = rng.random()
                if event < 0.15 and len(sim.down) < 2:
                    sim.crash(rng.choice([i for i in sim.ids if i not in sim.down]))
                elif event < 0.35 and sim.down:
                    sim.recover(rng.choice(sorted(sim.down)))
                leader = sim.leader()
                if leader:
                    leader.propose({"op": "SET", "key": f"s{step % 7}", "value": str(step)})
                sim.run(0.1)
            for i in sorted(sim.down):
                sim.recover(i)
            sim.run(3.0)
            stores = {str(n.kv.kv_store) for n in sim.nodes.values()}
            self.assertEqual(len(stores), 1, f"seed {seed}: stores differ after healing: {stores}")
            self.assertTrue(any(n.snapshot_index > 0 for n in sim.nodes.values()),
                            f"seed {seed}: nothing was compacted")


class TestLinearizableReads(unittest.TestCase):
    def read(self, sim, node, seconds=1.0):
        """Run a read barrier to completion. Returns True if it could be answered."""
        read_id, requests = node.read_barrier(sim.now)
        if read_id is None:
            return False
        for request in requests:
            sim.send(node.node_id, request, "request")
        end = sim.now + seconds
        while sim.now < end:
            sim.run(0.01)
            if node.read_ready(read_id):
                return True
        node.cancel_read(read_id)
        return False

    def test_a_leader_with_a_majority_can_answer(self):
        sim = Simulation(seed=31)
        sim.run(2.0)
        leader = sim.leader()
        leader.propose({"op": "SET", "key": "colour", "value": "blue"})
        sim.run(0.5)

        self.assertTrue(self.read(sim, leader))
        self.assertEqual(leader.kv.get("colour"), "blue")

    def test_a_partitioned_leader_cannot_answer_a_read(self):
        sim = Simulation(seed=32)
        sim.run(2.0)
        leader = sim.leader()
        leader.propose({"op": "SET", "key": "colour", "value": "blue"})
        sim.run(0.5)
        self.assertTrue(self.read(sim, leader), "a healthy leader should answer")

        # Cut it off from everyone. It does not know that yet, and its store still
        # holds the value it last committed.
        minority = {leader.node_id}
        sim.partition = [minority, set(sim.ids) - minority]
        self.assertFalse(self.read(sim, leader, seconds=2.0),
                         "a leader with no majority answered a read anyway")
        self.assertEqual(leader.kv.get("colour"), "blue", "the stale value is still sitting there")

        # Meanwhile the majority elects somebody who can answer.
        sim.run(3.0)
        new_leader = next(n for i, n in sim.nodes.items() if i not in minority and n.state == LEADER)
        self.assertTrue(self.read(sim, new_leader, seconds=2.0))

    def test_a_follower_refuses_the_read_rather_than_answering_locally(self):
        sim = Simulation(seed=33)
        sim.run(2.0)
        follower = next(n for n in sim.nodes.values() if n.state != LEADER)
        self.assertIsNone(follower.read_barrier(sim.now)[0])

    def test_a_new_leader_waits_for_its_own_term_to_commit(self):
        sim = Simulation(seed=34)
        sim.run(2.0)
        leader = sim.leader()
        # Straight after the election the no-op of this term is in the log but not
        # yet committed, so there is nothing safe to read against.
        fresh = RaftNode(9, [10, 11], TIMING, random.Random(9))
        fresh.start(0.0)
        fresh.current_term = 4
        fresh._become_leader(0.0)
        self.assertIsNone(fresh.read_barrier(0.0)[0])
        # The real leader has committed its no-op by now.
        self.assertIsNotNone(leader.read_barrier(sim.now)[0])

    def test_a_read_sees_a_write_that_has_just_committed(self):
        sim = Simulation(seed=35)
        sim.run(2.0)
        for i in range(5):
            leader = sim.leader()
            leader.propose({"op": "SET", "key": "counter", "value": str(i)})
            sim.run(0.3)
            self.assertTrue(self.read(sim, leader))
            self.assertEqual(leader.kv.get("counter"), str(i))


class TestFileStorage(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="nexus_cluster_test_")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def test_state_and_log_round_trip(self):
        storage = FileStorage(self.dir)
        storage.save_state(7, 3)
        storage.save_log(1, [{"term": 7, "command": {"op": "SET", "key": "a", "value": "1"}}], 0)
        storage.save_log(2, [{"term": 7, "command": {"op": "SET", "key": "b", "value": "2"}}], 0)

        loaded = FileStorage(self.dir).load()
        self.assertEqual((loaded.term, loaded.voted_for), (7, 3))
        self.assertEqual([e["command"]["key"] for e in loaded.entries], ["a", "b"])

    def test_a_torn_final_record_is_dropped_and_the_rest_survive(self):
        storage = FileStorage(self.dir)
        storage.save_log(1, [{"term": 1, "command": {"op": "SET", "key": "a", "value": "1"}},
                             {"term": 1, "command": {"op": "SET", "key": "b", "value": "2"}}], 0)
        # A crash during an append: the last line never finished.
        with open(os.path.join(self.dir, "log.jsonl"), "ab") as handle:
            handle.write(b'{"term": 1, "command": {"op": "SE')

        loaded = FileStorage(self.dir).load()
        self.assertEqual([e["command"]["key"] for e in loaded.entries], ["a", "b"])

    def test_a_node_restarted_from_a_directory_keeps_its_term_and_log(self):
        node = RaftNode(1, [2, 3], TIMING, random.Random(1), storage=FileStorage(self.dir))
        node.start(0.0)
        node.handle_request({"rpc_type": "AppendEntries", "term": 4, "leader_id": 2, "prev_log_index": 0,
                             "prev_log_term": 0,
                             "entries": [{"term": 4, "command": {"op": "SET", "key": "x", "value": "1"}}],
                             "leader_commit": 1}, 0.0)

        rebooted = RaftNode(1, [2, 3], TIMING, random.Random(1), storage=FileStorage(self.dir))
        rebooted.load(0.0)
        self.assertEqual(rebooted.current_term, 4)
        self.assertEqual(len(rebooted.log), 1)
        self.assertEqual(rebooted.log[0].command["key"], "x")


class TestChaos(unittest.TestCase):
    def test_safety_holds_under_loss_partitions_and_crashes(self):
        for seed in range(1, 41):
            sim = Simulation(seed=seed, drop=0.1, delay=(0.001, 0.08))
            rng = random.Random(seed)
            for step in range(60):
                event = rng.random()
                if event < 0.15 and len(sim.down) < 2:
                    sim.crash(rng.choice([i for i in sim.ids if i not in sim.down]))
                elif event < 0.3 and sim.down:
                    sim.recover(rng.choice(sorted(sim.down)))
                elif event < 0.4:
                    shuffled = sim.ids[:]
                    rng.shuffle(shuffled)
                    cut = rng.randint(1, 4)
                    sim.partition = [set(shuffled[:cut]), set(shuffled[cut:])]
                elif event < 0.5:
                    sim.partition = None
                leader = sim.leader()
                if leader:
                    leader.propose({"op": "SET", "key": f"s{seed}", "value": str(step)})
                sim.run(0.1)  # check() runs every virtual 5 ms
            sim.partition = None
            for i in sorted(sim.down):
                sim.recover(i)
            sim.run(3.0)
            leader = sim.leader()
            self.assertIsNotNone(leader, f"seed {seed}: no leader after healing")
            stores = {str(n.kv.kv_store) for n in sim.nodes.values()}
            self.assertEqual(len(stores), 1, f"seed {seed}: stores differ after healing: {stores}")


if __name__ == "__main__":
    unittest.main()
