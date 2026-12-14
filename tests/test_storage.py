"""
What each storage gives back after a crash, and real processes under kill -9.

The nexus_db tests are skipped when its library is not built.
"""

import asyncio
import os
import random
import shutil
import socket
import tempfile
import unittest
from unittest import mock

from core import nexus
from core.node import RaftServer
from core.raft import LEADER, RaftNode
from core.raft_rpc import RaftRPC
from core.storage import FileStorage
from tests import kill
from tests.test_raft import TIMING, Simulation

needs_nexus = unittest.skipUnless(nexus.available(), f"no nexus_db library at {nexus.library_path()}")


def entry(i, term=1):
    return {"term": term, "command": {"op": "SET", "key": f"k{i}", "value": i}}


class InTempDir(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="raft-storage-")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)


class TestFileStorageCrashes(InTempDir):
    def test_entries_written_after_a_torn_one_survive_the_next_restart(self):
        first = FileStorage(self.dir)
        first.save_log(1, [entry(1), entry(2)], 0)
        with open(first.log_path, "ab") as handle:
            handle.write(b'{"term": 1, "comm')
        second = FileStorage(self.dir)
        self.assertEqual(second.load().entries, [entry(1), entry(2)])
        second.save_log(3, [entry(3)], 0)
        self.assertEqual(FileStorage(self.dir).load().entries, [entry(1), entry(2), entry(3)])

    def test_a_crash_between_the_snapshot_and_the_log_does_not_shift_the_log(self):
        storage = FileStorage(self.dir)
        storage.save_log(1, [entry(i) for i in range(1, 6)], 0)

        class Killed(Exception):
            pass

        def killed(*_):
            raise Killed

        storage._rewrite_log = killed
        with self.assertRaises(Killed):
            storage.save_snapshot(3, 1, {"kv": {}}, [entry(4), entry(5)])
        saved = FileStorage(self.dir).load()
        self.assertEqual((saved.snapshot_index, saved.entries), (3, [entry(4), entry(5)]))

    def test_a_log_from_before_the_header_still_loads(self):
        with open(os.path.join(self.dir, "log.jsonl"), "w") as handle:
            handle.write('{"term": 1, "command": {"op": "NOOP"}}\n')
        storage = FileStorage(self.dir)
        self.assertEqual(len(storage.load().entries), 1)
        storage.save_log(2, [entry(2)], 0)
        self.assertEqual(len(FileStorage(self.dir).load().entries), 2)

    def test_a_damaged_vote_stops_the_node_instead_of_being_forgotten(self):
        storage = FileStorage(self.dir)
        storage.save_state(7, 3)
        with open(storage.state_path, "w") as handle:
            handle.write("{")
        with self.assertRaises(ValueError):
            FileStorage(self.dir).load()


@needs_nexus
class TestNexusStorage(InTempDir):
    def open(self, name="db"):
        from core.nexus_storage import NexusStorage
        storage = NexusStorage(os.path.join(self.dir, name))
        self.addCleanup(storage.close)
        return storage

    def after_a_kill(self, count=[0]):
        """What a killed process would leave: its files as they are right now."""
        count[0] += 1
        shutil.copytree(os.path.join(self.dir, "db"), os.path.join(self.dir, f"copy{count[0]}"))
        return self.open(f"copy{count[0]}")

    def follower(self, storage, threshold=0):
        node = RaftNode(1, [2, 3], TIMING, random.Random(1), storage=storage,
                        state_machine=storage.state_machine, snapshot_threshold=threshold)
        node.load(0.0)
        return node

    def test_vote_log_and_truncation_come_back(self):
        storage = self.open()
        storage.load()
        storage.save_state(4, 2)
        storage.save_log(1, [entry(i) for i in range(1, 301)], 0)
        storage.save_log(258, [entry(258, term=4)], 0)
        saved = self.after_a_kill().load()
        self.assertEqual((saved.term, saved.voted_for), (4, 2))
        self.assertEqual(saved.entries, [entry(i) for i in range(1, 258)] + [entry(258, term=4)])

    def test_a_kill_after_any_disk_write_leaves_the_log_and_the_store_agreeing(self):
        node = self.follower(self.open(), threshold=5)
        write, images = node.storage.db.write, []

        def write_then_copy(*args, **kwargs):
            write(*args, **kwargs)
            images.append(self.after_a_kill())

        node.storage.db.write = write_then_copy
        for i in range(1, 24):
            node.handle_request(RaftRPC.append_entries(1, 2, i - 1, int(i > 1), [entry(i)], i), 0.0)
        self.assertEqual(node.snapshot_index, 20)
        self.assertGreater(len(images), 46)
        for image in images:
            back = self.follower(image)
            self.assertLessEqual(back.last_applied, back.last_log_index())
            self.assertEqual(back.kv.kv_store, {f"k{n}": n for n in range(1, back.last_applied + 1)})
        self.assertEqual((back.last_log_index(), back.last_applied), (23, 23))

    def test_an_installed_snapshot_replaces_the_store_and_the_log(self):
        node = self.follower(self.open())
        node.handle_request(RaftRPC.append_entries(1, 2, 0, 0, [entry(1), entry(2)], 2), 0.0)
        node.handle_request(RaftRPC.install_snapshot(2, 3, 9, 2, {"kv": {"k2": "new", "é\0": [1]}}), 0.0)
        back = self.follower(self.after_a_kill())
        self.assertEqual(back.kv.kv_store, {"k2": "new", "é\0": [1]})
        self.assertEqual((back.snapshot_index, back.last_applied, back.log), (9, 9, []))

    def test_a_log_that_lost_applied_entries_is_refused(self):
        storage = self.open()
        node = self.follower(storage)
        node.handle_request(RaftRPC.append_entries(1, 2, 0, 0, [entry(1), entry(2)], 2), 0.0)
        storage.db.write([(b"l/" + (2).to_bytes(8, "big"), None)])
        with self.assertRaises(RuntimeError):
            self.after_a_kill().load()

    def test_a_second_process_cannot_open_the_database(self):
        storage = self.open()
        storage.save_state(4, 2)
        with self.assertRaisesRegex(nexus.NexusError, "already open"):
            self.open()
        self.assertEqual(storage.load().term, 4)

    def test_safety_holds_with_every_node_on_the_engine(self):
        for seed in range(6):
            with self.subTest(seed=seed):
                sim = Simulation(seed, drop=0.1, snapshot_threshold=8, storage=lambda i: self.open(f"s{seed}-{i}"))
                rng, written = random.Random(seed), 0
                for _ in range(12):
                    down = rng.sample(sim.ids, 2)
                    for i in down:
                        sim.crash(i)
                    for _ in range(4):
                        sim.run(0.15)
                        if sim.leader():
                            sim.leader().propose({"op": "SET", "key": f"k{written % 7}", "value": written})
                            written += 1
                    for i in down:
                        sim.recover(i)
                sim.drop = 0.0
                sim.run(3.0)
                stores = [node.kv.kv_store for node in sim.nodes.values()]
                self.assertTrue(stores[0])
                self.assertTrue(all(store == stores[0] for store in stores))
                self.assertGreater(sim.leader().snapshot_index, 0)


class TestFailingDisk(InTempDir):
    def test_a_node_that_cannot_write_stops_instead_of_acknowledging(self):
        class Stopped(Exception):
            pass

        async def scenario():
            server = RaftServer(1, {1: ("127.0.0.1", 0)}, data_dir=self.dir)
            server.raft.load(0.0)
            server.raft.tick(100.0)
            self.assertEqual(server.raft.state, LEADER)
            server.raft.storage.save_log = mock.Mock(side_effect=OSError("no space left on device"))
            await server._client_command({"command": {"op": "SET", "key": "k", "value": 1}})

        with mock.patch("core.node.os._exit", side_effect=Stopped) as stopped, self.assertRaises(Stopped):
            asyncio.run(scenario())
        stopped.assert_called_once_with(1)


class TestStartingTwice(InTempDir):
    def test_the_second_process_leaves_the_first_ones_files_alone(self):
        async def scenario():
            with socket.create_server(("127.0.0.1", 0)) as first:
                second = RaftServer(1, {1: first.getsockname()}, data_dir=self.dir)
                second.raft.storage.load = mock.Mock(side_effect=AssertionError("read the first one's files"))
                with self.assertRaises(OSError):
                    await second.run()

        asyncio.run(scenario())


class TestRealProcesses(unittest.TestCase):
    """The rest of the suite calls RaftNode directly, so it cannot see a message the
    server forgets to route or a socket opened before the vote has been read."""

    def survives(self, engine):
        result = asyncio.run(kill.run(engine, seconds=8, seed=1))
        self.assertEqual(result["problems"], [])
        self.assertGreater(result["kills"], 3)
        self.assertGreater(result["writes"], 100)

    def test_files_under_kill_9(self):
        self.survives("files")

    @needs_nexus
    def test_nexus_under_kill_9(self):
        self.survives("nexus")

    def test_a_node_killed_past_a_compaction_catches_up(self):
        async def scenario():
            cluster = kill.Cluster("files", 3)
            try:
                for node in cluster.ports:
                    cluster.start(node)
                views = await cluster.settle()
                lagging = next(v["node"] for v in views if v["state"] != "leader")
                cluster.kill(lagging)
                for i in range(100):
                    self.assertTrue(await cluster.command({"op": "SET", "key": f"k{i:03}", "value": i}))
                cluster.start(lagging)
                views = await cluster.settle()
                rows = await cluster.command({"op": "SCAN", "start": "k010", "end": "k013"})
                return next(v for v in views if v["node"] == lagging), rows["value"]
            finally:
                cluster.close()

        view, rows = asyncio.run(scenario())
        self.assertEqual(len(view["store"]), 100)
        self.assertGreater(view["snapshot_index"], 0)
        self.assertEqual(rows, [["k010", 10], ["k011", 11], ["k012", 12]])


if __name__ == "__main__":
    unittest.main()
