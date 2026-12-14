"""
A Raft node as a process: the RaftNode state machine from core/raft.py, driven by
asyncio time and connected to its peers over TCP.

All of the algorithm is in RaftNode. This file only turns its outgoing requests
into TCP calls, feeds responses back in, answers incoming RPCs, and serves client
commands.
"""

import asyncio
import os
from typing import Any, Callable, Dict, Optional, Tuple

from core.raft import LEADER, RaftNode, Timing
from core.state_machine import StateMachine
from core.storage import FileStorage
from network.tcp_transport import TCPTransport

TICK = 0.05  # seconds between timer checks; far below every Raft timeout


class RaftServer:
    def __init__(self, node_id: int, addresses: Dict[int, Tuple[str, int]], timing: Timing = Timing(),
                 data_dir: Optional[str] = None, snapshot_threshold: int = 64, engine: str = "files"):
        self.node_id = node_id
        self.addresses = addresses
        peers = [n for n in addresses if n != node_id]
        # One directory per node. A process that comes back reads its term, its vote
        # and its log out of here rather than starting empty, which is the whole
        # reason a crashed node can rejoin without endangering anything committed.
        self.data_dir = data_dir or os.path.join("data", f"node{node_id}")
        # Compact once the applied prefix is this long. Without it the log is the
        # whole history: a restart replays all of it, and a node that has been away
        # is caught up one entry at a time.
        if engine == "nexus":
            from core.nexus_storage import NexusStorage
            storage = NexusStorage(os.path.join(self.data_dir, "db"))
            state_machine = storage.state_machine
        else:
            storage, state_machine = FileStorage(self.data_dir), StateMachine
        self.raft = RaftNode(node_id, peers, timing, on_apply=self._on_apply, storage=storage,
                             state_machine=state_machine, snapshot_threshold=snapshot_threshold)
        host, port = addresses[node_id]
        self.transport = TCPTransport(host, port)
        self._last_report = None
        self._changed = asyncio.Event()

    def _now(self) -> float:
        return asyncio.get_running_loop().time()

    def _on_apply(self, index: int, command: Dict[str, Any]) -> None:
        print(f"[node {self.node_id}] applied #{index}: {command}")

    def _raft(self, call: Callable[..., Any], *args: Any) -> Any:
        """Call into RaftNode, and stop the process if its storage fails.

        By then the node may hold entries or a vote in memory that its disk does not,
        and a leader counts itself among an entry's replicas. Dead is safe: the rest
        of the cluster carries on, and a restart knows only what was really stored.
        """
        try:
            return call(*args)
        except (OSError, RuntimeError) as error:
            print(f"[node {self.node_id}] stopping, storage failed: {error}", flush=True)
            os._exit(1)

    def _wake(self) -> None:
        """Let everything in _until look again."""
        changed, self._changed = self._changed, asyncio.Event()
        changed.set()

    async def _until(self, done: Callable[[], bool], seconds: float) -> bool:
        deadline = self._now() + seconds
        while not done():
            try:
                await asyncio.wait_for(self._changed.wait(), deadline - self._now())
            except TimeoutError:
                return done()
        return True

    def _report(self) -> None:
        r = self.raft
        view = (r.state, r.current_term, r.leader_id)
        if view != self._last_report:
            self._last_report = view
            leader = f", leader {r.leader_id}" if r.leader_id is not None else ""
            print(f"[node {self.node_id}] term {r.current_term}: {r.state}{leader}")

    async def run(self) -> None:
        # The address is claimed first, so starting a node twice fails here and not
        # after the second one has been through the first one's files. Nothing is
        # answered until they have been read: a request answered from term 0 could
        # hand out a vote this node has already given.
        await self.transport.bind(self._handle)
        self.raft.load(self._now())
        print(f"[node {self.node_id}] recovered from {self.data_dir}: term {self.raft.current_term}, "
              f"voted for {self.raft.voted_for}, {len(self.raft.log)} log entries, "
              f"applied through {self.raft.last_applied}")
        await self.transport.start_listening()
        host, port = self.addresses[self.node_id]
        print(f"[node {self.node_id}] listening on {host}:{port}")
        while True:
            for request in self._raft(self.raft.tick, self._now()):
                asyncio.create_task(self._send(request))
            self._report()
            self._wake()
            await asyncio.sleep(TICK)

    async def _send(self, request: Dict[str, Any]) -> None:
        to = request.pop("to")
        host, port = self.addresses[to]
        response = await self.transport.send_rpc(host, port, request)
        if response is None or "rpc_type" not in response:
            return  # lost, or refused: Raft retries on the next election or heartbeat
        for follow_up in self._raft(self.raft.handle_response, response, self._now()):
            asyncio.create_task(self._send(follow_up))
        self._wake()

    async def _handle(self, request: Dict[str, Any]) -> Dict[str, Any]:
        kind = request.get("rpc_type")
        if kind in ("RequestVote", "AppendEntries", "InstallSnapshot"):
            return self._raft(self.raft.handle_request, request, self._now())
        if kind == "ClientCommand":
            return await self._client_command(request)
        if kind == "Status":
            r = self.raft
            return {"node": self.node_id, "state": r.state, "term": r.current_term, "leader": r.leader_id,
                    "log_length": len(r.log), "snapshot_index": r.snapshot_index,
                    "commit_index": r.commit_index, "store": r.kv.kv_store}
        return {"error": f"unknown rpc_type {kind!r}"}

    async def _linearizable_read(self, read: Callable[[], Any]) -> Dict[str, Any]:
        """Answer a read only after a majority has confirmed we still lead.

        Reading the local store directly was wrong in exactly one case, and it is
        the case that matters: a leader that has been partitioned away still thinks
        it leads, and would keep answering with a value the rest of the cluster has
        already moved past.
        """
        read_id, requests = self.raft.read_barrier(self._now())
        if read_id is None:
            return {"ok": False, "leader": self.raft.leader_id}
        for request in requests:
            asyncio.create_task(self._send(request))

        term = self.raft.current_term

        def lost() -> bool:
            return self.raft.state != LEADER or self.raft.current_term != term

        ready = False

        def settled() -> bool:
            nonlocal ready
            ready = ready or self.raft.read_ready(read_id)
            return ready or lost()

        await self._until(settled, 3.0)
        if ready:
            return {"ok": True, "value": read()}
        self.raft.cancel_read(read_id)
        return {"ok": False, "leader": self.raft.leader_id, "error": "leadership not confirmed"}

    async def _client_command(self, request: Dict[str, Any]) -> Dict[str, Any]:
        command = request["command"]
        if command.get("op") == "GET":
            return await self._linearizable_read(lambda: self.raft.kv.get(command["key"]))
        if command.get("op") == "SCAN":
            return await self._linearizable_read(
                lambda: self.raft.kv.scan(command["start"], command.get("end", ""), command.get("limit", -1)))

        index = self._raft(self.raft.propose, command)
        if index is None:
            return {"ok": False, "leader": self.raft.leader_id}
        for message in self.raft.replicate(self._now()):
            asyncio.create_task(self._send(message))

        # Answer once the entry is applied, which means a majority stored it.
        term = self.raft.current_term
        await self._until(lambda: self.raft.last_applied >= index or self.raft.current_term != term, 3.0)
        if self.raft.current_term != term:
            # Lost leadership; the entry may be overwritten, or may still commit.
            return {"ok": False, "leader": self.raft.leader_id, "error": "leadership lost before commit"}
        if self.raft.last_applied < index:
            return {"ok": False, "leader": self.raft.leader_id, "error": "not committed in time"}
        # Still the leader that appended it, and a leader never overwrites its own
        # log. Asking the log for its term would be wrong here: the entry may have
        # been compacted away already.
        return {"ok": True, "index": index, "leader": self.raft.leader_id}
