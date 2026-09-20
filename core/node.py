"""
A Raft node as a process: the RaftNode state machine from core/raft.py, driven by
asyncio time and connected to its peers over TCP.

All of the algorithm is in RaftNode. This file only turns its outgoing requests
into TCP calls, feeds responses back in, answers incoming RPCs, and serves client
commands.
"""

import asyncio
import os
from typing import Any, Dict, Optional, Tuple

from core.raft import LEADER, RaftNode, Timing
from core.storage import FileStorage
from network.tcp_transport import TCPTransport

TICK = 0.05  # seconds between timer checks; far below every Raft timeout


class RaftServer:
    def __init__(self, node_id: int, addresses: Dict[int, Tuple[str, int]], timing: Timing = Timing(),
                 data_dir: Optional[str] = None, snapshot_threshold: int = 64):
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
        self.raft = RaftNode(node_id, peers, timing, on_apply=self._on_apply,
                             storage=FileStorage(self.data_dir), snapshot_threshold=snapshot_threshold)
        host, port = addresses[node_id]
        self.transport = TCPTransport(host, port)
        self._last_report = None

    def _now(self) -> float:
        return asyncio.get_running_loop().time()

    def _on_apply(self, index: int, command: Dict[str, Any]) -> None:
        print(f"[node {self.node_id}] applied #{index}: {command}")

    def _report(self) -> None:
        r = self.raft
        view = (r.state, r.current_term, r.leader_id)
        if view != self._last_report:
            self._last_report = view
            leader = f", leader {r.leader_id}" if r.leader_id is not None else ""
            print(f"[node {self.node_id}] term {r.current_term}: {r.state}{leader}")

    async def run(self) -> None:
        await self.transport.start_listening(self._handle)
        host, port = self.addresses[self.node_id]
        print(f"[node {self.node_id}] listening on {host}:{port}")
        self.raft.load(self._now())
        print(f"[node {self.node_id}] recovered from {self.data_dir}: term {self.raft.current_term}, "
              f"voted for {self.raft.voted_for}, {len(self.raft.log)} log entries")
        while True:
            for request in self.raft.tick(self._now()):
                asyncio.create_task(self._send(request))
            self._report()
            await asyncio.sleep(TICK)

    async def _send(self, request: Dict[str, Any]) -> None:
        to = request.pop("to")
        host, port = self.addresses[to]
        response = await self.transport.send_rpc(host, port, request)
        if response is None:
            return  # lost: Raft retries on the next election or heartbeat
        for follow_up in self.raft.handle_response(response, self._now()):
            asyncio.create_task(self._send(follow_up))

    async def _handle(self, request: Dict[str, Any]) -> Dict[str, Any]:
        kind = request.get("rpc_type")
        if kind in ("RequestVote", "AppendEntries"):
            return self.raft.handle_request(request, self._now())
        if kind == "ClientCommand":
            return await self._client_command(request)
        if kind == "Status":
            r = self.raft
            return {"node": self.node_id, "state": r.state, "term": r.current_term, "leader": r.leader_id,
                    "log_length": len(r.log), "snapshot_index": r.snapshot_index,
                    "commit_index": r.commit_index, "store": r.kv.kv_store}
        return {"error": f"unknown rpc_type {kind!r}"}

    async def _linearizable_read(self, key: str) -> Dict[str, Any]:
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
        deadline = self._now() + 3.0
        while self._now() < deadline:
            if self.raft.read_ready(read_id):
                return {"ok": True, "value": self.raft.kv.get(key)}
            if self.raft.state != LEADER or self.raft.current_term != term:
                break
            await asyncio.sleep(TICK)

        self.raft.cancel_read(read_id)
        return {"ok": False, "leader": self.raft.leader_id, "error": "leadership not confirmed"}

    async def _client_command(self, request: Dict[str, Any]) -> Dict[str, Any]:
        command = request["command"]
        if command.get("op") == "GET":
            return await self._linearizable_read(command["key"])

        index = self.raft.propose(command)
        if index is None:
            return {"ok": False, "leader": self.raft.leader_id}
        # Answer once the entry is applied, which means a majority stored it.
        term = self.raft.current_term
        deadline = self._now() + 3.0
        while self._now() < deadline:
            if self.raft.last_applied >= index:
                committed = self.raft.term_at(index) == term
                return {"ok": committed, "index": index, "leader": self.raft.leader_id}
            if self.raft.current_term != term:
                break  # lost leadership; the entry may be overwritten
            await asyncio.sleep(TICK)
        return {"ok": False, "leader": self.raft.leader_id, "error": "not committed in time"}
