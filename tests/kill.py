"""
A real cluster under kill -9: processes, sockets and disks, nothing simulated.

Writers each own a few keys and write 1, 2, 3, ... to them. Readers read any key
from any node. Meanwhile nodes are killed at random, the leader more often than
chance, sometimes all of them at once, and started again on the same directory.

With one writer per key and values that only grow, linearizability comes down to
three checks on each read: it returns at least the last value acknowledged before
it started, at most the last value sent before it ended, and no less than any read
that finished before it began.

    python -m tests.kill --engine nexus --seconds 60 --seed 1
"""

from __future__ import annotations

import argparse
import asyncio
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from collections import defaultdict
from typing import Any

from network.tcp_transport import TCPTransport

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NODE = """
import asyncio, json, sys
from core.node import RaftServer
from core.raft import Timing
node, ports, directory, engine = json.loads(sys.argv[1])
server = RaftServer(node, {int(n): ("127.0.0.1", p) for n, p in ports.items()}, Timing(0.3, 0.6, 0.1),
                    data_dir=directory, snapshot_threshold=32, engine=engine)
asyncio.run(server.run())
"""


def free_ports(n: int) -> list[int]:
    sockets = [socket.create_server(("127.0.0.1", 0)) for _ in range(n)]
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    return ports


class Cluster:
    def __init__(self, engine: str, n: int = 5) -> None:
        self.engine, self.dir = engine, tempfile.mkdtemp(prefix="raft-kill-")
        self.ports = dict(zip(range(1, n + 1), free_ports(n)))
        self.processes: dict[int, subprocess.Popen] = {}
        self.leader: int | None = None  # whoever answered last

    def start(self, node: int) -> None:
        import json
        args = json.dumps([node, self.ports, os.path.join(self.dir, str(node)), self.engine])
        with open(os.path.join(self.dir, f"{node}.log"), "a") as log:
            self.processes[node] = subprocess.Popen([sys.executable, "-c", NODE, args], cwd=ROOT, stdout=log, stderr=log)

    def kill(self, node: int) -> None:
        self.processes[node].kill()
        self.processes[node].wait()

    def up(self) -> list[int]:
        return [n for n, p in self.processes.items() if p.poll() is None]

    def log(self, node: int) -> str:
        with open(os.path.join(self.dir, f"{node}.log")) as handle:
            return handle.read()

    def close(self) -> None:
        for process in self.processes.values():
            process.kill()
            process.wait()
        shutil.rmtree(self.dir, ignore_errors=True)

    async def call(self, node: int, payload: dict[str, Any], timeout: float = 4.0) -> dict[str, Any] | None:
        return await TCPTransport("", 0).send_rpc("127.0.0.1", self.ports[node], payload, timeout)

    async def command(self, command: dict[str, Any], patience: float = 10.0, rng: Any = random) -> dict[str, Any] | None:
        """Try nodes, following leader hints, until one answers ok."""
        deadline, node = time.monotonic() + patience, self.leader or rng.choice(list(self.ports))
        while time.monotonic() < deadline:
            reply = await self.call(node, {"rpc_type": "ClientCommand", "command": command})
            if reply and reply.get("ok"):
                self.leader = node
                return reply
            hint = reply.get("leader") if reply else None
            if hint and hint != node:
                node = hint
            else:
                node = rng.choice(list(self.ports))
                await asyncio.sleep(0.02)
        return None

    async def settle(self, patience: float = 20.0) -> list[dict[str, Any]]:
        """Wait for every node to be up and to have applied the same prefix."""
        deadline, views = time.monotonic() + patience, []
        while time.monotonic() < deadline:
            views = [await self.call(n, {"rpc_type": "Status"}) for n in self.ports]
            if all(views) and len({v["commit_index"] for v in views}) == 1 and any(v["state"] == "leader" for v in views):
                break
            await asyncio.sleep(0.1)
        return views


async def run(engine: str, seconds: float, seed: int, writers: int = 4, readers: int = 4) -> dict[str, Any]:
    rng = random.Random(seed)
    cluster = Cluster(engine)
    keys = {w: [f"w{w}-{k}" for k in range(3)] for w in range(writers)}
    sent: dict[str, list[tuple[float, int]]] = defaultdict(list)    # key -> (when it was sent, value)
    acked: dict[str, list[tuple[float, int]]] = defaultdict(list)   # key -> (when it was acknowledged, value)
    reads: dict[str, list[tuple[float, float, int]]] = defaultdict(list)
    latency: list[float] = []
    stop = time.monotonic() + seconds
    kills = 0

    async def write(w: int) -> None:
        value = 0
        while time.monotonic() < stop:
            value += 1
            key = rng.choice(keys[w])
            start = time.monotonic()
            sent[key].append((start, value))
            if await cluster.command({"op": "SET", "key": key, "value": value}, rng=rng):
                acked[key].append((time.monotonic(), value))
                latency.append(time.monotonic() - start)

    async def read() -> None:
        while time.monotonic() < stop:
            key = rng.choice([k for ks in keys.values() for k in ks])
            start = time.monotonic()
            reply = await cluster.command({"op": "GET", "key": key}, rng=rng)
            if reply:
                reads[key].append((start, time.monotonic(), reply["value"] or 0))
            await asyncio.sleep(0.01)

    async def disrupt() -> None:
        nonlocal kills
        while time.monotonic() < stop:
            await asyncio.sleep(rng.uniform(0.3, 1.5))
            roll, up = rng.random(), cluster.up()
            if roll < 0.25:
                victims = up
            elif roll < 0.7:
                views = [v for v in [await cluster.call(n, {"rpc_type": "Status"}, 0.5) for n in up] if v]
                victims = [v["node"] for v in views if v["state"] == "leader"]
            else:
                victims = rng.sample(up, min(len(up), rng.choice([1, 2])))
            for node in victims:
                cluster.kill(node)
                kills += 1
            await asyncio.sleep(rng.uniform(0.0, 1.0))
            for node in cluster.ports:
                if node not in cluster.up():
                    cluster.start(node)

    problems: list[str] = []
    try:
        for node in cluster.ports:
            cluster.start(node)
        await cluster.settle()
        stop = time.monotonic() + seconds
        await asyncio.gather(disrupt(), *(write(w) for w in range(writers)), *(read() for _ in range(readers)))
        views = await cluster.settle()
        if not all(views) or len({v["commit_index"] for v in views}) != 1:
            problems.append("the cluster did not settle: " + str([v and v["commit_index"] for v in views]))
        if any(v and v["store"] != views[0]["store"] for v in views if views[0]):
            problems.append("nodes settled on different stores")
        now = time.monotonic()
        final = next((v["store"] for v in views if v), {})
        for key in sent:
            reads[key].append((now, now, final.get(key, 0)))

        for key, results in reads.items():
            floor = 0
            finished = sorted(results, key=lambda r: r[1])
            at = 0
            for start, end, value in sorted(results):
                while at < len(finished) and finished[at][1] < start:
                    floor = max(floor, finished[at][2])
                    at += 1
                least = max((v for t, v in acked[key] if t < start), default=0)
                most = max((v for t, v in sent[key] if t < end), default=0)
                if not max(least, floor) <= value <= most:
                    problems.append(f"{key}: read {value}, but {least} was acknowledged, {floor} had been read "
                                    f"and {most} was the last one sent")
        for node in cluster.ports:
            if "Traceback" in cluster.log(node):
                problems.append(f"node {node} raised: " + cluster.log(node).split("Traceback")[1].strip().splitlines()[-1])
    finally:
        cluster.close()
    latency.sort()
    return {"engine": engine, "seed": seed, "kills": kills, "writes": len(latency),
            "reads": sum(len(r) for r in reads.values()),
            "p50_ms": round(1000 * latency[len(latency) // 2], 1) if latency else None,
            "p99_ms": round(1000 * latency[len(latency) * 99 // 100], 1) if latency else None, "problems": problems}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--engine", choices=["files", "nexus"], default="nexus")
    parser.add_argument("--seconds", type=float, default=30)
    parser.add_argument("--seed", type=int, default=1)
    options = parser.parse_args()
    result = asyncio.run(run(options.engine, options.seconds, options.seed))
    print({k: v for k, v in result.items() if k != "problems"})
    for problem in result["problems"][:20]:
        print("  " + problem)
    sys.exit(bool(result["problems"]))
