"""
Run a node, or talk to a running cluster.

    python cluster_cli.py node 1          # start node 1 (1 through 5), one process each
    python cluster_cli.py node 1 --engine nexus   # on nexus_db rather than plain files
    python cluster_cli.py set color blue  # write through whichever node is leader
    python cluster_cli.py get color
    python cluster_cli.py scan a m        # keys from a up to but not including m
    python cluster_cli.py status          # every node's view of the cluster

`python cluster_cli.py 1` still starts node 1.
"""

import asyncio
import sys

from core.node import RaftServer
from network.tcp_transport import TCPTransport

# The cluster topology, hardcoded for the prototype.
CLUSTER = {n: ("127.0.0.1", 9000 + n) for n in range(1, 6)}


def usage() -> None:
    print(__doc__.strip())
    sys.exit(1)


async def call(node: int, payload: dict):
    host, port = CLUSTER[node]
    return await TCPTransport(host, 0).send_rpc(host, port, payload, timeout=4.0)


async def client_command(command: dict) -> None:
    # Ask any node; follow the leader hint it returns.
    tried = set()
    node = 1
    while node not in tried:
        tried.add(node)
        reply = await call(node, {"rpc_type": "ClientCommand", "command": command})
        if reply is None:
            node = next((n for n in CLUSTER if n not in tried), node)
            continue
        if reply.get("ok"):
            print(reply.get("value") if command["op"] in ("GET", "SCAN") else f"committed at index {reply['index']} by node {node}")
            return
        if reply.get("leader"):
            node = reply["leader"]
            continue
        node = next((n for n in CLUSTER if n not in tried), node)
    print("no leader reachable; is a majority of nodes running?")
    sys.exit(1)


async def status() -> None:
    for node in CLUSTER:
        reply = await call(node, {"rpc_type": "Status"})
        if reply is None:
            print(f"node {node}: down")
        else:
            print(f"node {node}: term {reply['term']} {reply['state']:<9} leader {reply['leader']}  "
                  f"log {reply['log_length']}  snapshot {reply.get('snapshot_index', 0)}  "
                  f"committed {reply['commit_index']}  {reply['store']}")


def main(argv: list[str]) -> None:
    if not argv:
        usage()
    if argv[0].isdigit():
        argv = ["node", argv[0]]

    engine = "files"
    if "--engine" in argv:
        at = argv.index("--engine")
        engine = argv[at + 1] if at + 1 < len(argv) else ""
        if engine not in ("files", "nexus"):
            print("error: --engine is files or nexus")
            sys.exit(1)
        argv = argv[:at] + argv[at + 2:]

    cmd = argv[0]
    if cmd == "node" and len(argv) == 2:
        # Validate before booting. A non-integer or an id outside the topology used
        # to fail deep inside startup with nothing to say what the caller got wrong.
        try:
            node_id = int(argv[1])
        except ValueError:
            print(f"error: node id must be an integer, got {argv[1]!r}")
            sys.exit(1)
        if node_id not in CLUSTER:
            print(f"error: node id {node_id} is not in the cluster topology {sorted(CLUSTER)}")
            sys.exit(1)
        try:
            asyncio.run(RaftServer(node_id, CLUSTER, engine=engine).run())
        except KeyboardInterrupt:
            print(f"\n--- node {node_id} shutting down ---")
    elif cmd == "set" and len(argv) == 3:
        asyncio.run(client_command({"op": "SET", "key": argv[1], "value": argv[2]}))
    elif cmd == "del" and len(argv) == 2:
        asyncio.run(client_command({"op": "DEL", "key": argv[1]}))
    elif cmd == "get" and len(argv) == 2:
        asyncio.run(client_command({"op": "GET", "key": argv[1]}))
    elif cmd == "scan" and len(argv) in (2, 3):
        asyncio.run(client_command({"op": "SCAN", "start": argv[1], "end": argv[2] if len(argv) == 3 else ""}))
    elif cmd == "status" and len(argv) == 1:
        asyncio.run(status())
    else:
        usage()


if __name__ == "__main__":
    main(sys.argv[1:])
