import sys
import asyncio
from core.node import RaftNode

# The cluster topology, hardcoded for the prototype.
CLUSTER_NODES = [1, 2, 3, 4, 5]


# boot the asynchronous cluster node
async def boot_node(node_id: int):
    print(f"\n--- nexus cluster booting: node {node_id} ---")

    # define the cluster topology (hardcoded for prototype)
    cluster_peers = [peer for peer in CLUSTER_NODES if peer != node_id]

    node = RaftNode(node_id, cluster_peers)

    # run the raft daemon indefinitely
    await asyncio.gather(
        node.listen_for_heartbeats()
    )


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print(f"error: node id required. usage: python cluster_cli.py "
              f"<{CLUSTER_NODES[0]}-{CLUSTER_NODES[-1]}>")
        sys.exit(1)

    # Validate before booting. Previously a non-integer raised a bare ValueError
    # traceback, and an in-range-looking id outside the topology crashed inside
    # list.remove with nothing to indicate what the caller got wrong.
    try:
        target_id = int(sys.argv[1])
    except ValueError:
        print(f"error: node id must be an integer, got {sys.argv[1]!r}")
        sys.exit(1)

    if target_id not in CLUSTER_NODES:
        print(f"error: node id {target_id} is not in the cluster topology "
              f"{CLUSTER_NODES}")
        sys.exit(1)

    try:
        asyncio.run(boot_node(target_id))
    except KeyboardInterrupt:
        print(f"\n--- node {target_id} shutting down ---")