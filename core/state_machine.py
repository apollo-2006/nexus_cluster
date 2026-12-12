from typing import Any, Dict, List, Tuple


class StateMachine:
    """The key-value store the replicated log drives.

    The log itself lives in RaftNode. This only applies committed commands, in log
    order, exactly once each; every node that applies the same prefix of the log
    ends up holding the same store.
    """

    # True when applied state outlives the process, so compacting the log needs no
    # snapshot and a restart has nothing to replay.
    durable = False

    def __init__(self):
        self.kv_store: Dict[str, str] = {}

    def apply(self, command: Dict[str, Any], index: int = 0) -> None:
        op = command.get("op")
        if op == "SET":
            self.kv_store[command["key"]] = command["value"]
        elif op == "DEL":
            self.kv_store.pop(command["key"], None)
        # Unknown commands are ignored rather than raised: every node must reach the
        # same state from the same log, and an exception on one node would not.

    def get(self, key: str):
        return self.kv_store.get(key)

    def scan(self, start: str, end: str = "", limit: int = -1) -> List[Tuple[str, Any]]:
        """Keys with start <= key < end, in order. An empty end is no bound."""
        keys = sorted(k for k in self.kv_store if k >= start and (not end or k < end))
        return [(k, self.kv_store[k]) for k in (keys if limit < 0 else keys[:limit])]

    def snapshot(self) -> Dict[str, Any]:
        """The whole state, which is what a snapshot replaces a log prefix with."""
        return {"kv": dict(self.kv_store)}

    def restore(self, snapshot: Dict[str, Any]) -> None:
        """Adopt a snapshot taken elsewhere, discarding whatever is here."""
        self.kv_store = dict(snapshot.get("kv", {}))
