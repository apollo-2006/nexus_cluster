"""
A node's whole disk as one nexus_db: the Raft log, the vote, and the key-value
store the log drives.

Keeping them in one database is what makes the pieces agree after a crash. The
engine has a single write-ahead log, so what survives is always a prefix of what
was written, and a batch survives whole or not at all:

    m/raft      {"term", "voted_for"}
    m/base      {"index", "term"} of the last entry compacted away
    m/applied   index of the last entry whose effect is in k/
    l/<index>   one Raft log entry, index as 8 big-endian bytes so keys sort by it
    k/<key>     one key of the replicated store

Applying an entry writes its effect and m/applied in one batch, so an entry is
applied exactly once however often the process dies. Those batches are not synced.
They do not need to be: the entry itself already is, and a synced write later on
takes everything before it down too.

It is also what makes compaction cheap. The store is on disk already, so there is
no snapshot to write: compacting deletes the log entries the store has absorbed.
"""

from __future__ import annotations

import json
import struct
from typing import Any

from core.nexus import NexusDB, Op
from core.state_machine import StateMachine
from core.storage import PersistentState

RAFT, BASE, APPLIED = b"m/raft", b"m/base", b"m/applied"
LOG, LOG_END = b"l/", b"l0"  # '0' is the byte after '/'
KEY, KEY_END = b"k/", b"k0"


def _entry_key(index: int) -> bytes:
    return LOG + struct.pack(">Q", index)


def _json(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":")).encode()


class NexusStorage:
    def __init__(self, directory: str) -> None:
        self.db = NexusDB(directory)
        self._first, self._last = 1, 0  # the entries on disk, so a truncation knows what to delete

    def state_machine(self) -> NexusStateMachine:
        return NexusStateMachine(self.db)

    def save_state(self, term: int, voted_for: int | None) -> None:
        self.db.write([(RAFT, _json({"term": term, "voted_for": voted_for}))], sync=True)

    def save_log(self, first_index: int, entries: list[dict[str, Any]], snapshot_index: int) -> None:
        ops: list[Op] = [(_entry_key(first_index + i), _json(e)) for i, e in enumerate(entries)]
        last = first_index + len(entries) - 1
        ops += [(_entry_key(i), None) for i in range(last + 1, self._last + 1)]
        self.db.write(ops, sync=True)
        self._last = last

    def trim(self, index: int, term: int) -> None:
        """Drop log entries up to `index`. Their effect is in the store already."""
        ops: list[Op] = [(BASE, _json({"index": index, "term": term}))]
        ops += [(_entry_key(i), None) for i in range(self._first, index + 1)]
        # Synced, so the applied batches this makes irreplaceable are down with it.
        self.db.write(ops, sync=True)
        self._first = index + 1

    def save_snapshot(self, index: int, term: int, snapshot: dict[str, Any],
                      entries: list[dict[str, Any]]) -> None:
        """Adopt another node's state: store, log and position in one batch."""
        incoming = {KEY + k.encode(): _json(v) for k, v in snapshot.get("kv", {}).items()}
        ops: list[Op] = [(key, None) for key, _ in self.db.scan(KEY, KEY_END) if key not in incoming]
        ops += incoming.items()
        ops += [(_entry_key(i), None) for i in range(self._first, self._last + 1)]
        ops += [(_entry_key(index + 1 + i), _json(e)) for i, e in enumerate(entries)]
        ops += [(BASE, _json({"index": index, "term": term})), (APPLIED, _json(index))]
        self.db.write(ops, sync=True)
        self._first, self._last = index + 1, index + len(entries)

    def load(self) -> PersistentState:
        raft = json.loads(self.db.get(RAFT) or b'{"term": 0, "voted_for": null}')
        base = json.loads(self.db.get(BASE) or b'{"index": 0, "term": 0}')
        rows = self.db.scan(LOG, LOG_END)
        indices = [struct.unpack(">Q", key[len(LOG):])[0] for key, _ in rows]
        if indices != list(range(base["index"] + 1, base["index"] + 1 + len(rows))):
            raise RuntimeError("the Raft log on disk has a hole in it")
        self._first, self._last = base["index"] + 1, base["index"] + len(rows)
        applied = json.loads(self.db.get(APPLIED) or b"0")
        if not base["index"] <= applied <= self._last:
            # Entries reach the log before their effects reach the store, so this is
            # a log that lost something. Rejoining would put it back in the vote.
            raise RuntimeError(f"the store has applied entry {applied}, but the log ends at {self._last}")
        return PersistentState(raft["term"], raft["voted_for"], [json.loads(value) for _, value in rows],
                               base["index"], base["term"], None,
                               applied=applied)

    def close(self) -> None:
        self.db.close()


class NexusStateMachine(StateMachine):
    durable = True

    def __init__(self, db: NexusDB) -> None:
        self.db = db

    @property
    def kv_store(self) -> dict[str, Any]:  # type: ignore[override]
        return {key[len(KEY):].decode(): json.loads(value) for key, value in self.db.scan(KEY, KEY_END)}

    def apply(self, command: dict[str, Any], index: int = 0) -> None:
        ops: list[Op] = [(APPLIED, _json(index))]
        if command.get("op") == "SET":
            ops.append((KEY + command["key"].encode(), _json(command["value"])))
        elif command.get("op") == "DEL":
            ops.append((KEY + command["key"].encode(), None))
        self.db.write(ops)

    def get(self, key: str) -> Any:
        value = self.db.get(KEY + key.encode())
        return None if value is None else json.loads(value)

    def scan(self, start: str, end: str = "", limit: int = -1) -> list[tuple[str, Any]]:
        rows = self.db.scan(KEY + start.encode(), KEY + end.encode() if end else KEY_END, limit)
        return [(key[len(KEY):].decode(), json.loads(value)) for key, value in rows]

    def snapshot(self) -> dict[str, Any]:
        return {"kv": self.kv_store}

    def restore(self, snapshot: dict[str, Any]) -> None:
        """Nothing to do: NexusStorage.save_snapshot writes the store and the log
        position in one batch, so there is no moment with one and not the other."""
