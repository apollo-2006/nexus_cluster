"""
Stable storage for the parts of a Raft node that may not be forgotten.

Figure 2 of the paper marks currentTerm, votedFor and the log as persistent, with
the rule that they are on stable storage *before* the node answers the RPC that
changed them. Both halves matter. A node that forgets a vote can vote twice in one
term and elect two leaders; a node that forgets an entry it acknowledged can leave
a committed entry held by a minority, and a later leader may then overwrite it.

RaftNode itself stays free of I/O: it calls a Storage, and which one it gets is
the caller's choice. The TCP server uses FileStorage, the deterministic tests use
MemoryStorage, and the browser demo keeps NullStorage, which remembers nothing.
"""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass, field
from typing import Any, Protocol


@dataclass
class PersistentState:
    term: int = 0
    voted_for: int | None = None
    entries: list[dict[str, Any]] = field(default_factory=list)  # {"term", "command"}
    snapshot_index: int = 0
    snapshot_term: int = 0
    snapshot: dict[str, Any] | None = None
    applied: int | None = None  # set by a storage whose state machine is on disk too


class Storage(Protocol):
    def save_state(self, term: int, voted_for: int | None) -> None: ...

    def save_log(self, first_index: int, entries: list[dict[str, Any]], snapshot_index: int) -> None:
        """Replace everything from first_index on with `entries`."""

    def save_snapshot(self, index: int, term: int, snapshot: dict[str, Any],
                      entries: list[dict[str, Any]]) -> None: ...

    def load(self) -> PersistentState: ...


class NullStorage:
    """Remembers nothing. A node using it comes back from a crash empty."""

    def save_state(self, term: int, voted_for: int | None) -> None:
        pass

    def save_log(self, first_index: int, entries: list[dict[str, Any]], snapshot_index: int) -> None:
        pass

    def save_snapshot(self, index: int, term: int, snapshot: dict[str, Any],
                      entries: list[dict[str, Any]]) -> None:
        pass

    def load(self) -> PersistentState:
        return PersistentState()


class MemoryStorage:
    """Survives a RaftNode being restarted, not the process exiting.

    This is what the simulation crashes and recovers nodes against: it models the
    disk without needing one, so a test can assert that a recovered node really did
    come back with the term, vote and log it had acknowledged.
    """

    def __init__(self) -> None:
        self.state = PersistentState()

    def save_state(self, term: int, voted_for: int | None) -> None:
        self.state.term, self.state.voted_for = term, voted_for

    def save_log(self, first_index: int, entries: list[dict[str, Any]], snapshot_index: int) -> None:
        keep = first_index - snapshot_index - 1
        self.state.entries = self.state.entries[:keep] + [dict(e) for e in entries]

    def save_snapshot(self, index: int, term: int, snapshot: dict[str, Any],
                      entries: list[dict[str, Any]]) -> None:
        self.state.snapshot_index, self.state.snapshot_term = index, term
        self.state.snapshot = dict(snapshot)
        self.state.entries = [dict(e) for e in entries]

    def load(self) -> PersistentState:
        s = self.state
        return PersistentState(s.term, s.voted_for, [dict(e) for e in s.entries],
                               s.snapshot_index, s.snapshot_term,
                               dict(s.snapshot) if s.snapshot is not None else None)


def _write_atomically(path: str, payload: bytes) -> None:
    """Write, flush, fsync, rename, then fsync the directory.

    Without the rename the reader can find a half written file; without the fsyncs
    the rename can reach the disk before the bytes it points at, which is the same
    thing after a power cut.
    """
    directory = os.path.dirname(os.path.abspath(path)) or "."
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=".tmp-")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise
    dir_fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


class FileStorage:
    """One directory per node: state.json, log.jsonl, snapshot.json.

    The log is appended to and fsynced, since that is the common path. A truncation,
    which only happens when a new leader overwrites entries a node never committed,
    rewrites the file: rare enough to be worth the simplicity.

    The first line of the log is {"base": n}, the index before its first entry. The
    log and the snapshot are two files and a crash can land between writing them, so
    the log has to say for itself which entries it holds.
    """

    def __init__(self, directory: str) -> None:
        self.dir = directory
        os.makedirs(self.dir, exist_ok=True)
        self.state_path = os.path.join(self.dir, "state.json")
        self.log_path = os.path.join(self.dir, "log.jsonl")
        self.snapshot_path = os.path.join(self.dir, "snapshot.json")
        self._count: int | None = None  # entries in the log file, once it has been read

    def save_state(self, term: int, voted_for: int | None) -> None:
        _write_atomically(self.state_path, json.dumps({"term": term, "voted_for": voted_for}).encode())

    def save_log(self, first_index: int, entries: list[dict[str, Any]], snapshot_index: int) -> None:
        keep = first_index - snapshot_index - 1
        if self._count is None:
            self.load()
        if keep < self._count or not os.path.exists(self.log_path):
            # A conflicting suffix: rewrite what is left, then the new entries.
            self._rewrite_log(self._read_log()[1][:keep] + entries, snapshot_index)
            return
        with open(self.log_path, "ab") as handle:
            for entry in entries:
                handle.write(json.dumps(entry).encode() + b"\n")
            handle.flush()
            os.fsync(handle.fileno())
        self._count += len(entries)

    def save_snapshot(self, index: int, term: int, snapshot: dict[str, Any],
                      entries: list[dict[str, Any]]) -> None:
        # Snapshot first. If the process dies between the two, the node comes back
        # with a snapshot and a log that still holds the entries it covers, and
        # load() drops those; the other order would lose them.
        _write_atomically(self.snapshot_path,
                          json.dumps({"index": index, "term": term, "state": snapshot}).encode())
        self._rewrite_log(entries, index)

    def _rewrite_log(self, entries: list[dict[str, Any]], base: int) -> None:
        _write_atomically(self.log_path, b"".join(json.dumps(e).encode() + b"\n" for e in [{"base": base}, *entries]))
        self._count = len(entries)

    def _read_log(self) -> tuple[int | None, list[dict[str, Any]]]:
        """The index the log starts after (None in a log that predates the header)
        and its complete entries."""
        if not os.path.exists(self.log_path):
            return None, []
        entries = []
        with open(self.log_path, "rb") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    entries.append(json.loads(line))
                except json.JSONDecodeError:
                    # A crash during an append leaves a partial final line. Every
                    # complete record before it still stands.
                    break
        if entries and "base" in entries[0]:
            return entries[0]["base"], entries[1:]
        return None, entries

    def load(self) -> PersistentState:
        state = PersistentState()
        if os.path.exists(self.state_path):
            # Not caught: these files are replaced whole, so one that does not parse
            # was damaged afterwards. Carrying on from term 0 would forget a vote.
            with open(self.state_path, "rb") as handle:
                saved = json.load(handle)
            state.term = int(saved["term"])
            state.voted_for = saved["voted_for"]
        if os.path.exists(self.snapshot_path):
            with open(self.snapshot_path, "rb") as handle:
                saved = json.load(handle)
            state.snapshot_index = int(saved["index"])
            state.snapshot_term = int(saved["term"])
            state.snapshot = saved["state"]
        base, entries = self._read_log()
        if base is None:
            base = state.snapshot_index
        if base > state.snapshot_index:
            raise RuntimeError(f"{self.log_path} starts after index {base}, past the snapshot at {state.snapshot_index}")
        state.entries = entries[state.snapshot_index - base:]
        self._count = len(state.entries)
        if os.path.exists(self.log_path):
            # A torn last line would swallow the next append, and entries from before
            # the snapshot would be counted as if they came after it.
            self._rewrite_log(state.entries, state.snapshot_index)
        return state
