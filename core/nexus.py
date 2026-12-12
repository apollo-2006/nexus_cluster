"""
nexus_db from Python: the C++ engine's shared library through ctypes.

https://github.com/apollo-2006/nexus_db is expected next to this repository, built
with `make`. NEXUS_LIB points somewhere else.
"""

from __future__ import annotations

import ctypes
import os
import struct
from typing import Iterable, Iterator

Op = tuple[bytes, bytes | None]  # (key, value), or (key, None) to delete it

_U32 = struct.Struct("<I")
_lib: ctypes.CDLL | None = None


class NexusError(RuntimeError):
    """The engine refused a call. A write that raised this may still turn up after a
    restart, if it reached the log and only the sync failed."""


def library_path() -> str:
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    return os.environ.get("NEXUS_LIB") or os.path.join(root, "nexus_db", "libnexus.so")


def available() -> bool:
    return os.path.exists(library_path())


def _load() -> ctypes.CDLL:
    global _lib
    if _lib is None:
        lib = ctypes.CDLL(library_path())
        size, blob = ctypes.c_size_t, ctypes.c_char_p
        out = [ctypes.POINTER(ctypes.c_void_p), ctypes.POINTER(size)]
        lib.db_open.argtypes, lib.db_open.restype = [blob], ctypes.c_void_p
        lib.db_error.argtypes, lib.db_error.restype = [], blob
        lib.db_write.argtypes, lib.db_write.restype = [ctypes.c_void_p, blob, size, ctypes.c_int], ctypes.c_int
        lib.db_read.argtypes, lib.db_read.restype = [ctypes.c_void_p, blob, size, *out], ctypes.c_int
        lib.db_range.argtypes = [ctypes.c_void_p, blob, size, blob, size, ctypes.c_longlong, *out]
        lib.db_range.restype = ctypes.c_longlong
        lib.db_free_string.argtypes, lib.db_free_string.restype = [ctypes.c_void_p], None
        lib.db_destroy.argtypes, lib.db_destroy.restype = [ctypes.c_void_p], None
        _lib = lib
    return _lib


def _records(data: bytes) -> Iterator[tuple[bytes, bytes]]:
    at = 0
    while at < len(data):
        at += 1  # flags: a scan only returns live records
        fields = []
        for _ in range(2):
            (length,) = _U32.unpack_from(data, at)
            fields.append(data[at + 4:at + 4 + length])
            at += 4 + length
        yield fields[0], fields[1]


class NexusDB:
    def __init__(self, directory: str) -> None:
        self._lib = _load()
        self._db = self._lib.db_open(os.fsencode(directory))
        if not self._db:
            raise NexusError(self._reason())

    def _reason(self) -> str:
        return self._lib.db_error().decode(errors="replace")

    def write(self, ops: Iterable[Op], sync: bool = False) -> None:
        """Apply every op or none of them. With sync, they and every write made
        before them are on the device when this returns."""
        out = bytearray()
        for key, value in ops:
            out.append(1 if value is None else 0)
            out += _U32.pack(len(key)) + key + _U32.pack(len(value or b"")) + (value or b"")
        if self._lib.db_write(self._db, bytes(out), len(out), int(sync)) < 0:
            raise NexusError(self._reason())

    def _take(self, pointer: ctypes.c_void_p, length: ctypes.c_size_t) -> bytes:
        try:
            return ctypes.string_at(pointer, length.value)
        finally:
            self._lib.db_free_string(pointer)

    def get(self, key: bytes) -> bytes | None:
        pointer, length = ctypes.c_void_p(), ctypes.c_size_t()
        found = self._lib.db_read(self._db, key, len(key), ctypes.byref(pointer), ctypes.byref(length))
        if found < 0:
            raise NexusError(self._reason())
        return self._take(pointer, length) if found else None

    def scan(self, start: bytes, end: bytes = b"", limit: int = -1) -> list[tuple[bytes, bytes]]:
        """Live keys with start <= key < end, in order. An empty end is no bound."""
        pointer, length = ctypes.c_void_p(), ctypes.c_size_t()
        rows = self._lib.db_range(self._db, start, len(start), end, len(end), limit,
                                  ctypes.byref(pointer), ctypes.byref(length))
        if rows < 0:
            raise NexusError(self._reason())
        return list(_records(self._take(pointer, length)))

    def close(self) -> None:
        if self._db:
            self._lib.db_destroy(self._db)
            self._db = None
