import asyncio
import json
import struct
from typing import Any, Awaitable, Callable, Dict, Optional

# Every RPC is bounded so that a silently partitioned peer cannot stall an election.
RPC_TIMEOUT = 0.5

# Messages are framed as a 4-byte big-endian length followed by that many bytes of
# JSON. The first version did a single read(4096) and assumed one RPC arrived in one
# TCP segment, which holds on localhost for small messages and fails for an
# AppendEntries carrying a long log.
_HEADER = struct.Struct(">I")
MAX_MESSAGE = 16 * 1024 * 1024


async def write_message(writer: asyncio.StreamWriter, payload: Dict[str, Any]) -> None:
    body = json.dumps(payload).encode("utf-8")
    writer.write(_HEADER.pack(len(body)) + body)
    await writer.drain()


async def read_message(reader: asyncio.StreamReader) -> Optional[Dict[str, Any]]:
    try:
        header = await reader.readexactly(_HEADER.size)
    except asyncio.IncompleteReadError:
        return None  # clean close before a message started
    (length,) = _HEADER.unpack(header)
    if length > MAX_MESSAGE:
        raise ValueError(f"message of {length} bytes exceeds the {MAX_MESSAGE} byte limit")
    body = await reader.readexactly(length)
    return json.loads(body.decode("utf-8"))


class TCPTransport:
    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.server: Optional[asyncio.base_events.Server] = None

    async def bind(self, rpc_handler: Callable[[Dict[str, Any]], Awaitable[Dict[str, Any]]]):
        """Claims the address without accepting anything. Raises OSError if it is taken."""

        async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            try:
                request = await read_message(reader)
                if request is None:
                    return
                response = await rpc_handler(request)
                await write_message(writer, response)
            except (asyncio.IncompleteReadError, ConnectionError, ValueError, json.JSONDecodeError) as e:
                print(f"[transport] dropped a malformed or truncated request: {e}")
            finally:
                writer.close()
                try:
                    await writer.wait_closed()
                except OSError:
                    pass

        self.server = await asyncio.start_server(handle_client, self.host, self.port, start_serving=False)

    async def start_listening(self) -> None:
        """Begins to answer on the bound address."""
        await self.server.start_serving()

    async def close(self) -> None:
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()

    async def send_rpc(self, target_host: str, target_port: int, payload: Dict[str, Any],
                       timeout: float = RPC_TIMEOUT) -> Optional[Dict[str, Any]]:
        """
        Opens a TCP socket, transmits the RPC payload, and awaits the response.

        The whole exchange is bounded by `timeout`. A refused connection fails
        fast, but a peer that is partitioned away rather than dead accepts nothing
        and refuses nothing, so without an explicit bound this coroutine waits
        forever and the caller's election timer never fires.
        """
        writer = None
        try:
            async with asyncio.timeout(timeout):
                reader, writer = await asyncio.open_connection(target_host, target_port)
                await write_message(writer, payload)
                return await read_message(reader)
        except (TimeoutError, asyncio.TimeoutError):
            # Peer is partitioned or too slow. Treated the same as a dead peer:
            # return None and let the Raft layer count it as a missing vote.
            return None
        except (ConnectionRefusedError, OSError, asyncio.IncompleteReadError):
            # The target node is down, the host is unreachable, or it hung up mid-reply.
            return None
        except (ValueError, json.JSONDecodeError):
            # Peer sent something that is not a Raft RPC.
            return None
        finally:
            if writer is not None:
                writer.close()
                try:
                    await writer.wait_closed()
                except OSError:
                    pass
