import asyncio
import json
from typing import Callable, Awaitable, Optional, Dict, Any

# Every RPC is bounded so that a silently partitioned peer cannot stall an election.
RPC_TIMEOUT = 0.5


class TCPTransport:
    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.server = None

    async def start_listening(self, rpc_handler: Callable[[Dict[str, Any]], Awaitable[Dict[str, Any]]]):
        """Boots the asynchronous TCP server to listen for incoming Raft RPCs."""

        async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            try:
                # Read the incoming payload (max 4KB for prototype)
                data = await reader.read(4096)
                if not data:
                    return

                # Decode the JSON RPC
                request = json.loads(data.decode('utf-8'))

                # Pass to the Node's logical handler and await the response
                response_dict = await rpc_handler(request)

                # Encode and send the response back over the wire
                writer.write(json.dumps(response_dict).encode('utf-8'))
                await writer.drain()
            except Exception as e:
                print(f"[Transport Error] Failed handling client: {e}")
            finally:
                writer.close()
                await writer.wait_closed()

        self.server = await asyncio.start_server(handle_client, self.host, self.port)
        print(f"[Transport] Node binding to {self.host}:{self.port}...")

    async def send_rpc(self, target_host: str, target_port: int, payload: str,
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
                # Attempt to connect to the peer
                reader, writer = await asyncio.open_connection(target_host, target_port)

                # Fire the payload
                writer.write(payload.encode('utf-8'))
                await writer.drain()

                # Await the peer's response
                data = await reader.read(4096)

            if not data:
                return None
            return json.loads(data.decode('utf-8'))

        except (TimeoutError, asyncio.TimeoutError):
            # Peer is partitioned or too slow. Treated the same as a dead peer:
            # return None and let the Raft layer count it as a missing vote.
            return None
        except (ConnectionRefusedError, OSError):
            # The target node is down, or the host is unreachable.
            return None
        except json.JSONDecodeError:
            # Peer sent something that is not a Raft RPC.
            return None
        finally:
            if writer is not None:
                writer.close()
                try:
                    await writer.wait_closed()
                except OSError:
                    pass