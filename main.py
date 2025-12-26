import asyncio
import struct
from typing import Callable, Optional


class MTProtoTransport(asyncio.Protocol):
    """
    MTProto-style transport layer (non-blocking, event-driven)

    Features:
    - Length-prefixed framing (4 bytes, little-endian)
    - Fully non-blocking
    - No await read / drain
    - No task cancellation
    """

    def __init__(self, on_message: Callable[[bytes], None]):
        self.transport: Optional[asyncio.Transport] = None
        self.on_message = on_message

        self._buffer = bytearray()
        self._write_paused = False

    # Called when TCP connection is established
    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport

    # Called when raw TCP data arrives
    def data_received(self, data: bytes) -> None:
        self._buffer.extend(data)
        self._process_buffer()

    # MTProto-style framing parser
    def _process_buffer(self) -> None:
        while True:
            # Need at least 4 bytes for length
            if len(self._buffer) < 4:
                return

            length = struct.unpack_from("<I", self._buffer, 0)[0]

            # Wait until full message is available
            if len(self._buffer) < 4 + length:
                return

            payload = bytes(self._buffer[4:4 + length])

            # Remove processed frame
            del self._buffer[:4 + length]

            # Deliver complete message
            self.on_message(payload)

    # Non-blocking send
    def send(self, payload: bytes) -> None:
        if not self.transport or self._write_paused:
            return

        frame = struct.pack("<I", len(payload)) + payload
        self.transport.write(frame)

    # Backpressure handling
    def pause_writing(self) -> None:
        self._write_paused = True

    def resume_writing(self) -> None:
        self._write_paused = False

    # Connection closed
    def connection_lost(self, exc: Optional[Exception]) -> None:
        print("Connection lost:", exc)

    # Graceful shutdown
    def close(self) -> None:
        if self.transport:
            self.transport.close()


async def main():
    loop = asyncio.get_running_loop()
    recv_queue = asyncio.Queue()

    def on_message(message: bytes) -> None:
        recv_queue.put_nowait(message)

    transport, protocol = await loop.create_connection(
        lambda: MTProtoTransport(on_message),
        host="127.0.0.1",
        port=9000,
    )

    # Send MTProto-style messages
    protocol.send(b"ping")
    protocol.send(b"hello world")

    # Receive messages independently
    while True:
        msg = await recv_queue.get()
        print("MTPROTO MESSAGE:", msg)


asyncio.run(main())
