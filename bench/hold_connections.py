"""Open N keep-alive HTTP connections to a gateway and hold them idle.

Each connection sends one `GET /healthz` and reads the response, so the
gateway has accepted and served it, then the connection stays open.
Prints "held <n>" once all are open, then waits until it is killed.

Usage: python3 bench/hold_connections.py <host> <port> <count>
Standard library only.
"""

import asyncio
import sys

REQUEST = b"GET /healthz HTTP/1.1\r\nHost: bench\r\nConnection: keep-alive\r\n\r\n"
BATCH = 100  # stay well under the listen backlog (somaxconn is 128 on macOS)


async def open_one(host, port):
    reader, writer = await asyncio.open_connection(host, port)
    writer.write(REQUEST)
    await writer.drain()
    head = await reader.readuntil(b"\r\n\r\n")
    if b" 200 " not in head.split(b"\r\n", 1)[0]:
        raise RuntimeError("healthz did not return 200")
    length = 0
    for line in head.split(b"\r\n"):
        if line.lower().startswith(b"content-length:"):
            length = int(line.split(b":", 1)[1])
    if length:
        await reader.readexactly(length)
    return writer


async def main(host, port, count):
    held = []
    while len(held) < count:
        n = min(BATCH, count - len(held))
        held += await asyncio.gather(*(open_one(host, port) for _ in range(n)))
    print(f"held {len(held)}", flush=True)
    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], int(sys.argv[2]), int(sys.argv[3])))
