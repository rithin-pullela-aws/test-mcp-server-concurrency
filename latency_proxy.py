#!/usr/bin/env python3
"""Async HTTP proxy that adds fixed latency to each request.

Simulates the network round trip to a remote OpenSearch cluster
(e.g. a managed AWS OpenSearch domain) when benchmarking locally.
Fully async, so the proxy itself never serializes requests.

Usage: python latency_proxy.py [listen_port] [target_port] [delay_ms]
"""
import asyncio
import sys

from aiohttp import ClientSession, web

LISTEN_PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 9250
TARGET = f"http://localhost:{int(sys.argv[2]) if len(sys.argv) > 2 else 9200}"
DELAY_S = (int(sys.argv[3]) if len(sys.argv) > 3 else 100) / 1000.0

HOP_HEADERS = {
    "host",
    "content-length",
    "transfer-encoding",
    "connection",
    "content-encoding",  # aiohttp auto-decompresses; body is plain
    "accept-encoding",
}


async def handle(request: web.Request) -> web.Response:
    await asyncio.sleep(DELAY_S)  # simulated network latency
    body = await request.read()
    headers = {k: v for k, v in request.headers.items() if k.lower() not in HOP_HEADERS}
    session: ClientSession = request.app["session"]
    async with session.request(
        request.method, TARGET + str(request.rel_url), data=body, headers=headers
    ) as upstream:
        resp_body = await upstream.read()
        resp_headers = {
            k: v for k, v in upstream.headers.items() if k.lower() not in HOP_HEADERS
        }
        return web.Response(status=upstream.status, body=resp_body, headers=resp_headers)


async def on_startup(app: web.Application) -> None:
    app["session"] = ClientSession()


async def on_cleanup(app: web.Application) -> None:
    await app["session"].close()


def main() -> None:
    app = web.Application()
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    app.router.add_route("*", "/{tail:.*}", handle)
    print(f"Latency proxy :{LISTEN_PORT} -> {TARGET} (+{DELAY_S*1000:.0f}ms)")
    web.run_app(app, host="127.0.0.1", port=LISTEN_PORT, print=None)


if __name__ == "__main__":
    main()
