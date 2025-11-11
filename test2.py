#!/usr/bin/env python3
import asyncio
import json
import os
from dataclasses import dataclass
from statistics import mean, median
from time import perf_counter
from typing import Dict, List, Optional, Tuple

import httpx
from urllib.parse import urlparse, urlunparse


# ---------- Config (defaults can be overridden via CLI) ----------
DEFAULT_URL = "http://localhost:9900/mcp"
DEFAULT_AUTH = None  # e.g., "Bearer abc123" or None
DEFAULT_TOOL = "ListIndexTool"
DEFAULT_NUM = 50           # total requests
DEFAULT_CONCURRENCY = 20   # concurrent workers
DEFAULT_TIMEOUT = 30.0     # seconds
# ----------------------------------------------------------------


def p95(xs: List[float]) -> float:
    if not xs:
        return float("nan")
    xs = sorted(xs)
    i = int(round(0.95 * (len(xs) - 1)))
    return xs[i]


def ensure_trailing_slash(url: str) -> str:
    u = urlparse(url)
    if not u.path.endswith("/"):
        u = u._replace(path=u.path + "/")
    return urlunparse(u)


def build_payload(tool_name: str, request_id: str = "1") -> Dict:
    # Matches your JSON-RPC body shape
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "tools/call",
        "params": {
            "name": tool_name,
            "arguments": {}
        }
    }


def build_headers(auth: Optional[str]) -> Dict[str, str]:
    # Accept includes SSE because your server streams
    h = {
        "Accept": "application/json, text/event-stream",
        "Content-Type": "application/json",
    }
    if auth:
        h["Authorization"] = auth
    return h


async def do_one_request(
    client: httpx.AsyncClient,
    url: str,
    payload: Dict,
    timeout: float,
) -> Tuple[bool, float, Optional[str]]:
    t0 = perf_counter()
    try:
        # Use streaming so we can consume SSE bodies
        async with client.stream("POST", url, json=payload, timeout=timeout) as r:
            r.raise_for_status()
            ct = (r.headers.get("content-type") or "").lower()

            if "text/event-stream" in ct:
                # Just drain the SSE stream to EOF; we don't need to parse it for concurrency timing
                async for _ in r.aiter_bytes():
                    pass
            else:
                # Non-streaming JSON (if the server ever returns it)
                await r.aread()

        return True, perf_counter() - t0, None

    except httpx.HTTPStatusError as e:
        # Surface a snippet of the response body to help debugging
        body = ""
        try:
            body = (await e.response.aread()).decode(errors="ignore")[:500]
        except Exception:
            try:
                body = e.response.text[:500]
            except Exception:
                body = ""
        return False, perf_counter() - t0, f"{e} | body={body!r}"

    except Exception as e:
        return False, perf_counter() - t0, repr(e)


async def sequential(
    url: str,
    tool_name: str,
    n: int,
    auth: Optional[str],
    timeout: float,
) -> Tuple[List[float], float, List[str]]:
    headers = build_headers(auth)
    times: List[float] = []
    errors: List[str] = []
    async with httpx.AsyncClient(headers=headers, http2=True, follow_redirects=True) as client:
        # Warm-up
        await do_one_request(client, url, build_payload(tool_name, "warmup"), timeout)
        # Timed
        for i in range(n):
            ok, dt, err = await do_one_request(client, url, build_payload(tool_name, str(i + 1)), timeout)
            if ok:
                times.append(dt)
            else:
                errors.append(err or "unknown error")
    return times, sum(times), errors


async def concurrent_single_client(
    url: str,
    tool_name: str,
    n: int,
    auth: Optional[str],
    timeout: float,
) -> Tuple[List[float], float, List[str]]:
    headers = build_headers(auth)
    async with httpx.AsyncClient(headers=headers, http2=True, follow_redirects=True) as client:
        # Warm-up
        await do_one_request(client, url, build_payload(tool_name, "warmup"), timeout)

        async def one(i: int):
            return await do_one_request(client, url, build_payload(tool_name, str(i + 1)), timeout)

        t0 = perf_counter()
        results = await asyncio.gather(*[one(i) for i in range(n)], return_exceptions=False)
        total = perf_counter() - t0

    times: List[float] = []
    errors: List[str] = []
    for ok, dt, err in results:
        (times if ok else errors).append(dt if ok else (err or "unknown error"))
    return times, total, errors


async def concurrent_multi_client(
    url: str,
    tool_name: str,
    n: int,
    auth: Optional[str],
    timeout: float,
    concurrency: int,
) -> Tuple[List[float], float, List[str]]:
    headers = build_headers(auth)

    # Worker pool that creates its own AsyncClient (separate connection pool)
    sem = asyncio.Semaphore(concurrency)

    async def one(i: int):
        async with sem:
            async with httpx.AsyncClient(headers=headers, http2=True, follow_redirects=True) as client:
                return await do_one_request(client, url, build_payload(tool_name, str(i + 1)), timeout)

    t0 = perf_counter()
    results = await asyncio.gather(*[one(i) for i in range(n)], return_exceptions=False)
    total = perf_counter() - t0

    times: List[float] = []
    errors: List[str] = []
    for ok, dt, err in results:
        (times if ok else errors).append(dt if ok else (err or "unknown error"))
    return times, total, errors


def summarize(label: str, times: List[float], total: Optional[float] = None, errors: Optional[List[str]] = None):
    print(f"\n{label}")
    if times:
        print(f"  per-call  avg={mean(times):.3f}s  med={median(times):.3f}s  p95={p95(times):.3f}s  count={len(times)}")
    else:
        print("  no successful calls")
    if total is not None:
        print(f"  wall time total={total:.3f}s")
        if times:
            print(f"  sum of per-request times={sum(times):.3f}s")
    if errors:
        print(f"  errors={len(errors)} (first: {errors[0]})")


async def ramp_multi_client(
    url: str,
    tool_name: str,
    auth: Optional[str],
    timeout: float,
    steps: List[int],
    n_per_step: int,
):
    print("\nRAMP TEST (multi-client)")
    for c in steps:
        times, total, errs = await concurrent_multi_client(
            url=url,
            tool_name=tool_name,
            n=n_per_step,
            auth=auth,
            timeout=timeout,
            concurrency=c,
        )
        avg = mean(times) if times else float("nan")
        print(f"  C={c:<3} total={total:.3f}s  avg={avg:.3f}s  p95={p95(times):.3f}s  errs={len(errs)}")


@dataclass
class Args:
    url: str = DEFAULT_URL
    auth: Optional[str] = DEFAULT_AUTH
    tool: str = DEFAULT_TOOL
    n: int = DEFAULT_NUM
    c: int = DEFAULT_CONCURRENCY
    timeout: float = DEFAULT_TIMEOUT


def parse_args() -> Args:
    import argparse

    p = argparse.ArgumentParser(description="Concurrency test (pure Python) for MCP-like JSON-RPC endpoint (SSE-aware)")
    p.add_argument("--url", default=DEFAULT_URL, help="Server URL")
    p.add_argument("--auth", default=DEFAULT_AUTH, help='Authorization header value, e.g. "Bearer TOKEN"')
    p.add_argument("--tool", default=DEFAULT_TOOL, help="Tool name")
    p.add_argument("-n", type=int, default=DEFAULT_NUM, help="Total requests")
    p.add_argument("-c", type=int, default=DEFAULT_CONCURRENCY, help="Concurrency for multi-client test and ramp")
    p.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help="Per-request timeout (s)")
    p.add_argument("--ramp", action="store_true", help="Run ramp test after main tests")
    p.add_argument("--ramp-steps", default="1,2,4,8,16,32", help="Comma list of concurrencies for ramp")
    p.add_argument("--ramp-n", type=int, default=50, help="Requests per ramp step")
    a = p.parse_args()
    return Args(
        url=ensure_trailing_slash(a.url),   # normalize once
        auth=a.auth,
        tool=a.tool,
        n=a.n,
        c=a.c,
        timeout=a.timeout,
    ), a


async def main():
    args, raw = parse_args()

    print("=== SEQUENTIAL (single client, sequential awaits) ===")
    seq_times, seq_total, seq_errs = await sequential(args.url, args.tool, args.n, args.auth, args.timeout)
    summarize("Sequential", seq_times, seq_total, seq_errs)

    print("\n=== CONCURRENT (single client, n awaits) ===")
    c1_times, c1_total, c1_errs = await concurrent_single_client(args.url, args.tool, args.n, args.auth, args.timeout)
    summarize("Concurrent (1 client)", c1_times, c1_total, c1_errs)

    print("\n=== CONCURRENT (multi-client, connection pools per worker) ===")
    cn_times, cn_total, cn_errs = await concurrent_multi_client(
        args.url, args.tool, args.n, args.auth, args.timeout, concurrency=args.c
    )
    summarize("Concurrent (N clients)", cn_times, cn_total, cn_errs)

    # Interpretation
    if seq_times:
        print("\n=== ANALYSIS ===")
        print(f"Sequential wall: {seq_total:.3f}s")
        print(f"Concurrent(1c) wall: {c1_total:.3f}s")
        print(f"Concurrent(Nc) wall: {cn_total:.3f}s")

        if c1_total < 0.7 * seq_total:
            print("✓ Single shared client appears concurrent.")
        else:
            print("↯ Single shared client likely serialized by session/conn limits.")

        if cn_total < 0.7 * seq_total:
            print("✓ Server appears to handle requests concurrently (multi-client).")
        else:
            print("✗ Server appears sequential or under-provisioned (or backend bottleneck).")

    # Optional ramp
    if raw.ramp:
        steps = [int(x) for x in raw.ramp_steps.split(",") if x.strip()]
        await ramp_multi_client(args.url, args.tool, args.auth, args.timeout, steps, raw.ramp_n)


if __name__ == "__main__":
    asyncio.run(main())
