import asyncio
from time import perf_counter
from fastmcp import Client

SERVER_URL = "http://localhost:9900/mcp"
NUM_CALLS = 5
TOOL_NAME = "ListIndexTool"

async def test_sequential():
    """Test 1: Sequential calls with a single client (after warm-up)."""
    print("=" * 60)
    print("TEST 1: Sequential calls (single client)")
    print("=" * 60)

    # Warm up (avoid cold-start skew)
    async with Client(SERVER_URL) as client:
        await client.call_tool(TOOL_NAME)

    times = []
    async with Client(SERVER_URL) as client:
        for i in range(NUM_CALLS):
            t0 = perf_counter()
            await client.call_tool(TOOL_NAME)
            dt = perf_counter() - t0
            times.append(dt)
            print(f"Call {i+1}: {dt:.3f}s")

    avg_time = sum(times) / len(times)
    total_time = sum(times)
    print(f"\nAverage time per call: {avg_time:.3f}s")
    print(f"Total time: {total_time:.3f}s")
    return avg_time, total_time

async def test_concurrent():
    """Test 2: Concurrent calls with MANY clients (true concurrency), synchronized start."""
    print("\n" + "=" * 60)
    print("TEST 2: Concurrent calls (many clients)")
    print("=" * 60)

    start_event = asyncio.Event()

    async def worker(call_num: int):
        # Open a separate MCP session per task
        async with Client(SERVER_URL) as client:
            # Wait until all workers are ready, then fire at once
            await start_event.wait()
            t0 = perf_counter()
            await client.call_tool(TOOL_NAME)
            dt = perf_counter() - t0
            print(f"Call {call_num}: {dt:.3f}s")
            return dt

    # Create tasks and let them reach the barrier
    tasks = [asyncio.create_task(worker(i+1)) for i in range(NUM_CALLS)]
    await asyncio.sleep(0.05)  # tiny yield to let tasks start and await the barrier

    t_total0 = perf_counter()
    start_event.set()          # simultaneous start
    times = await asyncio.gather(*tasks)
    total_time = perf_counter() - t_total0

    avg_time = sum(times) / len(times)
    print(f"\nAverage time per call: {avg_time:.3f}s")
    print(f"Total time (concurrent): {total_time:.3f}s")
    return avg_time, total_time

async def main():
    seq_avg, seq_total = await test_sequential()
    conc_avg, conc_total = await test_concurrent()

    print("\n" + "=" * 60)
    print("ANALYSIS")
    print("=" * 60)
    print(f"Sequential total time: {seq_total:.3f}s")
    print(f"Concurrent total time: {conc_total:.3f}s")
    speedup = seq_total / conc_total if conc_total > 0 else float('inf')
    print(f"Speedup: {speedup:.2f}x")

    if conc_total < seq_total * 0.7:
        print("\n✓ Server appears to process requests CONCURRENTLY")
    else:
        print("\n✗ Server appears to process requests SEQUENTIALLY (or is under-provisioned)")

if __name__ == "__main__":
    asyncio.run(main())
