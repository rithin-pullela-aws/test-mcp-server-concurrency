# Benchmark Results: Sync vs Async OpenSearch Client in the MCP Server

Measured impact of the async client migration in
[opensearch-mcp-server-py PR #125](https://github.com/opensearch-project/opensearch-mcp-server-py/pull/125),
comparing the last sync-client release (`0.4.0`) against the first async-client
release with the auth fix (`0.5.2`).

## Setup

- OpenSearch 2.19.0, single node (Docker, security disabled)
- A fully async HTTP proxy ([latency_proxy.py](./latency_proxy.py)) between the
  MCP server and OpenSearch adds a fixed 100 ms delay per request, simulating
  the network round trip to a remote managed cluster. Without simulated
  latency a localhost round trip is ~5 ms, which masks the event-loop blocking
  that this benchmark measures.
- Both versions run in identical environments: Python 3.11, `mcp 1.29.0`,
  `opensearch-py 2.8.0`. The only variable is the MCP server version
  (sync vs async OpenSearch client).
- Server: `opensearch-mcp-server-py --transport stream` (Streamable HTTP),
  tool under test: `ListIndexTool`
- Load generator: [test2.py](./test2.py), N=50 requests, C=20 workers,
  plus a concurrency ramp (C=1..64, 64 requests per step)

## Results

### Sequential baseline (sanity check: both versions identical)

| Version | avg/call | wall time (50 calls) |
|---|---|---|
| 0.4.0 (sync) | 0.255 s | 12.74 s |
| 0.5.2 (async) | 0.253 s | 12.63 s |

### 50 concurrent requests, single shared client

| Version | wall time | speedup vs sequential |
|---|---|---|
| 0.4.0 (sync) | 12.53 s | 1.02x (fully serialized) |
| 0.5.2 (async) | 2.38 s | 5.3x |

The sync server gains nothing from concurrency: 50 parallel requests take as
long as 50 sequential ones because the blocking OpenSearch call freezes the
event loop.

### Concurrency ramp (multi-client, 64 requests per step)

| C | 0.4.0 wall | 0.4.0 avg latency | 0.5.2 wall | 0.5.2 avg latency |
|---|---|---|---|---|
| 1 | 16.81 s | 0.255 s | 16.84 s | 0.255 s |
| 4 | 16.76 s | 1.033 s | 6.69 s | 0.404 s |
| 8 | 16.55 s | 2.014 s | 5.02 s | 0.595 s |
| 16 | 16.60 s | 4.029 s | 4.15 s | 0.962 s |
| 32 | 16.80 s | 8.237 s | 3.74 s | 1.725 s |
| 64 | 16.69 s | 16.432 s | 3.74 s | 3.455 s |

Two signatures of the sync bottleneck:

1. Wall time is constant (~16.7 s) at every concurrency level: throughput is
   capped at ~3.8 req/s no matter how many clients connect.
2. Average per-request latency grows linearly with concurrency
   (0.26 s at C=1 to 16.4 s at C=64): every request waits behind every other
   request in line.

The async server reaches ~17 req/s at C=64 (4.5x the sync ceiling) with 4.7x
lower average latency, and had not yet plateaued.

## Reproduce

```bash
# 1. OpenSearch
docker run -d --name os-bench -p 9200:9200 \
  -e discovery.type=single-node -e DISABLE_SECURITY_PLUGIN=true \
  opensearchproject/opensearch:2.19.0

# 2. Latency proxy (100 ms)
python latency_proxy.py 9250 9200 100 &

# 3. Server under test (repeat for ==0.4.0 and ==0.5.2)
pip install 'opensearch-mcp-server-py==0.5.2' 'mcp[cli]<2' 'opensearch-py==2.8.0'
OPENSEARCH_URL=http://localhost:9250 OPENSEARCH_NO_AUTH=true \
  opensearch-mcp-server-py --transport stream --port 9900 &

# 4. Benchmark
python test2.py --url http://localhost:9900/mcp -n 50 -c 20 \
  --ramp --ramp-steps 1,4,8,16,32,64 --ramp-n 64
```

Raw output: [results/old-0.4.0.txt](./results/old-0.4.0.txt),
[results/new-0.5.2.txt](./results/new-0.5.2.txt)
