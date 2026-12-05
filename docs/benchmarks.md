# Local benchmarks and stress tests

The workload is synthetic. Measurements use the optimized Waybrace binary
on an Apple M2 with 8 logical CPUs and macOS 27.2.1 (arm64), built with
Rust 1.100.1. The client, gateway, Python mock, and file-backed SQLite
database share the host. No commercial model service participates.

```sh
cargo build --locked --release
python3 scripts/release_lab.py scenarios
python3 scripts/release_lab.py stress --samples 240 --workers 24
python3 scripts/release_lab.py benchmark --samples 120 --workers 8 --repetitions 3
```

## Benchmark

Each of the six scenarios used three fresh runs, 12 sequential warmup
requests per run, and 120 measured requests per run. Warmup took 5–30 ms
and the measured periods took 30–283 ms. The mock replies with a fixed
short text result and a synthetic usage record. Each client request opens
a loopback HTTP connection. All 2,160 measured requests completed with
HTTP 200, and the mock counted 120 dispatches per measured run. Each
gateway run also recorded 132 dispatch markers including warmup.

Figures are medians of the three per-run measurements. The three latency
columns report client-observed round trip through body completion in
milliseconds. The RSS and CPU columns cover only the gateway. RSS is
sampled after load and CPU is process time during the measured interval.
The database column includes SQLite files remaining after graceful stop.
The direct run leaves an idle gateway available and sends traffic to the
mock.

| Scenario | Workers | Completions/s | p50 ms | p95 ms | p99 ms | RSS MiB | CPU s | SQLite KiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Direct mock | 1 | 3,893.3 | 0.248 | 0.288 | 0.343 | 11.64 | 0.00 | 88 |
| Gateway, buffered | 1 | 974.9 | 0.980 | 1.126 | 1.522 | 14.00 | 0.09 | 280 |
| Gateway, SSE | 1 | 957.2 | 1.000 | 1.170 | 1.461 | 14.05 | 0.09 | 280 |
| Concurrent gateway | 8 | 1,052.0 | 3.333 | 7.884 | 91.971 | 15.19 | 0.10 | 284 |
| Ledger admission and settlement under contention | 16 | 1,090.8 | 8.803 | 12.317 | 87.083 | 15.73 | 0.10 | 288 |
| Concurrent gateway with operational recording | 8 | 449.1 | 8.654 | 47.870 | 105.073 | 16.16 | 0.13 | 432 |

The SSE first-event p50, p95, and p99 were 0.779, 0.887, and 1.192 ms.
The harness measures the first normalized downstream data event. Its JSON
output preserves each run separately, including response statuses and
durable marker counts. The short windows, small responses, shared CPU,
and loopback transport limit generalization. The concurrent p99s varied
substantially across runs. RSS sampling does not establish a peak. These
results do not predict production throughput or upstream model latency.

## Release stress and faults

The 240-request run used 24 client workers, four Tokio worker threads,
and 16 global gateway request slots. It mixed all three protocol paths,
streams and buffered replies, target selection, slow readers, and
disconnects. The operations endpoint was polled during the burst and an
unreachable local collector exercised exporter backpressure. The run
returned 25 HTTP 200 responses, 210 global capacity denials, three
per-key capacity denials, and two budget denials. Five subsequent
per-key probes gave two HTTP 200s and three rate denials.

The mock observed 33 dispatches against 33 durable markers. The ledger
held 26 settled, six uncertain, and one dispatched attempt, with 1,302
microdollars still available. The harness checked for duplicate durable
finalization, oversubscription, and leaked work. Active request, stream,
and attempt gauges returned to zero, with no target permits held. It
observed 193 failed telemetry exports, 52 export queue drops, four log
queue drops, and seven operational storage drops. Counts can vary under
different scheduling.

An extended run with `stress --samples 2000 --workers 32` recorded 48
HTTP 200 responses, 1,782 global capacity denials, four per-key capacity
denials, 26 rate denials, and 140 budget denials. It received 53 mock
requests against 53 durable markers, including five uncertain attempts
and one dispatched attempt. The budget retained 1,222 microdollars.

An additional shutdown test stopped the gateway with a committed stream
active. The client stream ended, and the single dispatch remained
attributable in the ledger. The 19 fault scenarios made 29 mock
dispatches in total, matching 29 durable markers. They exercised
target saturation, retry and fallback, breaker opening and recovery,
oversized and malformed frames, timeouts, and post-commit abort without
replacement. The preflight TLS fixtures, financial crash checkpoints,
and concurrent breaker-generation checks run in the Rust test suite.
