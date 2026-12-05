# Local gateway operations

M3 configurations remain valid. Omit `telemetry` to disable logs and exports.
Omit `telemetry.operations` to leave the operational port closed. When
enabled, the HTTP/1 operational listener uses a different literal loopback
socket from the data plane and provider targets. It requires a separate
256-bit credential of the form `wb_ops_<64 hex digits>`, resolved only at
runtime from the configured environment variable. Protect the loopback
environment, the process environment, and any local curl credential file.

| Setting | Default | Bounds or accepted values |
| --- | --- | --- |
| `telemetry.logs` | `off` | `off`, `text`, `json` |
| `telemetry.verbosity` | `info` | `warn`, `info`, `debug` |
| `operations.listener` | required | literal loopback address with a nonzero port |
| `operations.credential_env` | required | environment variable name |
| `operations.metrics` | `true` | Enables the authenticated `/metrics` route |
| `operations.connections` | 8 | 1–32 simultaneous connections |
| `operations.query_ms` | 350 | 25–2,000 ms per query and header read. Each connection has twice this deadline. |
| `operations.recent` | 16 | 1–50 records per snapshot |
| `operations.refresh_ms` | 1,000 | 250–10,000 ms between monitor refreshes |
| `operations.records.queue` | 64 | 1–256 waiting records |
| `operations.records.max_records` | 2,048 | 1–10,000 retained records |
| `operations.records.max_age_seconds` | 86,400 | 1–604,800 seconds |
| `operations.records.cleanup_batch` | 32 | 1–128 expired records per cleanup transaction |
| `otlp.endpoint` | required | `http://<literal loopback>:<port>/v1/traces` |
| `otlp.queue` / `otlp.batch` | 128 / 16 | 1–512 / 1–32 spans. A batch fits in the queue. |
| `otlp.timeout_ms` | 250 | 10–1,000 ms per export |
| `otlp.sample_every` | 1 | 1–10,000. Export each Nth request by its process-local sequence. |

The operational interface accepts authenticated GET on `/metrics`,
`/v1/snapshot`, `/v1/requests/REQUEST_ID`, and
`/v1/requests/REQUEST_ID/trace`. Query strings and request bodies are rejected.
Responses are capped at 192 KiB. The two SQLite read connections are owned by
the gateway and opened read-only. The monitor uses the network interface and
never opens SQLite. Snapshot components are sampled independently. A
temporarily unavailable database read or an absent latency sample is JSON
`null`. Budget values come from the financial ledger.

## Metrics

All metrics begin with `waybrace_`. Counter values reset on gateway restart.
Metrics serve no financial purpose. Target names and the fixed categories in
this table are the only label sources. At most 64 configured targets produce
16 series each, including histogram buckets and per-target gauges. The
registry has fewer than 1,200 series at the maximum target count.

| Suffix | Observation |
| --- | --- |
| `authenticated_requests_total` | Accepted gateway credentials, including requests later rejected |
| `rejected_requests_total{class}` | 4xx or 5xx headers handed to Hyper, grouped by `client` or `server` |
| `upstream_dispatches_total` | Transport starts HTTP execution after a durable dispatch marker. This cannot determine remote receipt. |
| `retries_total`, `fallbacks_total` | Actual outbound executions. Retry repeats the previous target, fallback uses the first actual send on a later candidate. |
| `upstream_failures_total{failure}`, `target_failures_total{target}` | Classified failures for started executions without an observed provider completion |
| `breaker_transitions_total{to}`, `breaker_state{target}` | Each live circuit transition. Scraped target state is 0 closed, 1 open, 2 half-open, or -1 unavailable. |
| `budget_denials_total`, `settlement_failures_total` | Denied budget reservations and failed durable finalization calls |
| `usage_evidence_total{kind}` | The `reported`, `partial`, or `unknown` evidence category at finalization |
| `cancellations_total` | Connection interruption, watchdog expiry, or shutdown before successful delivery |
| `telemetry_dropped_total{reason}` | Locally observable pipeline drops and retention failures. A process crash can lose uncounted work. |
| `active_requests`, `active_streams`, `active_upstream_attempts` | Request admissions, committed SSE responses, and actual outbound executions. Connection or attempt teardown releases their gauges. |
| `concurrency_capacity{scope}`, `operational_queue_depth` | Configured request or target capacity and waiting operational records |
| `request_duration_seconds` | Header acceptance to connection teardown |
| `attempt_duration_seconds` | Transport execution start to recorded attempt outcome |
| `first_event_seconds`, `target_first_event_seconds{target}` | Transport execution start to the first meaningful parsed event or successful non-stream completion |

Histogram buckets are 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 5,
and 30 seconds plus the cumulative infinity bucket. The monitor shows a
mean only after an observation.

## Logs and OTLP

Text and JSON events go to stderr through a 128-entry queue with a 4 KiB cap
per event. Stable event names include `routing_decision` at debug level,
`upstream_dispatch`, `attempt_end`, `provider_completed`,
`attempt_accounting`, `downstream_headers`, `downstream_delivery`, and
`breaker_transition`. They carry explicit safe fields. Provider completion,
transport delivery, and financial outcome have separate events. Retained
routing metadata includes configured aliases, never arbitrary requested names.

OTLP exports sampled completed request spans over HTTP/protobuf. Each span
gets an internal trace identity and carries the request ID and observed
delivery outcome. The client ignores ambient proxies, redirects, retries,
OTLP request headers and incoming propagation. Collector error bodies are
unread and the request path never waits for the exporter. The worker flushes
pending spans within the gateway shutdown budget and abandons remaining work
at that deadline. The local fixture verifies OTLP HTTP/protobuf.

## Inspection, retention, and replay

The recorder publishes a bounded queue after connection teardown. Writes use
one connection with zero busy wait and a 100 ms operation deadline.
Records have at most 192 events and 64 KiB of serialized JSON. Cleanup runs
every 10 seconds and deletes only expired operational rows in bounded batches.
At capacity new records are dropped until cleanup frees space. The financial
tables have independent retention and their historical state is preserved.

`inspect` shows current durable attempt evidence alongside available routing
events and classifies the trace as `complete`, `incomplete`,
`accounting_only`, or `missing_or_expired`. Export succeeds only for
replayable complete records. A trace contains schema and algorithm versions,
ordered target names and caps, effective timing policy, monotonic nanoseconds
relative to request start, observed availability and breaker generation,
and ordered admission, dispatch, outcome, and accounting events.

`replay` runs the production policy function on the recorded inputs. It
verifies decisions and reports the first divergence as a one-based event
index. It uses neither the financial database nor a provider. Concurrent
breaker schedules and generated model text are outside its guarantee.
Exit 0 verifies the record, exit 3 reports divergence, exit 1 rejects an
invalid, oversized, incompatible, or incomplete record, and exit 2 indicates
invalid command-line invocation.

The local mock accepts `--scenario`, `--seed`, and `--plan`. Plans use
`waybrace-fault-v1`, deriving a per-step word from SHA-256 over the seed,
scenario, and ordinal. The fragmented scenario turns the word into a write
width. Use `--delay-ms` and the configured gateway deadlines for delayed
first event, idle, cancellation, or saturation tests. A recovery scenario
needs a threshold of one and a subsequent request after cooldown. Route
NDJSON faults to Ollama. Mock stdout reports the applied fault and path.
Equal seeds reproduce the planned writes and faults. Kernel timing and
concurrent acceptance order are independent observations.

## Terminal monitor

Use an interactive terminal for both stdin and stdout. Tab and Shift-Tab switch
views, j/k or arrow keys select a recent request, Enter fetches its detail,
and / filters the existing local list. Use q or Ctrl-C to quit. The monitor
honors `NO_COLOR`; stale data shows its age and a disconnected state. It has
at most one live fetch at a time and restores the terminal on normal exit,
interrupt, or recoverable error. The terminal cannot be restored by a process
that the operating system terminates without notice.
