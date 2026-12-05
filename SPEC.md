# Waybrace V1 specification

Waybrace is a self-hosted LLM gateway with explicit routing, streaming-safe
failover, durable budget accounting, and deterministic reliability testing.
The target release is **v0.1.0**. The package and executable are `waybrace`.
The Apache-2.0 repository, `orivstelq/waybrace`, stays private until public
release is approved. The product tagline is “Routing. Resilience. Control.”

This document specifies V1 behavior. The roadmap and invariant table track
when that behavior is implemented and tested.

## Purpose and scope

V1 provides one authenticated, OpenAI-compatible text chat endpoint, model
discovery, configured aliases, ordered routing for OpenAI, Anthropic, and
Ollama, bounded resilience policies, and per-attempt accounting. Operators can
inspect sanitized decisions, replay recorded policies, exercise local fault
scenarios, and monitor the instance. Distribution is a standalone executable
and a Docker image.

Tool calling, vision, audio, multimodal inputs, the OpenAI Responses API,
semantic caching, agent orchestration, LLM-driven provider selection,
distributed replicas, multi-region deployments, web dashboards, SaaS billing,
and cloud hosting are outside V1.

## Threat model and deployment

Deploy one gateway process with a local SQLite database on a durable filesystem.
The operator, configuration, host, and any TLS reverse proxy are trusted.
Clients, provider responses, and DNS results are untrusted. Consider stolen
gateway keys, deliberate resource exhaustion, credential disclosure, SSRF,
destination changes after resolution, and interrupted upstream calls. Host
compromise and a provider's internal processing are outside the gateway's
security boundary.

Default the data listener to loopback. Off-host serving requires explicit
`deployment.trusted_tls_proxy` consent and a literal private IPv4 or
unique-local IPv6 interface address. Restrict that interface to a trusted
TLS reverse proxy with network rules. Gateway authentication remains enabled behind the proxy.
Do not infer identity from forwarded headers. Keep metrics and administrative
access local and separately authorized. Run with a dedicated OS identity and
restrict access to configuration, environment secrets, database, and backups.

### Provider destination policy

The executable defaults to explicitly configured loopback protocol mocks.
An explicit local Ollama mode accepts only a literal loopback socket at
`/api/chat` and uses no provider credential. Native mock paths and synthetic
credential checks are retained for existing configurations.

Official OpenAI and Anthropic HTTPS targets require the explicit public
provider opt-in, exact canonical origins and native paths, positive
configured pricing, and the mandatory durable ledger. The connector uses
its own validated DNS lookup results, preserving the official hostname in
HTTP Host and for TLS SNI and verification. It rejects mixed or special-use
answers, never re-resolves at a different layer, and refreshes resolution
on each new connection. It disables redirects, proxies, implicit retries,
and idle connection reuse. The transport rejects compressed upstream
responses. Use documented text-capable models and supply accurate pricing.
[Connection and security policy](docs/security.md)

## Client API

- `POST /v1/chat/completions` accepts JSON with a configured `model` alias, a
  nonempty `messages` array of `system`, `user`, and `assistant` roles with
  plain string content, optional boolean `stream` defaulting to false, and
  optional positive integer `max_tokens`. System messages form an initial
  prefix. Apply the alias limits to message count, input size, and output
  tokens. Require a user message and reject assistant messages before the
  first user message. Require a final user message for aliases with an
  Anthropic route. Use the configured output cap when the client omits
  `max_tokens`. Validate role and ordering constraints before dispatch.
- Reject unsupported fields and features, including tools, multimodal content,
  extra choices, and unimplemented tuning and streaming options. Reject
  unknown aliases and duplicate JSON fields with sanitized errors.
- A non-streaming success returns one OpenAI-shaped `chat.completion` with text
  and a canonical finish reason. A streaming success returns
  `text/event-stream` with OpenAI-shaped `chat.completion.chunk` events, a final
  finish reason, and `data: [DONE]`. Use a gateway-issued completion ID and
  the requested alias on both success paths. Include the standard usage object
  only when all its counters are available from the successful provider.
- `GET /v1/models` returns an OpenAI-shaped list of aliases allowed for the
  authenticated key, in deterministic order. It does not consult providers.
- Both endpoints require a gateway Bearer key. Use an OpenAI-shaped `error`
  envelope with stable codes and a request ID in the response header. Use
  400 for invalid input, 401 for absent or invalid credentials, 403 for
  prohibited aliases or budget admission denial, 404 for unknown aliases,
  413 for oversized requests, and 429 for key limits. Use 502 for unusable
  provider responses, 503 for capacity, ledger failure, or provider availability, and 504
  for expired upstream deadlines. Use 500 for internal invariant failures.
  Use 408 when a request body takes its entire request budget to arrive.
  Emit bounded `Retry-After` only when a delay is known.

## Layers and provider adapters

Axum and Tower own ingress, request limits, and response transport under Tokio.
The application layer owns validation, authorization, and the attempt
lifecycle. A decision function consumes explicit policy and state snapshots
and returns typed decisions. SQLx owns ledger transactions. The transport
executor applies decisions and records outcomes.

An adapter maps validated internal chat types to a configured provider API,
normalizes complete replies or incremental text events, and classifies
failures and usage evidence. Use OpenAI Chat Completions, Anthropic Messages,
and Ollama Chat. The local adapters implement OpenAI SSE, Anthropic named
text-block SSE, and Ollama NDJSON with explicit terminal markers. Retain
typed usage evidence. Treat Anthropic delta usage as cumulative, keeping
cache categories distinct and deriving the client prompt total with checked
arithmetic. Use only terminal counts from Ollama. Centralize HTTP client construction, credential lookup,
destination enforcement, deadlines, and stream bounds. Adapters do not make
routing, admission, settlement, or downstream commitment decisions. Introduce
provider interfaces when the adapters justify a common boundary.

## Lifecycle and streaming commitment

1. Assign a request ID, authenticate, apply ingress bounds, and validate the
   entire request and alias. Acquire a request concurrency permit.
2. Build a finite attempt schedule from the alias policy, breaker state, and
   remaining deadline. Acquire target admission and reserve exposure in
   SQLite before a potentially billable attempt.
3. Mark the attempt as potentially dispatched durably before upstream I/O.
   Normalize the response and classify any failure. Settle with available
   usage evidence or retain unresolved exposure.
4. Before returning an HTTP success response, buffer and validate a bounded
   first meaningful stream event or a complete non-streaming response. Treat
   an explicitly valid empty completion as meaningful. Ignore provider
   heartbeats for commitment. A failed pre-commit attempt may advance the
   schedule when its failure class permits it.
5. Set the irreversible committed state before handing response headers to
   the downstream transport. Disable retry and fallback for that request
   thereafter, including the interval before the first downstream token.
   After a post-commit failure, terminate the stream without a normal finish
   sequence. Finalize local state and release permits on completion or abort.

Use bounded stream framing, a bounded first-event buffer, and downstream
backpressure. Enforce connect, first-event, idle, attempt, and total request
deadlines. Do not retry upstream work after cancellation. A disconnect may
prevent delivery of any final diagnostic.

## Routing and failure classification

Each alias defines ordered provider/model targets and finite per-target and
total attempt caps. Traverse the order in configuration, skipping unavailable
targets. Retry a target only while the configured count and deadline permit
it. M2 uses doubling backoff with configured initial and maximum delays and
no jitter. A single valid `Retry-After` value in unsigned decimal seconds may
raise the delay within the configured cap and original request deadline.
Unsafe or unsupported hints are ignored. Never hedge or overlap provider
attempts. Retain target identity, attempt ordinal, completion time, and typed
outcome in a bounded request-local history. This history feeds the pure policy
function. Durable accounting and recorded replay remain later milestones.

Retry a target only for transient transport failures and 429 and 5xx failure
classes, including equivalent Anthropic error events. Timeouts, unusable or
unsupported responses, provider authentication and capability errors, and
unclassified native errors can advance to another target before commitment.
Client cancellation and internal failures stop routing. A full target or
open breaker skips dispatch and uses no attempt. Exhaustion uses the last
dispatched failure or 503 if no target admitted an attempt. An expired
request deadline takes precedence. When a connection watchdog must tear down
a stalled transport, it may be unable to deliver the error response.


## Rate and concurrency limits

Bound pre-authentication ingress globally. Apply per-key token buckets using
monotonic time, global and per-key request permits, and separate per-target
attempt permits. Hold the request permit through stream teardown and the
attempt permit through upstream teardown. Reject saturated request admission
immediately. Skip saturated targets within the same deadline and attempt
bounds. Bound concurrent SQLite work and reconciliation batches. Keep key
limiter state bounded by the enabled key registry. Do not queue unbounded
work or create a task per delayed attempt.

M2 uses one token per valid authenticated request, including model discovery.
Check global and key capacity before charging the key bucket. Refill by
elapsed monotonic nanoseconds, using integer billionths of a token and
saturating at burst capacity. A backward clock sample adds no credit.
Invalid, forbidden, and capacity-rejected requests consume no quota.
Return 429 with whole seconds rounded up to the next token on rate exhaustion.
Return 429 for key concurrency and 503 for global concurrency.

## Circuit breaker

Each configured provider target has a breaker with closed, open, and half-open
states. Closed admission is normal. Keep a rolling window of the last
configured number of breaker-eligible outcomes, ordered by application of
their results. Open at the configured failure count. Require a positive
threshold no larger than the window. Include successful attempts and provider
transport, timeout, protocol, 429, and 5xx failures. Exclude cancellation,
local admission failures, and operator/configuration errors. A connection
teardown with an unfinished provider response is inconclusive. A stream
counts as successful only after a valid upstream terminal sequence.

After the cooldown, admit one half-open probe per target generation using an
atomic state transition under the breaker's synchronization boundary. Other
requests skip the target. A successful probe closes and clears the window.
A qualifying probe failure reopens. Cancelled or inconclusive probes release
the slot and restart cooldown. Apply outcomes only to their matching
generation so stale attempts cannot overwrite newer state. Breakers are
process-local and reset on restart. Model breaker transitions in replay.

## Durable budget accounting

SQLite is authoritative. One process owns each database by holding a
kernel-backed exclusive lock on its canonical sibling lock file. Linux and
macOS are supported. Use a trusted owner-only local directory and a stable
database and lock path. Offline CLI commands acquire the same lock and reject
concurrent access. Listing and summaries open the database read-only.
On every connection verify WAL, FULL synchronization, foreign keys, and the
configured busy timeout. Apply embedded versioned migrations and finish
bounded startup recovery before binding.

The admission transaction starts with `BEGIN IMMEDIATE`. It checks current
spend and exposure across both the instance and key scope, updates their
effective limits, and writes the attempt and reservation journal entry
atomically. The immutable attribution consists of request ID, attempt
ordinal and ID, key ID, target, provider, model, pricing snapshot and
original admission day. SQL sums only checked integer columns. The Rust
comparison uses widened checked monetary arithmetic. Overflow fails closed.

Each UTC day starts a new settled-spend allowance. The durable latest
admitted UTC day is a high-water mark for clock rollback. All open
reservations and unresolved exposure, including earlier days, consume both
scopes' available budget. An attempt uses the current configured limit at
admission, retaining the values in its row. Reconciliation and settlement
post to the original day, even after rollover.

Each target-model rate card uses integer microdollars per million tokens and
an explicit revision. Estimate from the exact serialized provider request
byte count, the configured token multiplier and overhead, the maximum
applicable input category rate, and the full output allowance. Round up
once after aggregating category products. Free mocks require an explicit
zero-cost exemption and follow the same admission and journal protocol.
Missing or invalid pricing prevents serving. A rate change does not
reprice old attempts.

Before network I/O, separately commit an immediate transaction marking
the reservation `dispatched`. Each actual retry or fallback needs its own
reservation and marker. A failed or abandoned marker transaction prohibits
dispatch. A successful marker without proof of non-dispatch retains exposure
even if the send never started. No writer transaction spans I/O, stream
delivery, or retry delays.

Native counters pass to accounting before downstream normalization.
OpenAI cache reads are included in its prompt total. Anthropic cumulative
deltas replace earlier totals and uncached, read, and write input are separate
categories. Ollama usage uses terminal native counts. Store provisional
stream counters as partial evidence. Complete terminal evidence settles
using the attempt snapshot, even above estimate. Missing, invalid, or
incomplete evidence retains the reserve. A transaction compares and sets
the state and appends the journal entry. Repeating identical finalization is
a no-op. Conflicting evidence leaves the durable row intact. Offline
reconciliation records a reviewed total charge and an allowlisted reason,
and repeats of the same adjustment are idempotent. Publicly successful
terminal delivery requires a durable settlement or a durable unresolved
outcome.

## Cancellation and crash recovery

On client disconnect or shutdown, drop or cancel upstream reads, stop
scheduling attempts, and release permits when their work has quiesced.
Bound cleanup and shutdown wait time. Persist any reliable usage already
available. If a provider could have received the request, retain the
liability with the attempt even when cleanup times out. Local cancellation
cannot prove the provider stopped billing.

At startup, before accepting requests, reconcile pending reservations in
bounded transactions. Release only rows that never crossed the durable
dispatch boundary. Treat attempts that crossed it without a final ledger
entry as uncertain, including crashes between marking and sending. Never
resend an upstream attempt as recovery. A failed ledger write must leave
the last durable conservative state intact.

## Observability and request inspection

M4 emits allowlisted tracing events to a bounded stderr queue. Prometheus
uses fixed label categories and configured target identities. Provider
completion, downstream connection delivery, and ledger finalization are
observed separately. Optional OTLP HTTP/protobuf uses bounded batching and
the validated loopback collector. Tracing, scraping, and export are
observational and cannot authorize dispatch or settle exposure.

The local operational interface is opt-in and binds a separate loopback
listener. It authenticates with a distinct high-entropy credential. GET
routes expose only metrics, a versioned snapshot, bounded inspection, and
complete replay records. Financial reads use open-read-only SQLite
connections owned by the serving process. Snapshot components are sampled
independently. Missing values are explicit. Prompts, response text, raw
errors, provider endpoints, and all credential material are excluded.

Migration 0002 creates a separate operational table in the ledger
database. The owned recorder performs short, best-effort writes from a
bounded queue after request teardown. Limits apply to events, bytes, record
count, maximum age, cleanup batches, and queries. Expiry affects only
operational history. Accounting-only inspection distinguishes surviving
ledger rows from missing operational records.

## Replay and fault simulation

Schema 1 captures algorithm 1's effective policy, ordered candidates,
availability and breaker generation observations, and classified outcomes
in event order. Logical time uses nanoseconds since request acceptance.
Policy dispatch, capacity acquisition, breaker admission, reservation,
dispatch marking, and starting the outbound HTTP call are separate
events. Completion and downstream delivery are recorded independently.
Oversized, truncated, incompatible, or otherwise unverifiable traces
cannot be exported as replayable.

Replay reconstructs the observed inputs and runs the production pure
routing function. It reports the first divergent event. It reproduces
request-local policy decisions for those inputs. Cross-request breaker
scheduling, model output, network timing, and provider receipt remain
outside the replay guarantee.

Seeded local mock plans support status failures, framing faults, delayed
streams, interruptions, and recovery scenarios. Controls belong to the
development fixture, with no production ingress controls. The versioned
seed algorithm reproduces planned faults and fragmentation widths.
Concurrent observations still depend on runtime scheduling.

## Configuration

Accept a UTF-8 TOML regular file up to 64 KiB, with required integer
`version = 1` and optional `listener`. The listener is a literal IPv4 or
bracketed IPv6 loopback socket address with a nonzero port. It defaults to
`127.0.0.1:8080`. Reject unknown keys, missing versions, unsupported versions,
malformed TOML, invalid types, disallowed addresses, and oversized files.
`check-config` performs static validation of the operator-supplied file.
The M0 minimal document remains valid for this command.

Serving accepts named provider targets with ordered per-alias routes and
input and output limits. A bounded key registry holds SHA-256 digests,
allowed aliases, and per-key rate and concurrency limits. The schema includes
target capacity and breaker windows, finite backoff and attempt counts, and
request and attempt deadlines. Resolve runtime credentials before binding.
Version 1 M1 configurations using `gateway.mock` and string model mappings
still normalize to a single OpenAI target with one dispatch per request.
Reject configurations that mix the two formats. See [README.md](README.md)
for bounds, defaults, and a reproducible local fixture.

M3 serving additionally requires the ledger path, instance and default key
limits, pricing coverage for all routed targets and models, and at least one
active persistent key. Optional per-key budget overrides use stable IDs.
M1/M2 static digests require explicit offline import. Static checking does
not open or modify a database. A restart applies configuration changes.
M4 adds opt-in telemetry, a separately validated operational listener, and
bounded operational retention. M5 adds explicit official HTTPS egress and
a private-interface deployment policy. Financial records remain outside
automatic retention. [Operational contract](docs/operations.md)

## CLI and TUI

The executable implements `--help`, `--version`,
`check-config --config <path> [--output text|json]`, and
`serve --config <path>` for foreground operation with bounded shutdown.
Exit 0 means success,
exit 1 means runtime or configuration failure, and exit 2 means invalid
invocation. Success goes to stdout and failures to stderr. In JSON mode,
success is one object with `status: "ok"` and the effective `listener`.
Configuration failures report `status: "error"`, a stable `code`, and a
sanitized `message`. Help, version, and invocation errors use plain text.

Offline `keys --config PATH` supports `create`, `import`, `list`, and
`revoke`. Create emits the key once. Offline `ledger --config PATH` provides
`summary`, `unresolved`, and `reconcile`. Read commands never emit digests
or keys. `inspect REQUEST_ID --config PATH` retrieves sanitized metadata
from the live operational listener. `--trace` writes a complete portable
record to stdout. `replay TRACE_FILE` verifies it offline and returns 3 for
divergence. `top --config PATH` is the read-only Ratatui monitor, with one
outstanding fetch, a bounded refresh interval, and explicit stale state.
[Operational contract](docs/operations.md)

## Security invariants and coverage

Generate keys using cryptographically secure randomness, look them up by
cryptographic digest with constant-time verification, and persist only their
appropriate hashes and metadata. Provider secrets stay in runtime secret
storage and redact both `Debug` and `Display`. Compare allowed origins before
DNS resolution and validate actual resolved destinations before connecting.
Reject userinfo, unsafe schemes, forbidden address ranges, and redirects.
Bind the connection to an approved address while preserving TLS hostname
verification. Explicitly configured local Ollama and test targets may reach
only their operator-approved local destinations. Do not inherit implicit
environment proxy settings or accept client-supplied outbound headers.

| ID | Required invariant | Implementation | Test coverage and milestone |
| --- | --- | --- | --- |
| WB-INV-001 | No transparent fallback after committing downstream HTTP headers, including before the first token. | M2 implemented | Socket tests count routed pre-commit fallback and zero dispatches after committed failure, including disconnect after headers only. |
| WB-INV-002 | Attribute every potentially billable attempt to its request and provider. | M3 implemented | Persisted rows link retry and fallback ordinals, stable request and key IDs, provider targets, models, and price snapshots. |
| WB-INV-003 | Concurrent admission never reserves beyond the available configured budget. | M3 implemented | Independent SQLite writers and concurrent socket requests compete for atomic instance and key allowances. |
| WB-INV-004 | Ledger settlement is idempotent. | M3 implemented | Tests repeat terminal settlement and reconciliation, preserve conflicting evidence and verify exact charge. |
| WB-INV-005 | Uncertain provider liabilities survive restart. | M3 implemented | Local subprocess kills cover reservation, marker, network dispatch, committed streaming and completed settlement. Recovery preserves attribution and never resends. |
| WB-INV-006 | Operational logs, metrics, and persisted routing traces omit credentials and prompt content. | M4 implemented for supported surfaces | Real sockets check structured JSON and text logs, metrics, snapshots, inspections, exports, SQLite, and local OTLP payloads. Terminal rendering uses the same typed snapshot and sanitized fields. |
| WB-INV-007 | Circuit breaker recovery probes remain bounded under concurrency. | M2 implemented | Threaded and socket tests admit exactly one probe and show that stale outcomes cannot overwrite recovered state. |
| WB-INV-008 | Cancellation has a defined upstream cancellation, cleanup, and usage reconciliation path. | M3 implemented for local ledger | Socket teardown drops local upstream work. A committed marker retains exposure across cancellation and restart until settlement or offline reconciliation. Provider-side cancellation and exact billing remain unverified. |
| WB-INV-009 | Identical recorded decision inputs, policy, logical clock inputs, and seed yield identical replay decisions. | M4 implemented for request-local policy | Tests verify repeated output, divergence, invalid records, retry, fallback, unavailable targets, an admission race and deadline. Global concurrent scheduling is excluded. |
| WB-INV-010 | A client cannot choose arbitrary upstream URLs. | M5 local and public destination policy verified | TLS socket tests prove approved dialing and preserved SNI, reject a mixed rebinding result, wrong hostname, untrusted certificates, redirects and ambient proxy use. Live provider traffic is outside validation. |
| WB-INV-011 | Operational monitoring cannot mutate gateway state. | M4 implemented | Socket tests isolate listeners and reject unauthorized access, mutation methods and arbitrary query input. Reading goes through a bounded SQLite read-only connection pool. |
| WB-INV-012 | Queues, buffers, retries, request bodies, and relevant concurrency have explicit bounds. | M5 bounded under synthetic system tests | Local fault and stress harnesses check observed sends, budgets, pressure and cleanup. Socket tests exercise downstream backpressure. Production capacity is workload-dependent. |

See [candidate invariant evidence](docs/invariants.md) for the implementation locations, executed tests, and limitations.

## Milestone acceptance

| Milestone | Acceptance |
| --- | --- |
| M0 — Foundation and engineering contract | Establish the Rust package, pinned toolchain, contract, dependency policy, CI, and license. Validate the example with the release binary. Cover defaults, invalid input, diagnostic redaction, both output modes, and exits 0, 1, and 2. Run locked format, Clippy, tests, and release build. Record security tooling results and repository status. |
| M1 — Gateway data plane | Use Axum ingress with gateway key authentication and a configured OpenAI target. Demonstrate model discovery, supported text requests, rejected features, SSE normalization, pre-commit error handling, post-commit termination, and cancellation using local mock upstreams. Show ingress, transport, and stream bounds, and exercise destination validation. |
| M2 — Provider routing and resilience | Exercise Anthropic and Ollama with local mock servers. Verify aliases, ordered routing, failure classes, bounded retry and fallback, rate and concurrency overload, and breaker transitions including concurrent half-open admission. |
| M3 — Durable budget and usage ledger | Verify SQLx migrations and SQLite WAL durability settings. Exercise concurrent budget admission, attribution across retries, idempotent settlement, uncertain usage, and restart recovery from pre- and post-dispatch states. |
| M4 — Observability and reliability simulation | Verify Prometheus metrics, sanitized structured tracing and inspection, optional OpenTelemetry export, deterministic replay and seeded local faults, plus read-only Ratatui monitoring against real test state. |
| M5 — Hardening and public release | Review the complete system against all invariants. Execute resource-bound stress tests and document reproducible benchmark procedures and actual results. Verify installation, Docker packaging, and standalone release artifacts. Publish publicly only after approval. |

## Explicit limitations

Provider compatibility covers the documented subset and normalized text.
Mid-stream provider failures may leave partial responses. Client disconnect
does not guarantee upstream cancellation or the availability of usage data.
Gateway budgets govern admission and account for observed or estimated
exposure. Incomplete provider usage, pricing differences, and costs incurred
beyond the estimate mean they cannot guarantee exact external invoices.
Recovery, retention, and availability depend on the operator's local SQLite
storage and backups. Replay reproduces policy decisions from the recorded event
order. Model outputs, network timings, and scheduling depend on the live system.
