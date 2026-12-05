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

Default the data listener to loopback. An operator exposing V1 off-host
explicitly opts in and places it behind a TLS reverse proxy or equivalent
trusted transport. Gateway authentication remains enabled behind the proxy.
Do not infer identity from forwarded headers. Keep metrics and administrative
access local and separately authorized. Run with a dedicated OS identity and
restrict access to configuration, environment secrets, database, and backups.

### M1 and M2 development egress gate

Until M3 implements durable admission, the executable may dispatch only to
explicitly configured local mocks. M1 accepts a fixed HTTP path on a literal
loopback IP and explicit port. It rejects DNS names, non-loopback addresses,
HTTPS, userinfo, URL suffixes, and the gateway's own listener. An upstream
credential must be a mock-format token resolved at startup. Use freshly
generated local values. Gateway keys use a separate format and are never
forwarded to the mock. The local host and the service bound to the configured
mock address remain within the operator's trust boundary.

Public HTTPS will require an approved origin, validation of every candidate
address, and a connector that dials only an approved address selected from the
validated resolution. Preserve the configured host in the HTTP authority and
TLS SNI and keep normal certificate validation. Repeat validation on new
resolution and prevent reuse across incompatible destination policies. Keep
redirects disabled and bypass ambient proxies. M1 exercises the literal-IP
path. Public HTTPS connector enforcement remains pending.

## Client API

- `POST /v1/chat/completions` accepts JSON with a configured `model` alias, a
  nonempty `messages` array of `system`, `user`, and `assistant` roles with
  plain string content, optional boolean `stream` defaulting to false, and
  optional positive integer `max_tokens`. System messages form an initial
  prefix. Apply the alias limits to message count, input size, and output
  tokens. Require a user message and reject assistant messages before the
  first user message. Use the configured output cap when the client omits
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
  provider responses, 503 for capacity or provider availability, and 504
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
and Ollama Chat. Centralize HTTP client construction, credential lookup,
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
it. Delays honor a valid bounded upstream retry hint and otherwise use
bounded policy backoff. If jitter is enabled, the decision function takes
explicit random inputs. Never hedge or overlap provider attempts.

Transport failures, upstream deadlines, upstream 429 and 5xx responses, and
malformed upstream protocol permit another eligible attempt before commitment.
Retry a target only for transient transport failures, 429, or 5xx when policy
permits it. Skip to the next eligible target after a protocol error or a
provider authentication or capability failure. Client errors, cancellation,
and internal accounting failures stop routing. A full target or open breaker
skips dispatch. Exhaustion returns a sanitized error and preserves all
already incurred or uncertain attempt liabilities.

## Rate and concurrency limits

Bound pre-authentication ingress globally. Apply per-key token buckets using
monotonic time, global and per-key request permits, and separate per-target
attempt permits. Hold the request permit through stream teardown and the
attempt permit through upstream teardown. Reject saturated request admission
immediately. Skip saturated targets within the same deadline and attempt
bounds. Bound concurrent SQLite work and reconciliation batches. Keep key
limiter state bounded by the enabled key registry. Do not queue unbounded
work or create a task per delayed attempt.

## Circuit breaker

Each configured provider target has a breaker with closed, open, and half-open
states. Closed admission is normal. Keep a rolling window of the last
configured number of breaker-eligible outcomes, ordered by application of
their results. Open at the configured failure count. Require a positive
threshold no larger than the window. Include successful attempts and provider
transport, timeout, protocol, 429, and 5xx failures. Exclude cancellation,
local admission failures, and operator/configuration errors.

After the cooldown, admit one half-open probe per target generation using an
atomic state transition under the breaker's synchronization boundary. Other
requests skip the target. A successful probe closes and clears the window.
A qualifying probe failure reopens. Cancelled or inconclusive probes release
the slot and restart cooldown. Apply outcomes only to their matching
generation so stale attempts cannot overwrite newer state. Breakers are
process-local and reset on restart. Model breaker transitions in replay.

## Durable budget accounting

SQLite is authoritative. Use WAL with `synchronous=FULL`, foreign keys, bounded
busy time, and migrations. Start an immediate writer transaction before reading
balances for admission or settlement changes. Apply all configured scopes,
such as key and instance, in the same transaction. Attribute each row to a
request ID, immutable attempt
ID, provider target, pricing revision, and admission window. Assign usage
and outstanding liability to the original admission window even after rollover.

Compute integer microdollars using checked arithmetic and fixed rounding
specified by the pricing revision. Reserve a configured estimate for every
potentially billable attempt. Compare reservations and outstanding liabilities
plus settled spend against the available admission budget atomically. Reject
insufficient funds and numeric overflow before dispatch. The input estimate,
bounded output allowance, and rate snapshot stay with the attempt. Reject
billable routes lacking a usable estimate and pricing configuration.

Track reserved, potentially dispatched, and settled or uncertain states. Make
settlement idempotent by unique attempt ID and compare-and-set transitions in
the same transaction that updates the journal. Duplicate identical evidence
is a no-op. Conflicting evidence requires reconciliation. Store reported,
estimated, and unknown evidence distinctly. Charge authoritative reported
usage even above the estimate and block further admission when the scope
is exhausted. Missing or incomplete evidence retains the unresolved
reservation until reliable provider evidence or an audited operator
reconciliation resolves it. Record any adjustment with an explicit reason.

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

Use tracing events with stable event names and fields for timestamps, request
and attempt IDs, bounded provider and alias identifiers, duration, outcome,
and failure class. Prometheus exports counters, gauges, and histograms
for admission, attempts, breakers, latency, and usage status. Bound labels
to fixed enumerations and configured identities. Keep request and key IDs
out of metric labels. Optional OpenTelemetry export uses the same allowlisted
fields and a bounded exporter queue that drops telemetry under pressure.

Request inspection exposes sanitized decision and accounting metadata with
bounded retention and query sizes. Never emit credentials, prompts, response
text, request bodies, authorization headers, arbitrary URLs, raw upstream
errors, or parser diagnostics containing user input. Reject or map provider
strings before they reach logs or labels.

## Replay and fault simulation

Persist a schema-versioned decision record with normalized decision inputs,
ordered candidates, policy revision and effective values, breaker and
admission observations, classified outcomes, logical times, and the seed and
randomness algorithm version when applicable. Represent provider outcomes
as typed events. Decisions are pure functions of these inputs and do not
read wall time, fetch data, or access the live ledger. Freeze event order
and tie-break rules in the record. Replay compares decisions for identical
inputs and refuses incompatible schemas or missing inputs.

Use controlled development and test scenarios against local mocks to inject
delays, connect failures, status failures, interrupted streams, and bounded
resource pressure. Exclude fault controls from production ingress and
require explicit opt-in in the development or test harness.

## Configuration

Accept a UTF-8 TOML regular file up to 64 KiB, with required integer
`version = 1` and optional `listener`. The listener is a literal IPv4 or
bracketed IPv6 loopback socket address with a nonzero port. It defaults to
`127.0.0.1:8080`. Reject unknown keys, missing versions, unsupported versions,
malformed TOML, invalid types, disallowed addresses, and oversized files.
`check-config` performs static validation of the operator-supplied file.
The M0 minimal document remains valid for this command.

M1 serving requires the `gateway` table. It contains a local mock endpoint
and credential environment reference, a bounded mapping of aliases to
upstream identifiers, and a bounded registry of key IDs, SHA-256 digests,
and allowed aliases. Runtime secret resolution happens separately before
binding. Optional limits and timeouts have finite defaults. Validate their
range and relationships before binding. See [README.md](README.md) for the
schema, provisioning procedure, and defaults.

Later milestones extend the versioned schema with named provider endpoints,
ordered target lists, rate limits, breaker thresholds, integer price and budget policy,
SQLite path, retention policy, and telemetry settings. Validate references,
require explicit bounds and intentional exposure choices, and reject
contradictory policies before binding. Startup validates the effective
configuration. A restart applies configuration changes in V1.

## CLI and TUI

M1 implements `--help`, `--version`,
`check-config --config <path> [--output text|json]`, and
`serve --config <path>` for foreground operation with bounded shutdown.
Exit 0 means success,
exit 1 means runtime or configuration failure, and exit 2 means invalid
invocation. Success goes to stdout and failures to stderr. In JSON mode,
success is one object with `status: "ok"` and the effective `listener`.
Configuration failures report `status: "error"`, a stable `code`, and a
sanitized `message`. Help, version, and invocation errors use plain text.

Planned V1 commands are `keys` for local credential management, `inspect` for bounded
sanitized request queries, `replay` for offline decision verification, and
`top` for an interactive Ratatui monitor. Issue a new key once to the local
operator, and permit revocation and sanitized listing. Read-only monitoring
uses a dedicated read-only interface with bounded refresh and query sizes.
Show known state and actual measurements. Mark unavailable values explicitly.
Never call a mutation from the monitor.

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
| WB-INV-001 | No transparent fallback after committing downstream HTTP headers, including before the first token. | M1 commitment implemented | Local socket tests cover pre-commit errors, post-header failures, and disconnect after reading headers only. Routed fallback coverage is pending M2. |
| WB-INV-002 | Attribute every potentially billable attempt to its request and provider. | Pending | Pending. M3 tests per-attempt identity across retry and fallback. |
| WB-INV-003 | Concurrent admission never reserves beyond the available configured budget. | Pending | Pending. M3 races independent connections against a shared budget. |
| WB-INV-004 | Ledger settlement is idempotent. | Pending | Pending. M3 repeats settlement with identical and conflicting evidence. |
| WB-INV-005 | Uncertain provider liabilities survive restart. | Pending | Pending. M3 reopens a ledger after simulated crashes around dispatch and settlement. |
| WB-INV-006 | Operational logs, metrics, and persisted routing traces omit credentials and prompt content. | Partial | M1 tests CLI, captured process output, API errors, and credential isolation. Metrics and routing traces are pending M4. |
| WB-INV-007 | Circuit breaker recovery probes remain bounded under concurrency. | Pending | Pending. M2 races callers at cooldown expiry and tests stale probe outcomes. |
| WB-INV-008 | Cancellation has a defined upstream cancellation, cleanup, and usage reconciliation path. | Partial | M1 tests socket teardown and permit recovery on pre- and post-commit disconnect, timeout, and bounded shutdown. Durable reconciliation is pending M3. |
| WB-INV-009 | Identical recorded decision inputs, policy, logical clock inputs, and seed yield identical replay decisions. | Pending | Pending. M4 replays fixed and seeded traces and rejects incompatible schemas. |
| WB-INV-010 | A client cannot choose arbitrary upstream URLs. | M1 loopback policy implemented | M1 tests endpoint overrides, rejected external destinations, redirects, and proxy bypass. Public HTTPS enforcement and the full adapter matrix are pending. |
| WB-INV-011 | Operational monitoring cannot mutate gateway state. | Pending | Pending. M4 verifies read-only monitor operations and database access. |
| WB-INV-012 | Queues, buffers, retries, request bodies, and relevant concurrency have explicit bounds. | Partial | M1 tests ingress capacity, request and response bounds, SSE frame caps, deadlines, backpressure, and single attempts. Later subsystem bounds and full-system stress tests are pending. |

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
