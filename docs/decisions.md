# Architectural decisions

## Single executable package

M0 uses one Rust package with private CLI and configuration modules. Unit
tests exercise parsing and validation directly. Integration tests use the
compiled executable. A library target or a workspace would add a public
boundary before any consumer needs one. Keep Cargo publication disabled
while the repository is private.

## Verified toolchain and locked applications

Pin Rust 1.100.1 with edition 2024 and declare the same supported minimum in
`Cargo.toml`. This is the compiler exercised for M0. Declaring only the
language edition's historical minimum would require verifying the complete
dependency graph on that older toolchain. Commit `Cargo.lock` and use locked
CI builds.

| Dependency | Purpose |
| --- | --- |
| `clap` | Derive the CLI grammar, help, and version output. Leave color and suggestions disabled. |
| `serde` | Strictly deserialize the TOML schema with a derive and reject unknown keys. |
| `toml` | Parse TOML with Serde. Enable parsing only. |
| `thiserror` | Define typed configuration failures and safe display messages. |
| `serde_json` | Encode machine-readable output and parse it in executable tests. |
| `tempfile` | Create isolated fixture directories that clean up on drop. Test-only. |

Defer the remaining approved stack until a milestone needs it.

## Strict configuration and diagnostic boundary

Require an explicit schema version and validate the listener as a loopback
socket address with a nonzero port. M0 has no safe exposure policy to validate
for off-host listeners. Restrict the current schema to loopback and document
how V1 will support deliberate off-host deployment. Accepting hostnames would
make validation depend on DNS or defer a security-relevant check. Port
availability remains a runtime property.

Check the file type before opening it and cap the actual read at 64 KiB plus
one byte to detect a file that grows. The path is operator-supplied. The
check assumes the operator controls the path and directory and provides no
filesystem sandbox against concurrent replacement of that path.

Convert parser and OS failures to typed errors at the input boundary. Parser
diagnostics can contain complete source lines or arbitrary key names.
Preserve a safe line number when available and print known field names only.
The trade-off is that some syntax and schema failures share a diagnostic.

## Dependency policy

CI checks formatting, linting, tests, and a release build from the committed
lockfile. Run RustSec audit and Cargo Deny for dependency advisories and graph
policy. Limit sources to crates.io, require an explicit permissive license
allowlist, and flag duplicate dependency versions for review. Pin checkout
and security tool versions. Refresh advisory data when CI runs.

## M1 HTTP connection ownership

Use an Axum router through Tower on individually owned Hyper HTTP/1
connections. This gives the accept loop a finite connection cap, explicit
header limits, a separate authenticated request permit, and a shutdown
deadline. Each task owns its socket and permit through response teardown.
A watchdog also supervises the transport because downstream backpressure
can prevent a response-body timer from being polled. Connections serve one
request each. This trades connection reuse for a simpler M1 lifetime and
idle-ingress bound.

Deserialize chat bodies into strict types in one pass. A generic JSON value
would discard duplicate keys before validation. Keep adapter status and
parser errors at the boundary and emit only the gateway's error codes.
Use a process-random prefix and a monotonic counter for unique observable
request IDs without embedding client input or credential identifiers.

## M1 loopback transport and credentials

The development endpoint is explicitly marked as a mock by its configuration
table. Build its URL from a validated literal loopback socket and fixed path.
Use a synthetic credential prefix and reject any other value before binding.
Disable redirects, ambient proxies, connection reuse, and retry. These
restrictions keep development outside external billing paths. The operator
controls the local process bound at the configured address.

Use offline 256-bit random gateway keys with SHA-256 digests and fixed-length
constant-time comparisons across the bounded registry. Key IDs and alias
permissions live in the static config. A password KDF would add online and
operator cost for secrets already generated with 256 bits of entropy. Key
management and a production credential lifecycle remain later work.

## M1 streaming commitment

The adapter retains one bounded validated first event before handing headers
to Hyper. Comments, heartbeats, and role-only chunks carry no client text.
An empty completion becomes meaningful when both its finish reason and
terminal marker are valid. Hold the normalized finish and usage until that
marker. After commitment the pull-driven body aborts on error. A body error
cannot be turned into a new response or additional upstream attempt.
Cancellation drops the local response and socket. M1 has no durable
usage reconciliation.

## M1 dependencies

| Dependency | Purpose |
| --- | --- |
| `tokio` | Sockets, runtime, deadlines, request permits, and task and signal ownership. Test-only features drive subprocesses and paused time. |
| `axum`, `tower` | Routes, HTTP JSON interfaces, and request service dispatch. Tower's test-only filter injects a stalled connector for a deterministic timeout test. |
| `hyper`, `hyper-util` | HTTP/1 connection lifecycle, bounded header parsing, and Tokio socket and timer adapters. |
| `reqwest` | Local HTTP POST and bounded response reads. Enable JSON serialization and leave TLS and automatic proxy features disabled. |
| `http-body-util` | Classify a saturated ingress body as HTTP 413. |
| `async-stream` | Convert the bounded SSE state machine into a pull-driven response body. |
| `getrandom`, `sha2`, `subtle` | Generate request ID entropy, hash gateway credentials, and compare digests in constant time. |

The dependency policy permits BSD-3-Clause for Axum's router dependency
and the constant-time comparison library. The two transitive `syn`
versions arise from incompatible derive dependencies and remain visible
as a Cargo Deny warning.

## M2 provider boundary

Use enum dispatch for OpenAI, Anthropic, and Ollama over one bounded
Reqwest client. Resolve credentials while building the configured targets.
Adapters accept a validated chat request and produce normalized text,
a finish reason, and typed usage evidence. The downstream encoder owns
the client completion identity and protocol. Anthropic named SSE events
and Ollama NDJSON use the same byte and deadline bounds as OpenAI.

Use the provider contracts for [Anthropic streaming](https://platform.claude.com/docs/en/build-with-claude/streaming),
[Ollama chat](https://docs.ollama.com/api/chat), and
[Ollama streaming](https://docs.ollama.com/api/streaming). The development
transport accepts one exact native path per protocol on literal loopback.
M2 does not dial public providers.

## M2 routing state and ownership

Normalize legacy configuration to a one-target route with one attempt.
Named targets and ordered route arrays enable fallback without a schema
version change. Duplicate routes for a target are rejected so changing
models cannot bypass target caps or its breaker.

Give each dispatch an ordinal within its logical request and retain its
configured target and typed outcome while the route runs. Policy evaluation
takes explicit time and availability. The asynchronous executor owns the
target permit and breaker admission. Before commitment it may advance only
after the current local upstream response has been dropped. After commitment
the selected body owns the attempt. Classified upstream failures drive the
breaker. An unfinished drop is inconclusive, including a watchdog tearing
down a backpressured client. The in-memory history is bounded by the total
attempt cap and provides a boundary for durable admission in M3.

Keep a semaphore per configured key and target. Use a short synchronous
mutex for each token bucket and breaker state. Committing a successful
terminal sequence or taking the attempt guard's drop path applies a single
outcome for its breaker generation. No task or permit is retained while
waiting to retry. M2 uses the existing dependencies and lockfile.

## M3 durable dispatch and recovery

A SQLite immediate writer transaction checks the instance and key scopes
and records a reservation. A second transaction commits the dispatch
marker. The network send begins only after the marker commit returns.
Sending before recording intent could lose attribution. Combining intent and
reservation would classify every acquired reservation as potentially sent,
including cancellations where dispatch never began. The two commits add
write latency and retain exposure after an ambiguous marker commit.

Use one OS advisory lock per canonical database path and take it before
applying migrations or recovering reservations. SQLite's writer lock
coordinates transactions. The process lock additionally prevents startup
from recovering a live process's attempts. It needs a trusted, stable path
on a local filesystem. A dedicated startup connection initializes WAL,
applies migrations, and recovers before the runtime pool opens on demand.
This keeps initialization under the startup deadline while the pool uses its
shorter acquisition timeout. Read-only operator commands use the same lock and
open SQLite read-only. There is no distributed ownership or live administration.

## M3 accounting and native evidence

Use fixed UTC days and keep preexisting unresolved exposure across
rollover. The durable admission-day high-water mark handles clock rollback.
Count the attempt once when checking both scopes in the same transaction.
Persist prices with the attempt so a configuration change cannot reprice it.
Price the actual serialized request length and output allowance without
introducing a tokenizer. The estimate is reproducible but may diverge from
provider counts.

Provider parsers retain typed evidence before API encoding. Incomplete
stream counters survive a later protocol failure. Only validated terminal
evidence can settle automatically. A failed ledger write aborts committed
delivery and leaves the previous durable state. Keeping the dispatch record
as a conservative fallback avoids an asynchronous cleanup queue and means
reconciliation may require operator action.

## M3 SQLx and local keys

SQLx 0.9.1 supplies SQLite access, transaction ownership, migrations and
checked queries at the admission and dispatch boundaries. The SQLite
driver uses the bundled engine and verified connection PRAGMAs. CI
regenerates query metadata from a disposable database and builds offline.
Only a reviewed version-specific Zlib exception for SQLx's indirect
`foldhash` dependency is added to the license policy.

Persist SHA-256 digests of high-entropy generated credentials with stable
IDs and allowed aliases. Requiring an explicit digest import makes M2
migration auditable. Revocation preserves historical attribution and
persists through later imports. Generated plaintext goes only to issuance
stdout, which the operator must protect.

## M4 operational boundary

Give the running gateway a second authenticated loopback listener with GET
routes and SQLite connections opened read-only. That preserves M3's offline
ownership rule and gives live snapshots separate connection and query
limits. The financial ledger remains the only source for durable budget
totals. Snapshot refresh does not lock subsystems together.

Log submission, OTLP submission, and record persistence use separate bounded
queues. Record writes use one connection and zero busy wait. This limits
writer contention while keeping the ledger and operational migration in the
operator's existing SQLite database. A saturated recorder drops work and
exposes an observed drop count. Startup and request accounting keep their
existing fail-closed behavior.

Replay serializes the same pure routing function's observed inputs using
request-relative durations. Keeping a second policy interpreter or
replaying providers would introduce drift and rely on live state. The
record carries ordered evidence of whether an actual send started and
whether the downstream response was handed off. Historical request records
do not capture concurrent global breaker execution.

The monitor attaches to the live interface through one bounded ID or snapshot
request at a time. The terminal mode guard handles normal exit, recoverable
errors, and unwinding. An unresponsive gateway leaves the last snapshot
visible with its age and disconnection status.

## M5 public destination boundary

Validate the raw URI against the official provider authority before using
the Reqwest resolver. The resolver validates every returned address and
supplies the connector's actual dial list. A separate DNS preflight would
leave a second unvalidated lookup. Fresh connections avoid reusing
resolution across attempts. The OS resolver can finish after a cancelled
waiter, so a finite worker permit remains attached to the lookup itself.
Rustls preserves the hostname and normal host trust. Test-only roots and
socket translations exercise local TLS without opening production exceptions.

Local Ollama keeps literal loopback and a separate credential-free mode.
Public mode requires a positive input and output price per model. Private
interface ingress needs a distinct explicit proxy opt-in, with the
operational listener still loopback-only.

## M5 candidate artifacts

Build Linux with pinned Debian base manifests and distribute the verified
dynamic binary with its dependency notices. Build macOS on native ARM64.
Absolute local build paths are remapped for archived binaries. License
exceptions are scoped to the precisely locked AWS-LC, WebPKI, and trust-root
packages. Notices include published license files, exact-generation
upstream workspace texts omitted from some Cargo archives, and native
library notices. Candidate generation keeps the package private.
