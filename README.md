# Waybrace

<img src="assets/waybrace.svg" alt="Waybrace mark" width="48" height="48">

Routing. Resilience. Control.

Waybrace is a self-hosted LLM gateway with explicit routing, streaming-safe
failover, durable budget accounting, and deterministic reliability testing.

## v0.1.0 release candidate

Waybrace supports OpenAI-compatible text chat, ordered retries and fallback,
a durable SQLite budget ledger, and a read-only operational interface.
Local mocks are the default in examples. Official public OpenAI and
Anthropic HTTPS destinations and local Ollama each use explicit modes.
Commercial protocol behavior has been tested with mocks and local TLS
fixtures. Live paid requests remain outside verification.
[V1 specification](SPEC.md)

Native candidate packaging covers Apple Silicon macOS and Linux x86-64
with glibc 2.36 or later. The Debian container runs as an unprivileged user.
[Installation](docs/install.md) [Private release process](docs/release.md)

## Install from source

From a local checkout with Rustup installed, install the executable.

```sh
cargo install --locked --path .
```

The repository pins Rust 1.100.1 with Rustfmt and Clippy. The verified
compiler and Cargo both report version 1.100.1.

## Validate configuration

```sh
waybrace --help
waybrace --version
waybrace check-config --config waybrace.example.toml
waybrace check-config --config waybrace.example.toml --output json
waybrace serve --config gateway.toml
```

The validator accepts a UTF-8 TOML regular file up to 64 KiB. The minimum
configuration is `version = 1`. The optional `listener` defaults to
`127.0.0.1:8080`. A private-interface bind requires an explicit trusted TLS
proxy opt-in. Use a literal address and nonzero port. Unknown fields, unsupported versions, malformed files, and
unsafe listener values fail validation. Validation reads the local file without
opening a listener or probing port availability.

Text mode writes one success line to stdout or a sanitized error to stderr.
JSON mode writes one object to the same stream as its text equivalent.
The example configuration produces the following stdout.

```json
{"listener":"127.0.0.1:8080","status":"ok"}
```

A missing file produces the following JSON diagnostic on stderr.

```json
{"code":"config_not_found","message":"Configuration file not found.","status":"error"}
```

Consumers should match fields by name. Configuration error codes are
`config_not_found`, `config_read_failed`, `config_not_regular_file`,
`config_too_large`, `config_not_utf8`, `config_invalid_document`,
`config_missing_version`, `config_unsupported_version`, and
`config_invalid_listener`. Gateway errors include `config_invalid_mock_endpoint`,
`config_invalid_credential_reference`, `config_invalid_models`,
`config_invalid_keys`, `config_invalid_limits`, and
`config_invalid_timeouts`, `config_invalid_targets`, `config_invalid_routing`,
`config_invalid_ledger`, and `config_invalid_telemetry`. Static validation performs no ledger writes.
Help, version, and argument errors use plain text.
Output is uncolored in both modes.

| Exit | Meaning |
| --- | --- |
| 0 | Success |
| 1 | Runtime or configuration failure |
| 2 | Invalid command-line invocation |

## Local multi-provider quickstart

Run the full local demonstration with the release binary. Add `--top` from
an interactive terminal to attach the monitor during the demonstration.

```sh
cargo build --locked --release
python3 scripts/release_lab.py demo --top
```

To start the same gateway and mocks for manual requests, use the following
steps.

From the repository root, create a private workspace and provision separate
mock credentials. The key command emits a fresh gateway credential once.
Redirect it into a private curl header file and keep it out of shell history.

```sh
umask 077
workdir=$(mktemp -d)
cp waybrace.example.toml "$workdir/gateway.toml"
export WAYBRACE_MOCK_TOKEN="$(python3 -c 'import secrets; print("wb_mock_" + secrets.token_hex(32))')"
export WAYBRACE_ANTHROPIC_MOCK_TOKEN="$(python3 -c 'import secrets; print("wb_anthropic_" + secrets.token_hex(32))')"
export WAYBRACE_OPERATIONS_TOKEN="$(python3 -c 'import secrets; print("wb_ops_" + secrets.token_hex(32))')"
printf 'Authorization: Bearer %s\n' "$WAYBRACE_OPERATIONS_TOKEN" > "$workdir/ops.header"
waybrace check-config --config "$workdir/gateway.toml"
waybrace keys --config "$workdir/gateway.toml" create --id local \
  --alias demo --alias anthropic-demo --alias ollama-demo --alias fallback-demo \
  > "$workdir/key"
{ printf 'Authorization: Bearer '; cat "$workdir/key"; } > "$workdir/gateway.header"
rm "$workdir/key"
python3 scripts/mock_openai.py --scenario retry --seed 42 &
mock_pid=$!
waybrace serve --config "$workdir/gateway.toml" &
gateway_pid=$!
```

After both processes announce readiness, use the local endpoints.

```sh
curl --noproxy '*' -i http://127.0.0.1:8080/v1/models
curl --noproxy '*' -fsS --header "@$workdir/gateway.header" \
  http://127.0.0.1:8080/v1/models
for model in demo anthropic-demo ollama-demo fallback-demo; do
  curl --noproxy '*' -fsS --header "@$workdir/gateway.header" \
    --header 'Content-Type: application/json' \
    --data "{\"model\":\"$model\",\"messages\":[{\"role\":\"user\",\"content\":\"Hello\"}]}" \
    http://127.0.0.1:8080/v1/chat/completions
  printf '\n'
done
curl --noproxy '*' -fsSN --header "@$workdir/gateway.header" \
  --header 'Content-Type: application/json' \
  --data '{"model":"ollama-demo","messages":[{"role":"user","content":"Hello"}],"stream":true}' \
  http://127.0.0.1:8080/v1/chat/completions
```

Collect an accounted fallback request ID and inspect its completed record.
The recorder writes asynchronously. The export loop allows a bounded wait.

```sh
curl --noproxy '*' -fsS --header "@$workdir/gateway.header" \
  --header 'Content-Type: application/json' --dump-header "$workdir/reply.headers" \
  --data '{"model":"fallback-demo","messages":[{"role":"user","content":"Hello"}]}' \
  http://127.0.0.1:8080/v1/chat/completions
request_id=$(awk 'tolower($1) == "x-request-id:" { sub(/\r$/, "", $2); print $2 }' "$workdir/reply.headers")
curl --noproxy '*' -fsS --header "@$workdir/ops.header" http://127.0.0.1:9098/metrics
waybrace inspect "$request_id" --config "$workdir/gateway.toml" --output json
for attempt in $(seq 1 20); do
  if waybrace inspect "$request_id" --config "$workdir/gateway.toml" --trace \
      > "$workdir/routing.json"; then
    break
  fi
  sleep 0.1
done
waybrace replay "$workdir/routing.json" --output json
waybrace top --config "$workdir/gateway.toml"
```

Quit the monitor with `q`, then stop both processes and inspect the ledger.

```sh
kill -TERM "$gateway_pid"
wait "$gateway_pid"
kill -TERM "$mock_pid"
wait "$mock_pid" || true
unset WAYBRACE_MOCK_TOKEN WAYBRACE_ANTHROPIC_MOCK_TOKEN WAYBRACE_OPERATIONS_TOKEN
rm "$workdir/gateway.header" "$workdir/ops.header"
waybrace ledger --config "$workdir/gateway.toml" summary --output json
waybrace ledger --config "$workdir/gateway.toml" unresolved --output json
```

The first request returns `401`. The model list contains the key's allowed
aliases only. The seed-42 fixture rejects the first `demo` dispatch with HTTP
429 and answers its retry. `fallback-demo` makes two OpenAI attempts against the fixture's
deliberately unavailable model and completes through Anthropic.

## Chat request and provider support

Chat accepts `model`, `messages`, `stream`, and `max_tokens`.
Message content is a string. System messages form an initial prefix and at
least one user message must precede assistant messages. Aliases containing
an Anthropic route require the final message to be from the user.
Validate the request against every configured route before any dispatch.
Duplicate, unknown, and unsupported fields fail validation. Chat errors use an OpenAI-shaped
envelope, with `x-request-id` on application responses.

| Provider | Upstream path | Streaming | Supported finish reasons |
| --- | --- | --- | --- |
| OpenAI | `/v1/chat/completions` | SSE with finish and `[DONE]` | `stop`, `length`, `content_filter` |
| Anthropic | `/v1/messages` | Named SSE events through `message_stop` | `end_turn`, `stop_sequence`, `max_tokens` |
| Ollama | `/api/chat` | LF or CRLF NDJSON through a `done: true` record | `stop`, `length` |

Anthropic receives initial system messages as ordered text blocks and uses
the `2023-06-01` Messages wire format. Ollama receives `options.num_predict`
and `think: false`. Both normalize to the same client completion and chunk
shapes as OpenAI. Unsupported tools, thinking, and multimodal output fail
the attempt. Anthropic usage uses the final cumulative counters, adding
cache reads and creations to uncached input. Ollama uses terminal
`prompt_eval_count` and `eval_count`. The gateway omits the client usage
object when required counts are missing, inconsistent, or overflow.
Local fixtures verify these protocol subsets. Live provider interoperability
remains unverified.

## Gateway configuration

`check-config` accepts the M0 minimal file and validates the schema without
reading secrets. `serve` resolves credentials for every target before
binding. Public provider mode and exposure have separate default-off
controls. [Deployment configuration](docs/configuration.md) An M1 `[gateway.mock]` with string model mappings still works as
one OpenAI target with one dispatch per request. To enable routing, use
named targets and route tables as shown in the example. Mixing the two
formats is a configuration error.

| Setting | Meaning and bounds |
| --- | --- |
| `gateway.targets.NAME` | 1–64 targets with unique endpoints. Set `kind` to `openai`, `anthropic`, or `ollama`. The default `mock` mode requires a literal loopback HTTP socket and the native path. Use `local_ollama` for an actual local Ollama instance or explicitly enabled `public_https` for an official upstream. |
| Target `credential_env` | Required for OpenAI and Anthropic. Mock values use the protocol-specific synthetic prefixes. Public values come from separate provider credentials. Ollama has no credential field. |
| Target `attempts` / `concurrency` | Defaults 1 and the global request cap. Attempt cap 1–8, at most the request attempt cap. Concurrency at most the global request cap. |
| Target `breaker` | `window` defaults to 10 and accepts 1–128. `threshold` defaults to 5 and must be within the window. `cooldown_ms` defaults to 5,000 and accepts 1–120,000. |
| `gateway.models.ALIAS` | 1–64 aliases. Set `routes` to 1–16 ordered `{target, model}` entries with distinct targets. Optional `max_input_bytes`, `max_messages`, and `max_output_tokens` default to gateway caps and can lower them. |
| `gateway.routing` | `max_attempts` defaults to 4 and accepts 1–16. `initial_delay_ms` and `max_delay_ms` default to 50 and 1,000. Require 0 < initial ≤ max ≤ 30,000 and max below the request timeout. |
| `gateway.keys.ID` | Optional static import definitions for up to 64 keys with distinct SHA-256 digests and allowed aliases. `rate_per_second` and `burst` default to 1,000 and accept 1–10,000. Per-key `concurrency` defaults to and cannot exceed the global cap. |

Key IDs, target names, and aliases allow 64 ASCII letters, digits, or
`_.:-`. Routed upstream model identifiers also allow `/` and up to 128
bytes. Key IDs are stable across restarts. Revoke a development key by
updating configuration and restarting.

| `gateway.limits` setting | Default | Accepted range |
| --- | ---: | ---: |
| `request_bytes` | 65,536 | 1,024–262,144 |
| `response_bytes` | 524,288 | 1,024–8,388,608 |
| `frame_bytes` | 16,384 | 128–65,536, at most `response_bytes` |
| `messages` | 64 | 1–512 |
| `max_output_tokens` | 1,024 | 1–32,768 |
| `ingress` | 32 | 1–256 open HTTP connections |
| `requests` | 16 | 1–128 authenticated requests, at most `ingress` |

The global request cap counts wire body bytes, including the JSON envelope.
An alias input cap counts the UTF-8 bytes of decoded message text. The
response cap bounds upstream and normalized downstream bytes independently.
The frame cap includes SSE fields and delimiters or a full NDJSON record. HTTP/1 connections serve
one request each. At the ingress cap, the OS handles pending connections.
An authenticated request arriving at the request cap receives `503`.

| `gateway.timeouts` setting | Default (ms) | Scope |
| --- | ---: | --- |
| `ingress_header_ms` | 2,000 | Accept to complete downstream headers |
| `connect_ms` | 1,000 | One TCP connect |
| `upstream_header_ms` | 3,000 | Dispatch through complete mock response headers |
| `first_event_ms` | 3,000 | Mock stream headers through first valid text or complete empty output |
| `idle_ms` | 5,000 | Time waiting for the next upstream body read |
| `attempt_ms` | 30,000 | Single upstream attempt including streaming |
| `request_ms` | 35,000 | Parsed client headers through connection teardown |
| `shutdown_ms` | 3,000 | Grace period before aborting active connections |

Timeouts accept 1–120,000 ms. Connect must fit within upstream headers.
Upstream headers, first event, and idle must fit within the attempt, and
the attempt must fit within the request. The earliest applicable deadline
wins. Heartbeats cannot extend the first-event or total deadline. Client
disconnect and shutdown drop the active upstream response and release the
request permit when the connection task ends.

### Routing and streaming commitment

Try targets in their configured order. Skip open breakers and full targets
without dispatching or charging an attempt. Retry the same target only for
transient transport, 429, or 5xx failures, including equivalent typed
Anthropic error events. Double the delay for each retry up to the configured
cap. A single numeric `Retry-After` header in whole seconds can raise the
delay when it fits both the cap and remaining deadline. Ignore dates,
duplicate headers, and invalid or over-budget hints. Release the target
permit and probe before waiting. Use a single logical request deadline
across every attempt and wait.

Timeouts, malformed or unsupported output, unclassified native errors, and
provider authentication or capability failures can advance to the next
target before commitment. Cancellation and internal failures stop routing.
On exhaustion, the last dispatched failure determines status. When every
target was skipped, return 503. An expired upstream request budget takes
precedence and returns 504 while the transport can still write a response.

Prepare a complete response or first meaningful stream event before handing
success headers to Hyper. A later fault aborts the committed stream without
another dispatch, finish event, or `[DONE]`. The connection watchdog
enforces the earlier of the selected attempt and logical request deadlines
even during backpressure. Redirects, inherited proxies, and automatic
transport retries are disabled.

### Rate limits and breaker behavior

Valid authenticated chat and model discovery share one bucket per key. A
bucket starts full and holds up to its burst setting. It accrues one
billionth of a token per nanosecond per configured token per second. Backward
clock samples add no credit. Charge one token after acquiring both request
permits. Rejected invalid or forbidden requests, saturation rejections, and
internal retries consume no additional tokens. A rate rejection returns 429
and rounds the wait for one token up to a whole second. Per-key concurrency
also returns 429, without a delay hint. Global request exhaustion returns 503.

Request permits remain held until downstream connection teardown. Target
permits remain held through upstream teardown. Breakers use a rolling window
of successful and qualifying failure outcomes. The threshold opens a target.
After cooldown, one request can own the half-open probe. A successful
terminal response closes it and clears history. Failure or inconclusive
teardown restarts cooldown. A result from an earlier generation has no
effect. Counting starts fresh on process restart.

## Ledger and credentials

To migrate an M1 or M2 configuration, add a `[ledger]` section and price
every routed target/model or declare its target explicitly free. Preserve
any existing `[gateway.keys.<id>]` sections and run `waybrace keys --config
PATH import` while stopped. Import is repeatable and preserves revocation.
Serving uses persistent keys exclusively. `keys list` emits metadata, and
`keys revoke --id ID` disables an identity without losing its spend.
Use a new key ID when replacing a revoked key.

`ledger.path` is relative to the configuration file unless absolute.
Place the database in a trusted local directory with mode 0700. Waybrace
creates owner-only files and verifies WAL, FULL synchronization, foreign
keys, and the busy timeout on each connection. It migrates and recovers
before binding. Linux and macOS use an exclusive OS lock on the adjacent
`.waybrace-lock` file. Stop the gateway before any `keys` or `ledger` command.
Keep the lock file in place while the gateway runs. The storage is plaintext.
The operator controls filesystem access and backups. Use coordinated SQLite
backups and keep the database, sidecars, keys and local config out of Git.

Set `instance_limit_micro` and `key_limit_micro` in integer microdollars
(one million per USD). Override individual keys in `key_limits`. Limits are
inclusive. Each successful admission uses a fixed UTC day. The day never
moves backward below the last committed admission window. Settlement uses
the original day. Pending reservations and unresolved exposure from any
day reduce the available budget until resolved. Model discovery has no
upstream attempt and consumes no financial budget.

A configured rate in `[ledger.pricing.<target>.<model>]` is microdollars
per million tokens. A revision, input/output rates, estimated input tokens
per serialized byte (1–16), and overhead tokens (0–131072) are required.
OpenAI supports a distinct cache-read rate. With distinct Anthropic cache
rates, configure both read and write rates and supply both counters. Ollama
has no separate cache categories. To price a free mock explicitly, put
its target name in `zero_cost_targets`. It still gets a durable attempt.
Charge is the sum of integer category products rounded up once to the
next microdollar. Estimates price the full output allowance and use the
highest configured input category. These estimates govern admission.
Actual provider spend can exceed the estimate, and unresolved exposure
represents uncertainty until evidence or an adjustment is recorded.

Before any upstream I/O, Waybrace commits a reservation and separately
commits a dispatch marker. On restart, it releases unmarked reservations
and retains marked attempts as uncertain without reissuing them. Complete
usage and settlement must be durable before a normal stream finish and
`[DONE]`. Missing or partial evidence retains the reservation. A client
disconnect drops upstream work locally. A cancelled database operation can
leave its last committed state in place until startup recovery.
Chat returns HTTP 403 `budget_exceeded` for insufficient budget and HTTP 503
`ledger_unavailable` if accounting cannot proceed before commitment.
A ledger failure after commitment aborts the stream.

`connections` defaults to 4 (1–16), `busy_ms` to 250, `acquire_ms` to 500,
and `operation_ms` to 1500 (at most 5000). Busy/acquire timeouts cannot
exceed the operation timeout. Each request deadline can shorten its SQLx
operation deadline. Recovery batches 100 rows and has a 30-second startup
deadline. Connection draining and the pool close share the configured
shutdown deadline. There is no background settlement queue or automatic retention.
Long-lived operators must manage database growth. Runtime scope aggregate
queries may hit their operation deadlines as accounting history grows.

After shutdown, inspect and reconcile an attempt after reviewing external
evidence. The total charge can exceed the reservation. Repeat the same
amount and reason to verify idempotency.

```sh
waybrace keys --config "$workdir/gateway.toml" list --output json
waybrace ledger --config "$workdir/gateway.toml" summary --key local --output json
waybrace ledger --config "$workdir/gateway.toml" unresolved --limit 20 --output json
# Substitute an actual unresolved attempt ID from the preceding output.
waybrace ledger --config "$workdir/gateway.toml" reconcile \
  --attempt ATTEMPT_ID --charge-micro 0 --reason operator-waiver
waybrace keys --config "$workdir/gateway.toml" revoke --id local
```

Supported reconciliation reasons are `provider-confirmed`,
`invoice-reviewed`, and `operator-waiver`. Conflicting repeated adjustments
are rejected. Lists accept an exclusive `--after` cursor and a limit up
to 200. No unresolved attempts are deleted automatically. Live commercial behavior, physical power-loss durability, and exact provider invoices remain unverified.
[V1 specification](SPEC.md)

## Local operations

The example opts into structured text diagnostics and the authenticated
operational listener. Existing M3 configurations can omit those sections.
Use JSON logs for automated collection. The separate operational port also
serves Prometheus metrics, live snapshots, and bounded inspection. OpenTelemetry
export requires an explicit local OTLP HTTP/protobuf collector. See the
command behavior, metric definitions, retention limits and monitor key
bindings in the [operational contract](docs/operations.md).

## Reliability and benchmarks

```sh
python3 scripts/release_lab.py scenarios
python3 scripts/release_lab.py stress
python3 scripts/release_lab.py benchmark
```

The harnesses use synthetic data and local provider endpoints. The benchmark
report records hardware, configuration, measured latencies and observed
request counts. [Results and reproduction](docs/benchmarks.md)

Waybrace relies on a trusted host, operator-managed provider rates, and
protected local storage. The operational listener stays loopback-only.
[Security and deployment](docs/security.md) [Backup and recovery](docs/recovery.md)

## Development checks

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo test --locked --release
cargo build --locked --release
cargo audit
cargo deny check
sh scripts/check_sqlx.sh
```

The security checks require `cargo-audit` and `cargo-deny`. CI installs
versions 0.23.0 and 0.22.3 respectively with `cargo install --locked`.
Tests use local files and loopback mock sockets without commercial provider
credentials or external network access.
See [AGENTS.md](AGENTS.md) for engineering rules and
[docs/decisions.md](docs/decisions.md) for foundational decisions.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
