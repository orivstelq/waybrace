# Waybrace

Routing. Resilience. Control.

Waybrace is a self-hosted LLM gateway with explicit routing, streaming-safe
failover, durable budget accounting, and deterministic reliability testing.

## Status

M2 serves authenticated OpenAI-compatible text chat and model discovery
with ordered routing across local OpenAI, Anthropic, and Ollama protocol
mocks. External provider dispatch stays disabled until durable admission
accounting and destination enforcement are implemented. The V1
architecture and milestone coverage are in [SPEC.md](SPEC.md).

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
`127.0.0.1:8080`. Use an IPv4 or bracketed IPv6 loopback socket address with a
nonzero port. Unknown fields, unsupported versions, malformed files, and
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
`config_invalid_timeouts`, `config_invalid_targets`, and `config_invalid_routing`.
Help, version, and argument errors use plain text.
Output is uncolored in both modes.

| Exit | Meaning |
| --- | --- |
| 0 | Success |
| 1 | Runtime or configuration failure |
| 2 | Invalid command-line invocation |

## Local multi-provider quickstart

From the repository root, provision fresh, separate developer and mock
credentials. The gateway TOML stores the developer key's SHA-256 digest. The
private header file supplies the plaintext directly to curl.

```sh
workdir=$(mktemp -d)
umask 077
export WAYBRACE_MOCK_TOKEN="$(python3 -c 'import secrets; print("wb_mock_" + secrets.token_hex(32))')"
export WAYBRACE_ANTHROPIC_MOCK_TOKEN="$(python3 -c 'import secrets; print("wb_anthropic_" + secrets.token_hex(32))')"
python3 - "$workdir" <<'PY'
import hashlib
from pathlib import Path
import secrets
import sys

directory = Path(sys.argv[1])
token = "wb_dev_" + secrets.token_hex(32)
digest = hashlib.sha256(token.encode()).hexdigest()
template = Path("waybrace.example.toml").read_text()
(directory / "gateway.toml").write_text(template.replace("0" * 64, digest))
(directory / "gateway.header").write_text(f"Authorization: Bearer {token}\n")
PY
waybrace check-config --config "$workdir/gateway.toml"
python3 scripts/mock_openai.py &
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
kill -TERM "$gateway_pid"
wait "$gateway_pid"
kill -TERM "$mock_pid"
wait "$mock_pid" || true
unset WAYBRACE_MOCK_TOKEN WAYBRACE_ANTHROPIC_MOCK_TOKEN
rm "$workdir/gateway.header" "$workdir/gateway.toml"
rmdir "$workdir"
```

The first request returns `401`. The model list contains the key's allowed
aliases only. `fallback-demo` makes two OpenAI attempts against the fixture's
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
binding. An M1 `[gateway.mock]` with string model mappings still works as
one OpenAI target with one dispatch per request. To enable routing, use
named targets and route tables as shown in the example. Mixing the two
formats is a configuration error.

| Setting | Meaning and bounds |
| --- | --- |
| `gateway.targets.NAME` | 1–64 targets with unique endpoints. Set `kind` to `openai`, `anthropic`, or `ollama`. Use a literal loopback HTTP IP, nonzero port, and the exact path from the provider table. |
| Target `credential_env` | Required for OpenAI (`wb_mock_`) and Anthropic (`wb_anthropic_`), each followed by 64 hex digits. Ollama has no credential field. |
| Target `attempts` / `concurrency` | Defaults 1 and the global request cap. Attempt cap 1–8, at most the request attempt cap. Concurrency at most the global request cap. |
| Target `breaker` | `window` defaults to 10 and accepts 1–128. `threshold` defaults to 5 and must be within the window. `cooldown_ms` defaults to 5,000 and accepts 1–120,000. |
| `gateway.models.ALIAS` | 1–64 aliases. Set `routes` to 1–16 ordered `{target, model}` entries with distinct targets. Optional `max_input_bytes`, `max_messages`, and `max_output_tokens` default to gateway caps and can lower them. |
| `gateway.routing` | `max_attempts` defaults to 4 and accepts 1–16. `initial_delay_ms` and `max_delay_ms` default to 50 and 1,000. Require 0 < initial ≤ max ≤ 30,000 and max below the request timeout. |
| `gateway.keys.ID` | 1–64 keys with distinct SHA-256 digests and allowed aliases. `rate_per_second` and `burst` default to 1,000 and accept 1–10,000. Per-key `concurrency` defaults to and cannot exceed the global cap. |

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

M2 operates on HTTP/1 loopback. Public HTTPS validation, durable attempt
settlement, and reconciliation remain pending. Closing an upstream response
cannot prove that the upstream stopped computing. Other planned subsystems
remain in [SPEC.md](SPEC.md).

## Development checks

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --locked --release
cargo audit
cargo deny check
```

The last two commands require `cargo-audit` and `cargo-deny`. CI installs
versions 0.23.0 and 0.22.3 respectively with `cargo install --locked`.
Tests use local files and loopback mock sockets without commercial provider
credentials or external network access.
See [AGENTS.md](AGENTS.md) for engineering rules and
[docs/decisions.md](docs/decisions.md) for foundational decisions.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
