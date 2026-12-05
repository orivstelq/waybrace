# Waybrace

Routing. Resilience. Control.

Waybrace is a self-hosted LLM gateway with explicit routing, streaming-safe
failover, durable budget accounting, and deterministic reliability testing.

## Status

M1 serves authenticated OpenAI-compatible text chat and model discovery
through one explicitly configured loopback mock. External provider dispatch
is disabled until durable admission accounting is implemented. The V1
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
`config_invalid_listener`. M1 adds `config_invalid_mock_endpoint`,
`config_invalid_credential_reference`, `config_invalid_models`,
`config_invalid_keys`, `config_invalid_limits`, and
`config_invalid_timeouts`. Help, version, and argument errors use plain text.
Output is uncolored in both modes.

| Exit | Meaning |
| --- | --- |
| 0 | Success |
| 1 | Runtime or configuration failure |
| 2 | Invalid command-line invocation |

## Local mock quickstart

From the repository root, provision fresh, separate developer and mock
credentials. The gateway TOML stores the developer key's SHA-256 digest. The
private header file supplies the plaintext directly to curl.

```sh
workdir=$(mktemp -d)
umask 077
export WAYBRACE_MOCK_TOKEN="$(python3 -c 'import secrets; print("wb_mock_" + secrets.token_hex(32))')"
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
curl --noproxy '*' -fsS --header "@$workdir/gateway.header" \
  --header 'Content-Type: application/json' \
  --data '{"model":"demo","messages":[{"role":"user","content":"Hello"}]}' \
  http://127.0.0.1:8080/v1/chat/completions
curl --noproxy '*' -fsSN --header "@$workdir/gateway.header" \
  --header 'Content-Type: application/json' \
  --data '{"model":"demo","messages":[{"role":"user","content":"Hello"}],"stream":true}' \
  http://127.0.0.1:8080/v1/chat/completions
kill -TERM "$gateway_pid"
wait "$gateway_pid"
kill -TERM "$mock_pid"
wait "$mock_pid" || true
unset WAYBRACE_MOCK_TOKEN
rm "$workdir/gateway.header" "$workdir/gateway.toml"
rmdir "$workdir"
```

The first request returns `401`. The model list contains the key's allowed
aliases only. Chat accepts `model`, `messages`, `stream`, and `max_tokens`.
Message content is a string. System messages form an initial prefix and at
least one user message must precede assistant messages. Duplicate, unknown,
and unsupported fields fail validation. Chat errors use an OpenAI-shaped
envelope, with `x-request-id` on application responses.

## Gateway configuration

`check-config` accepts the M0 minimal configuration and validates the full
schema without reading environment secrets. `serve` additionally requires
`[gateway.mock]`, `[gateway.models]`, and at least one `[gateway.keys.ID]`.
The mock endpoint must be a distinct literal loopback HTTP socket with
explicit port and path `/v1/chat/completions`. The referenced environment
variable must contain a generated `wb_mock_` token with 64 hexadecimal digits.
Keep provider API keys out of the mock environment.

Each key ID is stable across restarts. Its `sha256` is 64 hexadecimal digits
and `aliases` lists distinct configured models. The registry and model map
each allow 1–64 entries. Key IDs and aliases allow up to 64 ASCII letters,
digits, or `_.:-`. Upstream model identifiers allow the same characters and
up to 128 bytes. Change the config and restart to revoke a development key.

| `gateway.limits` setting | Default | Accepted range |
| --- | ---: | ---: |
| `request_bytes` | 65,536 | 1,024–262,144 |
| `response_bytes` | 524,288 | 1,024–8,388,608 |
| `frame_bytes` | 16,384 | 128–65,536, at most `response_bytes` |
| `messages` | 64 | 1–512 |
| `max_output_tokens` | 1,024 | 1–32,768 |
| `ingress` | 32 | 1–256 open HTTP connections |
| `requests` | 16 | 1–128 authenticated requests, at most `ingress` |

The request body cap includes the JSON envelope and all message text. The
response cap bounds upstream and normalized downstream bytes independently.
The frame cap includes SSE fields and delimiters. HTTP/1 connections serve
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

The gateway validates one meaningful event before handing HTTP success
headers to the transport. A malformed response before that point produces
a sanitized JSON error. Later faults abort the stream without a normal
finish sequence or `[DONE]`. A client may receive partial text and must treat
an interrupted stream as failed. The gateway makes a single attempt and
disables redirects, inherited proxies, and implicit retries.

M1 supports HTTP/1 on loopback and has no durable attempt settlement. Closing
a socket does not establish that an upstream stopped computing. Public
HTTPS egress and the later V1 provider capabilities remain in
[SPEC.md](SPEC.md).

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
