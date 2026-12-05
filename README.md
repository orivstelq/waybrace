# Waybrace

Routing. Resilience. Control.

Waybrace is a self-hosted LLM gateway with explicit routing, streaming-safe
failover, durable budget accounting, and deterministic reliability testing.

## Status

M0 establishes the engineering contract, Rust executable, and local
configuration validation. Waybrace is under development. The M0 executable
validates configuration only. LLM proxying is scheduled for later milestones
in [SPEC.md](SPEC.md).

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
`config_invalid_listener`. Help, version, and argument errors use plain text.
Output is uncolored in both modes.

| Exit | Meaning |
| --- | --- |
| 0 | Success |
| 1 | Runtime or configuration failure |
| 2 | Invalid command-line invocation |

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
Tests use local fixtures without network access or provider credentials.
See [AGENTS.md](AGENTS.md) for engineering rules and
[docs/decisions.md](docs/decisions.md) for foundational decisions.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
