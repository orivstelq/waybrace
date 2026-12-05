# Changelog

## v0.1.0 release candidate

- Added opt-in official HTTPS transport with connection-time DNS filtering,
  Rustls verification, and distinct public and mock credential policies.
- Added explicit local Ollama mode and a trusted-proxy policy for private
  interfaces.
- Added release packaging, pinned container builds, historical migration
  checks, synthetic stress and benchmark procedures, and operator guidance.

- Added structured diagnostics, bounded Prometheus metrics, and optional
  loopback OTLP HTTP trace export.
- Added an authenticated read-only operational listener, retained routing
  records, and the `inspect`, `replay`, and `top` commands.
- Added seeded local provider faults and verification for replay, operational
  isolation, and terminal navigation.

- Added SQLite-backed per-instance and per-key budget admission, per-attempt
  reservations, durable dispatch markers, settlement, and restart recovery.
- Added persistent gateway key issuance, digest import, listing and revocation,
  plus offline ledger summaries and audited liability reconciliation.
- Preserved native provider usage evidence, including cache categories, and
  required a durable financial outcome before normal stream termination.

- Added local Anthropic Messages and Ollama Chat adapters with normalized
  text, streamed terminal states, and provider-specific usage evidence.
- Added deterministic ordered fallback, bounded retries, per-key admission
  limits, target capacity, and generation-aware circuit breakers.

- Added `serve` with authenticated local model discovery and OpenAI-compatible
  text chat through an explicitly configured loopback mock.
- Added bounded HTTP transport, SSE normalization and commitment, request
  cancellation, graceful shutdown, and real-socket coverage.
- Established the Waybrace engineering contract and V1 specification.
- Added an edition 2024 Rust executable with help, version, and local TOML
  configuration validation in text and JSON.
- Added unit and CLI integration tests, GitHub Actions checks, and a Cargo
  dependency and license policy.
