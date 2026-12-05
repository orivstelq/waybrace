# Changelog

## Unreleased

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
