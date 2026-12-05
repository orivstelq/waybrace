# Waybrace engineering contract

Follow [SPEC.md](SPEC.md) for product scope, invariants, and milestone acceptance.

<!-- context7 -->
Use Context7 for current library, framework, SDK, API, CLI, and cloud service
documentation, including version-specific setup and debugging. Resolve the
library ID first unless an exact ID is supplied. Prefer relevant official
sources and a version-specific result when available. Query documentation
separately for distinct concepts. Use the indexed source when the docs lack
an exact answer. Start with a symbol definition or grep, then read the
matching range and cite the file and line. Use a release tag for
version-specific source queries. Skip Context7 for general programming and
work independent of library APIs.
<!-- context7 -->

## Architecture

- Prefer concrete types, structs, and enums. Introduce traits only for genuine
  polymorphism or justified test seams.
- Organize modules by responsibility and domain. Avoid generic `utils`,
  `helpers`, `common`, and `models` directories.
- Avoid speculative abstractions and empty scaffolding. Keep `main.rs` small
  and dependency boundaries explicit.
- Introduce a multi-crate workspace only to meet a concrete architectural
  requirement.

## Rust correctness

- Avoid unjustified `unwrap()`, `expect()`, `panic!()`, and `unreachable!()`
  in production request paths.
- Use typed domain errors where appropriate and `thiserror` for structured
  errors. Restrict `anyhow` to executable orchestration boundaries.
- Do not clone data to silence the borrow checker. Document intentional
  expensive copies.
- Avoid unjustified unsafe code. Never suppress compiler or Clippy warnings
  without a documented reason.
- Do not introduce abstractions solely to satisfy style rules.

## Concurrency and resource bounds

- Prefer ownership and simple state boundaries. Define the synchronization
  model for shared mutable state.
- Never hold ordinary synchronous locks across `.await`. Document the
  invariant and justification for holding an async lock across `.await`.
- Prefer bounded queues and define overload behavior. Give every background
  task an owner and a shutdown strategy.
- Explicitly bound network timeouts, request sizes, and stream buffering.
- Introduce atomics, sharding, or concurrent maps only when correctness or
  measurements justify them.

## Dependencies

- Justify each direct dependency, keep feature flags to the minimum required,
  and commit `Cargo.lock`.
- Verify APIs against the selected versions. Avoid redundant libraries.
- Do not invent benchmark results, crate features, or CVEs.

## Security

- Never log prompts, request bodies, provider API keys, authorization headers,
  or raw gateway credentials. Secret-bearing types must redact `Debug` and
  `Display` output. Never commit secrets.
- Generate gateway credentials using cryptographically secure randomness.
  Store only appropriate cryptographic hashes of gateway-issued credentials.
- Take provider endpoints exclusively from validated configuration. Restrict
  outbound destinations and redirects, validate destinations, and account for
  DNS rebinding. Require explicit configuration for local Ollama endpoints.
- Default the gateway listener to loopback. Never silently expose
  administrative interfaces publicly.
- Return sanitized errors to clients.

## Financial accounting

- Use checked integer arithmetic in microdollars. SQLite is the authoritative
  ledger. Do not use floating-point monetary accounting.
- Reserve budget transactionally and track each potentially billable attempt.
  Settle idempotently.
- Distinguish estimated, reported, and unknown usage. Never silently release
  uncertain liabilities after cancellation or process failure.
- Document that incomplete usage data prevents gateway budgets from
  guaranteeing exact external provider invoices.

## Testing

- Test every implemented invariant, including meaningful failure paths.
- Use deterministic time and seeded randomness where necessary. Supplement
  deterministic tests with real concurrency tests.
- Use local mock upstreams. Automated tests must make no paid API calls.
- Avoid tests that only assert implementation details.
- Execute tests before claiming results. Report skipped tests and their reasons.

## Interfaces

- Follow the conventions of cargo, ripgrep, Caddy, and systemd.
- Keep CLI output terse and script-friendly. Support machine-readable output
  where appropriate. Honor `NO_COLOR` and non-interactive output.
- Avoid emojis, ASCII-art banners, and decorative startup messages.
- Use structured logs with stable field names. Identify failures without
  exposing secrets.
- Keep the eventual Ratatui monitor strictly read-only. Use dense operational
  tables, restrained state indicators, and observed measurements.

## Documentation

- Use plain engineering prose. Explain decisions, invariants, and known
  limitations. Use comments to explain why.
- Avoid marketing language, unsupported performance claims, decorative badges,
  unnecessary branding, generated-by attribution, and gratuitous tool references.
- Preserve relevant provenance and represent authorship accurately.

## Git

- Make meaningful commits with short imperative subjects.
- Never fabricate timestamps, authors, or contribution history.
- Never force-push or rewrite existing history.
- Keep the repository private until publication is approved.

## Milestone discipline

- Work on one milestone at a time. Review the implementation against
  `SPEC.md` and execute the applicable acceptance checks.
- Report actual results and unresolved limitations. Stop at the milestone
  boundary.
