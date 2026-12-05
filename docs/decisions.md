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
