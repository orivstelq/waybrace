# Security policy

Waybrace v0.1.0 covers a single self-hosted gateway process with the
documented text API, local SQLite ledger, and local operational interface.
Earlier milestone builds precede this release candidate.

Report suspected vulnerabilities privately through the existing maintainer
channel. Authorized collaborators can use the private repository's issue
tracker while the repository is private. Describe the affected version,
impact, and reproducible conditions using synthetic inputs. Remove tokens,
prompts, provider response content, database files, and other identifying
material before sharing. After any future publication, contact the
repository maintainer before filing a public report with sensitive details.

The operator controls host access, DNS and routing configuration, the
system CA trust store, credentials, provider prices, and filesystem backups.
Use a dedicated OS identity, narrow network rules, and owner-only SQLite
storage. The database is plaintext. See [security and deployment](docs/security.md).

Gateway cancellation manages local work and leaves uncertain charges on the
ledger. Exact external provider invoices and physical power-loss durability
are outside the verified scope. Commercial provider behavior is unverified
against live paid services. The release review is an internal engineering
review.
