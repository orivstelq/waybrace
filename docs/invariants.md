# Candidate invariant evidence

| Invariant | Implementation | Verification | Remaining boundary |
| --- | --- | --- | --- |
| WB-INV-001 | `server.rs`, `routing.rs`, `downstream.rs` | `m2_precommit_sse_failure_falls_back_but_postcommit_failure_never_does` and release post-commit fault show a single upstream send and a missing successful terminator. | A disconnected client can receive a partial response. |
| WB-INV-002 | `routing.rs`, `ledger/mod.rs` | `m3_retry_and_fallback_have_distinct_durable_attempts_and_native_usage` and the stress harness compare observed mock requests against durable dispatch markers. | A durable marker allows for a send that did not occur. |
| WB-INV-003 | `ledger/mod.rs`, `admission.rs` | `independent_connections_race_both_budget_scopes_atomically` and `m3_accounted_concurrent_admission_denies_without_dispatch` exercise independent writers and both admission scopes. | Verified for a single-host ledger. Actual charges can exceed estimates. |
| WB-INV-004 | `ledger/mod.rs`, `migrations/0001_accounting.sql` | `settles_above_estimate_idempotently_and_preserves_conflicts`, the demonstration's repeated reconciliation, and the stress journal check preserve one financial close per attempt. | Better provider evidence may require offline reconciliation. |
| WB-INV-005 | `ledger/mod.rs` startup recovery and durable marker | `gateway_process_crashes_between_reservation_marker_and_network_send` and `m3_real_gateway_crash_after_dispatch_stream_commit_and_settlement` exercise five crash checkpoints. | Physical power-loss durability is unverified. |
| WB-INV-006 | `auth.rs`, `transport.rs`, `operations/` | Tests check sensitive-header formatting, sanitized HTTP errors, SQLite, inspection, JSON and text logs, metrics, OTLP, trace export, replay, and monitor rendering. Candidate archives and container layers undergo content scans. | Local process environments and plaintext databases require host protection. |
| WB-INV-007 | `breaker.rs`, `routing.rs` | `concurrent_half_open_callers_admit_exactly_one_probe`, `m2_stale_inflight_outcome_cannot_reopen_recovered_generation`, and seeded recovery verify generation safety and bounded probes. | State is process-local. |
| WB-INV-008 | `server.rs`, `downstream.rs`, `ledger/mod.rs` | Streaming disconnect tests verify released permits and retained exposure. Stress tests shut down with active work. The local demo resolves uncertain exposure through the journal. | Provider-side cancellation and exact billing are unverified. |
| WB-INV-009 | `routing.rs`, `operations/replay.rs` | `replay_reconstructs_availability_race_retry_and_deadline`, the recorded fallback socket test, and the release demo compare identical policy outputs and reject divergence. | Global concurrent scheduling and model output are outside replay. |
| WB-INV-010 | `destination.rs`, `config.rs`, `transport.rs` | `validated_dns_socket_preserves_sni_and_never_resolves_again_after_rebind` exercises the connector. Other TLS tests reject wrong host, untrusted roots, redirects, mixed results and proxy bypass attempts. Client URL override tests exercise the ingress. | Public connectivity relies on host routing and trust roots. |
| WB-INV-011 | `operations/api.rs`, `operations/store.rs` | `m4_operational_access_metrics_and_replay_match_durable_fallback` rejects unauthenticated and mutating calls. `m4_scraping_an_open_breaker_preserves_generation_and_counts_recovery` observes breaker state without modifying it. | The operator still has separate offline ledger and key commands. |
| WB-INV-012 | Admission, transport, ledger, resolver, and operations resource limits | The 19 release fault scenarios, concurrent stress harness, real downstream backpressure test, and bounded worker and collector tests exercise limits and teardown. | Workloads are local and synthetic. They establish no production throughput guarantee. |

The historical upgrade procedure builds the two previous milestone commits,
creates native fixture databases with each binary, and compares the actual
financial and operational rows after starting the candidate. It also checks
persisted revocation and exclusive ownership.
[Upgrade and backup](recovery.md) [Benchmark and stress](benchmarks.md)
