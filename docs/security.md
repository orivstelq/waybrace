# Security and deployment

One process owns the gateway and its file-backed ledger. The advisory lock,
private directory, SQLite durability settings, and bounded queues protect
that operating model. The operator controls the host, trusted local
filesystem, DNS configuration, system CA roots, provider keys, configured
prices, and reverse proxy. The local SQLite database is plaintext. Keep the
database, sidecars, credential environment, and backups private.
[Database recovery](recovery.md)

## Ingress

Loopback is the default. `deployment.trusted_tls_proxy = true` permits an
explicit private IPv4 or unique-local IPv6 interface address. Wildcards and
public interface addresses are rejected. Before setting it, deploy a trusted
TLS reverse proxy and firewall access so only that proxy can reach the
gateway's plaintext port. Waybrace leaves client authentication enabled and
ignores forwarded identity headers. The separate operational port requires
its own credential and remains loopback-only.

Prefer a reverse proxy on the same host talking to the loopback listener.
Linux containers also support host networking with the listeners on
loopback. A peer sharing the gateway's network namespace can reach its
loopback services. Keep that namespace within the same trust boundary.
See the verified installation topologies. [Installation](install.md)

## Provider destinations

| Mode | Destination | Credential |
| --- | --- | --- |
| `mock` | Explicit literal loopback HTTP socket and native provider path | Synthetic protocol-specific token for OpenAI or Anthropic |
| `local_ollama` | Explicit literal loopback HTTP socket and `/api/chat` | None |
| `public_https` | Canonical `https://api.openai.com/v1/chat/completions` or `https://api.anthropic.com/v1/messages` | Explicit provider credential environment reference |

Public mode requires `deployment.public_providers = true`, validated
positive rates for each public target and model, an initialized ledger,
and applicable instance and key budgets. The transport rejects ambiguous
authorities, userinfo, custom paths, query strings, fragments, literal
public IPs, and ports other than 443. Reserve and commit the dispatch marker
before beginning provider I/O. Failure after that boundary can retain
exposure even when the HTTP request did not reach the provider.

Reqwest 0.13.5 uses the policy resolver in the actual connector. Only exact
approved hostnames can reach platform DNS. The lookup is rooted at the
absolute hostname. Every returned address must pass validation. A mixed,
empty, oversized, or disallowed answer fails closed. At most 16 answers
are accepted, with normalization to an unscoped address and deduplication.
IPv4 special-use, cloud platform control, and non-unicast addresses are
denied. IPv6 accepts only the global-unicast allocation and denies known
special-use, mapped, and tunneling ranges. This does not identify
host-specific routing of publicly numbered IP space.
[IANA IPv4 registry](https://www.iana.org/assignments/iana-ipv4-special-registry)
[IANA IPv6 registry](https://www.iana.org/assignments/iana-ipv6-special-registry)

The connector dials the returned addresses, leaving the official hostname
in HTTP Host, TLS SNI, and certificate verification. There are no resolver
overrides, fallback resolution, redirects, environment proxies, transport
retries, or idle pooled connections. Each fresh connection resolves again.
DNS is limited by the connect deadline and a two-second cap. At most 16
platform lookup workers can remain active. Since platform lookups can
outlive cancellation, the graceful shutdown sequence gives the runtime
at most 250 ms to join remaining workers. TLS verification uses Rustls and
host trust roots with a TLS 1.2 minimum.
[Reqwest 0.13.5 resolver API](https://docs.rs/reqwest/0.13.5/reqwest/struct.ClientBuilder.html#method.dns_resolver)

Public OpenAI uses Bearer authorization and sends `max_completion_tokens`.
Public Anthropic uses one `x-api-key` header and pins API version
`2026-10-21`. Credentials requiring organization-level workspace selection
are outside this subset. Old Anthropic mocks retain their existing wire
version. Local Ollama explicitly disables thinking and uses `num_predict`.
Configure text-capable models that accept these fields and return
the supported text, finish reasons, and usage counters. The gateway does
not forward client headers or accept a request-selected model endpoint.
[OpenAI Chat API](https://developers.openai.com/api/reference/resources/chat)
[Anthropic API and versioning](https://platform.claude.com/docs/en/api/versioning)
[Ollama Chat API](https://docs.ollama.com/api/chat)

## Review results and residual risks

The engineering review checked credential formatting, TLS and address
validation, bounded HTTP framing, commit semantics, checked financial
arithmetic, cancellation, migration ownership, replay parsing, operational
access, metrics, terminal rendering, and shutdown. Public destinations
are now validated by the connector. Encoded upstream response bodies are
rejected unless their encoding is identity. Provider and gateway secrets
use different credential policies. The operational snapshot and replay
paths continue to exclude prompts, response text, key digests, and raw
upstream errors.

Local TLS fixtures exercise trusted and untrusted certificates, hostname
checking, SNI, approved dialing, mixed results, rebinding rejection,
redirects, and environment proxy bypass. Native request and response
compatibility has been exercised with protocol mocks and the OpenAI SDK.
Live commercial compatibility remains unverified. Trust-store compromise,
privileged process inspection, operator mispricing, actual provider
cancellation, exact billing, and physical power-loss durability remain
outside the verified boundary.
