# Deployment configuration

Use `waybrace check-config --config PATH` for static validation. It does
not resolve provider credentials, dial DNS, bind listeners, or write SQLite.
The local example remains runnable with generated mock credentials.

| Setting | Purpose |
| --- | --- |
| `listener` | Data-plane literal IP socket. Defaults to `127.0.0.1:8080`. |
| `deployment.trusted_tls_proxy` | Opt in to a specific RFC 1918 IPv4 or IPv6 unique-local address behind a trusted TLS proxy. |
| `deployment.public_providers` | Explicitly enable configured official public HTTPS targets. |
| `gateway.targets.NAME.mode` | Select `mock`, `local_ollama`, or `public_https`. Existing configurations default to `mock`. |

For example, a public OpenAI target uses the following form. The example
pricing is synthetic. Replace it with reviewed input, output, and applicable
cached-input rates before using a commercial credential.

```toml
[deployment]
public_providers = true

[gateway.targets.vendor]
kind = "openai"
mode = "public_https"
endpoint = "https://api.openai.com/v1/chat/completions"
credential_env = "WAYBRACE_OPENAI_PROVIDER_TOKEN"

[gateway.models.text]
routes = [{ target = "vendor", model = "operator-selected-model" }]

[ledger]
path = "waybrace.sqlite3"
instance_limit_micro = 1000000
key_limit_micro = 100000

[ledger.pricing.vendor.operator-selected-model]
revision = "synthetic-v1"
input_per_million = 1000000
output_per_million = 2000000
input_tokens_per_byte = 1
input_overhead_tokens = 32
```

Include `version = 1` in any complete configuration. Provision a gateway key
authorized for the alias using the local key CLI. Store the distinct
provider secret in the configured environment variable. Use the native
Anthropic endpoint and `kind = "anthropic"` for Anthropic. For a local
Ollama process use `kind = "ollama"`, `mode = "local_ollama"`, and its
literal loopback `/api/chat` address. Configure budgets and pricing, or
declare the local target explicitly free. Restart to apply changes.

Bounds, retention, timing, and monitoring are documented separately.
[Security](security.md) [Operational settings](operations.md)
