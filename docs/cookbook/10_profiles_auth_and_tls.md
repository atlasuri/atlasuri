# Chapter 10 — Environment-Namespaced Auth, TLS & Connection Profiles

> **Series:** `atlasuri` eDSL Cookbook\
> **Prerequisites:** `cargo build` (offline mock/wire tests run with `atlasuri` alone; live mTLS/PostgreSQL examples work with Podman containers or `profiles.sample.yml`).\
> **Verification Harness:** [`tests/cookbook_test.rs`](../../tests/cookbook_test.rs) (`cookbook_chapter_10_profiles_recipes_execute_and_assert`, `cookbook_chapter_10_profile_guardrails`)

---

## Core Architecture & Precedence Rules

Enterprise test plans stay environment-agnostic by referencing logical `connection`, `auth_profile`, and `tls_profile` names while switching target URLs, credentials, and client certificates per environment (`dev`, `stage`, `prod`, or `default`).

- **Namespace Fallback:** Lookups check `(env, name)` first and automatically fall back to `("default", name)` when no override exists in `env`.
- **Resolution Precedence (highest to lowest):**
  1. Step explicit inline config (`step.headers`, `step.tls`, `step.endpoint`) or step `auth_profile` / `tls_profile` override.
  2. Resolved `connection` profile's `auth_profile` / `tls_profile` (or inline `connection.auth` / `connection.tls`).
  3. Plan-level `config.connection`, `config.auth_profile`, `config.tls_profile`, or `config.grpc` / `config.ldap` defaults.
- **At-Rest Encryption (`enc:v1:`):** Secrets stored in Sled via REST, CLI `--server`, or MCP are encrypted with AES-256-GCM using `ATLASURI_MASTER_KEY` or an auto-generated `0600` `<data_dir>/master.key`.
- **External Secret References:** `CompositeSecretResolver` resolves `env://VAR` and `${VAR}` at runtime cleanly; unknown cloud-vault schemes (`aws-sm://`, etc.) fail loudly before dispatch.
- **Worker-Shared `PoolManager`:**
  - `OAuth2ClientCredentials` (`client_secret_basic` | `client_secret_post`) and custom `token_endpoint` JSON issuers share one single-flight token cache across all VUs, refresh proactively within `refresh_margin_secs`, and re-acquire once on HTTP `401`.
  - HTTP enforces `pool.max_connections` with a worker-wide semaphore and isolates cookies when `pool.cookie_mode: per_vu`.
  - PostgreSQL (`PgPool`), gRPC (`tonic::Channel` ring), LDAP (`deadpool`), Kafka (`rdkafka`), and Cassandra (`scylla::Session`) share capped worker-wide pools.
- **TLS / mTLS Validation:** Both path-based (`*_path`) and UI/MCP inline PEMs (`*_pem`) are verified cryptographically with `rustls` (private-key match + X.509 v3 subject/expiry inspection). Partial mTLS and mismatched keys fail immediately.

### Complete Profiles Reference File

Use [`profiles.sample.yml`](../../cookbook/data/profiles.sample.yml) as the template for `~/.atlasuri/profiles.yaml`, `atlasuri run --profiles <file> --env <env>`, or seeding `atlasuri server --profiles <file>`.

---

## Verified Runnable Recipes (`cookbook/recipes/10_profiles/`)

### Recipe 10.1: Environment Profile + OAuth2 Single-Flight + Relative Path
- **Status:** `Verified`
- **Recipe File:** [`01_env_profile_http_oauth_and_path.yaml`](../../cookbook/recipes/10_profiles/01_env_profile_http_oauth_and_path.yaml)

Demonstrates `config.env: dev`, `config.connection: orders_api`, and `step.path: /v1/orders` across `4` concurrent Virtual Users. All 4 VUs share a single `OAuth2ClientCredentials` exchange against `/oauth/token` (`oauth_hits == 1`), extract `json.env`, and redact the injected `Authorization` header in persisted traces.

---

### Recipe 10.2: Step `auth_profile` Override & Secret Redaction
- **Status:** `Verified`
- **Recipe File:** [`02_profile_override_and_mtls.yaml`](../../cookbook/recipes/10_profiles/02_profile_override_and_mtls.yaml)

Step 1 calls `path: /v1/orders` using `orders_api` (`default_bearer`). Step 2 keeps `orders_api` (`base_url` / TLS / pool) while overriding `auth_profile: admin_api_key` (`X-API-Key`) for `path: /v1/admin`. Both `Authorization` and `X-API-Key` are masked in Sled traces.

---

### Recipe 10.3: Multi-Environment Switching (`dev` / `stage`) + `default` Fallback
- **Status:** `Verified`
- **Recipe File:** [`03_multi_env_dev_stage_switching.yaml`](../../cookbook/recipes/10_profiles/03_multi_env_dev_stage_switching.yaml)

Omits `config.env` from YAML completely so the exact same test file runs unmodified against `--env dev` (OAuth2 `client_secret_basic` -> `/dev/v1/orders`) and `--env stage` (`client_secret_post` -> `/stage/v1/orders`), while Step 2's `connection: shared_audit` resolves from the `default` namespace via `(env -> default)` fallback.

```bash
atlasuri run --profiles cookbook/data/profiles.sample.yml --env dev \
  --plan cookbook/recipes/10_profiles/03_multi_env_dev_stage_switching.yaml

atlasuri run --profiles cookbook/data/profiles.sample.yml --env stage \
  --plan cookbook/recipes/10_profiles/03_multi_env_dev_stage_switching.yaml
```

> **Replay Tip:** Replaying a run created with `env: dev` using **Keep original** preserves `config.env == "dev"` automatically, while selecting another environment in the Replay dialog switches targets cleanly.

---

### Recipe 10.4: Custom `token_endpoint` Issuer + Single-Flight `401` Refresh
- **Status:** `Verified`
- **Recipe File:** [`04_custom_token_endpoint_and_401_refresh.yaml`](../../cookbook/recipes/10_profiles/04_custom_token_endpoint_and_401_refresh.yaml)

Exercises non-RFC6749 authentication via `type: token_endpoint` (`POST /custom/login`, JSONPath `data.jwt`, TTL `data.ttl`) on Step 1, then calls `GET /v1/expire-once` on Step 2 where an upstream HTTP `401` triggers automatic token invalidation, single-flight re-acquisition, and retry to HTTP `200`.

---

### Recipe 10.5: HTTP Semaphore Pool Cap & Per-VU Cookie Isolation
- **Status:** `Verified`
- **Recipe File:** [`05_http_pool_cap_and_cookie_isolation.yaml`](../../cookbook/recipes/10_profiles/05_http_pool_cap_and_cookie_isolation.yaml)

Configures `pool: { max_connections: 2, cookie_mode: per_vu }` across `6` concurrent VUs (`POST /session/login` -> `GET /session/whoami`). `PoolManager` bounds concurrent HTTP requests strictly to `<= 2` in flight while keeping each VU's `sid` session cookie isolated from its peers.

---

### Recipe 10.6: PostgreSQL Connection Profile (`credentials` + Capped `PgPool`)
- **Status:** `Verified`
- **Recipe File:** [`06_profile_driven_postgres_and_data_source.yaml`](../../cookbook/recipes/10_profiles/06_profile_driven_postgres_and_data_source.yaml)

Demonstrates `protocol: postgres` with `connection: analytics_pg` (`credentials` auth profile + `pool.max_connections: 3`). Includes a deterministic `mock:` response for offline CI execution (`mock_strategy: auto`); pass `mock_strategy: disabled` against a live PostgreSQL instance (and reuse `connection: analytics_pg` inside `data_sources` with `source: database`).

---

### Recipe 10.7: Centralized Secret Redaction (URLs, Forms, XML & Validations)
- **Status:** `Verified`
- **Recipe File:** [`07_secret_redaction_urls_forms_and_validations.yaml`](../../cookbook/recipes/10_profiles/07_secret_redaction_urls_forms_and_validations.yaml)

Proves the centralized redaction gate masks URL query parameters (`api_key`), `Authorization: Bearer` headers, `application/x-www-form-urlencoded` fields (`client_secret`), and XML sensitive tags (`<password>`) as `"[REDACTED]"` in `StepResult` traces while leaving non-sensitive fields (`page=2`, `grant_type=client_credentials`, `<status>ok</status>`) intact.

---

## Guardrails & Common Pitfalls

Verified by `cookbook_chapter_10_profile_guardrails` in [`tests/cookbook_test.rs`](../../tests/cookbook_test.rs):

| Guardrail | Behavior | How to Operate |
|-----------|----------|----------------|
| Unknown Profile Reference | `validate` and `RunManager` abort loudly before launching VUs. | Run `atlasuri validate --profiles ... --env <env> --plan ...` in CI first. |
| Mismatched Key or Partial mTLS | `validate-tls` rejects `KeyMismatch` and cert-without-key configs immediately; expired certs warn (`expired: true`). | Run `atlasuri profiles validate-tls` or click **Validate TLS** in Web UI `/profiles`. |
| Referential Delete Guard | Deleting an auth or TLS profile still used by a connection returns HTTP `409 Conflict` (`profile_in_use`). | Remove dependent connections or pass `--force` (`?force=true` / `force: true`). |
| `[REDACTED]` Update Preservation | Reading a profile masks secrets as `[REDACTED]`; sending `[REDACTED]` or blank on `PUT` retains the encrypted ciphertext. | Supply only new secret values when rotating keys in Web UI or REST `PUT`. |
| Secret Variable Naming | Context keys and parameters containing `password`, `passwd`, `pwd`, `secret`, `token`, `authorization`, `api_key`, `api-key`, `apikey`, `cookie`, `private_key`, `client_key`, `credential`, `connection_string`, `jwt`, or `bearer` are redacted automatically across traces, URLs, forms, XML, SQL, validations, logs, and stored YAML. | Name extracted non-secret test correlation values cleanly (e.g., `assigned_sid` instead of `cookie_sid`). |


### Pool and TLS checks

[The mutual TLS example](../../COOKBOOK.md#mutual-tls-and-credential-isolation) covers gRPC and LDAP.
PostgreSQL keeps different credentials in separate pools.
Dynamic gRPC tokens use `retry_on_401` to refresh once on `UNAUTHENTICATED` before any response messages arrive.


### Recipe 10.8 — Live connection probes

[08_probe_connections.yaml](../../cookbook/recipes/10_profiles/08_probe_connections.yaml) checks the orders and audit services.
The [cookbook procedure](../../COOKBOOK.md#check-live-connections-before-a-run) uses a three-second timeout per target.
The probe uses HEAD. The run uses GET. Both operations use the same profiles.

See [the live Cosmos DB TLS results](../../COOKBOOK.md#live-cosmos-db-tls-validation) for the Cassandra and NoSQL checks.
