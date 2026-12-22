# Chapter 11 — Namespaced Scoped Global Variables (`ProfileKind::Variables`)

> **Runnable Recipes:** [`cookbook/recipes/11_global_variables/`](../../cookbook/recipes/11_global_variables/)\
> **Profiles Reference:** [`cookbook/data/global_variables.profiles.yml`](../../cookbook/data/global_variables.profiles.yml)\
> **Guardrail Fixtures:** [`cookbook/negative_fixtures/06..09`](../../cookbook/negative_fixtures/)\
> **Automated Verification:** [`cookbook_chapter_11_global_variables_execute_and_assert`](../../tests/cookbook_test.rs) & [`cookbook_chapter_11_global_variables_guardrails`](../../tests/cookbook_test.rs)

---

## Why Scoped Global Variables Exist

Environment profiles (`connections`, `auth_profiles`, `tls_profiles`) centralize endpoints and credentials, while tests still need **typed, shared parameters** across environments and squads:

- Numeric VU concurrency (`load_vus`), booleans (`strict_mode`), or floats without losing YAML types
- Dataset paths, region slugs, API path versions (`v2` vs `v3`), and tenant IDs tailored to `dev`, `stage`, or `prod`
- Squad-specific overrides (`payments`, `payments.checkout`) that inherit environment-wide defaults (`*`) without polluting unrelated suites
- Shared encrypted secret tokens (`secret: true`) that are masked at rest/in UI and scrubbed from every telemetry trace

---

## 1. Two-Dimensional Resolution Order (`env` × `test_namespace`)

Every managed variable is keyed by `(env, scope, name)` in Sled (`profile:<env>:variables:<scope_key>:<name>`, where `*` stores under `_global`). When a test with `test: payments.checkout.smoke` runs under `env: dev`, Atlasuri builds candidate scopes from most-specific dotted prefix to `*`:

```text
(dev, payments.checkout.smoke)
  -> (dev, payments.checkout)
  -> (dev, payments)
  -> (dev, *)
  -> (default, payments.checkout.smoke)
  -> (default, payments.checkout)
  -> (default, payments)
  -> (default, *)
```

See Recipe [`01_2d_scope_and_env_fallback.yaml`](../../cookbook/recipes/11_global_variables/01_2d_scope_and_env_fallback.yaml) and [`global_variables.profiles.yml`](../../cookbook/data/global_variables.profiles.yml):
- `region` resolves `"us-dev-1"` from `(dev, *)`.
- `tenant_id` resolves `"dev-checkout-tenant"` from `(dev, payments.checkout)`.
- `api_version` falls back to `(default, *)` and resolves `"v2"`.

In `profiles.yaml`, you can declare variables in three forms:
1. **Shorthand scalar:** `region: "us-east-1"` (infers `string` / `integer` / `float` / `bool`, sets `scope: "*"`, `secret: false`).
2. **Full object:** `{ value: 100, scope: "payments", secret: false, description: "..." }`.
3. **Multi-scope array:** list multiple objects under one variable name to define both `*` and dotted prefix values in one environment section.

---

## 2. Three-Stage Substitution Pipeline

### Stage A — Variable Graph & Secret URI Expansion
Before parameterizing any test plan:
1. Effective variables are gathered via the 2D `(env, test_namespace)` chain.
2. External secret URIs (`${ENV_VAR}` / `env://ENV_VAR`) are resolved via `CompositeSecretResolver`.
3. Variable-to-variable `{{other_var}}` / `{{global.other_var}}` references (such as `header_prefix: "X-{{region}}"`) are expanded with DFS cycle detection and a max nesting depth of `8`.

### Stage B — Cross-Profile Interpolation (`connections` & `auth_profiles`)
When resolving a `connection` or `auth_profile` for `(env, test_namespace)`, Atlasuri interpolates `{{var}}` / `{{global.var}}` **in memory** across non-secret target fields:
- `connections`: `base_url`, `endpoint`, `brokers`, `nodes`, `keyspace`, `topic`, `bind_dn`, `base_dn`, `url`, `host`, `database`, `headers`, `metadata`, and inline `auth`
- `auth_profiles`: `token_url`, `scope`, `audience`, `header`, `query_param`, `prefix`, `client_id`, `username`, `token_prefix`, and `token_endpoint.headers`

Interpolated secrets are never written back to Sled or logged. See [`03_cross_profile_connection_and_auth_interpolation.yaml`](../../cookbook/recipes/11_global_variables/03_cross_profile_connection_and_auth_interpolation.yaml).

### Stage C — Lossless AST Parameterization & Runtime VU Seeding
- **Config & Data Sources (`serde_yaml::Value` AST walk):**
  - Exact standalone scalars (`virtual_users: "{{load_vus}}"`, `strict_variables: "{{strict_mode}}"`) are replaced directly with native `Integer` / `Bool` / `Float` / `String` YAML nodes.
  - Embedded strings (`path: "cookbook/data/{{users_csv_file}}"`) interpolate cleanly into strings.
  - `scenario`, `functions`, and `validation` remain untouched so runtime iteration/extraction expressions evaluate dynamically per VU.
  - See [`02_typed_config_and_data_source_parameterization.yaml`](../../cookbook/recipes/11_global_variables/02_typed_config_and_data_source_parameterization.yaml).
- **Per-Iteration VU Seeding:** Every VU iteration resets cleanly and seeds variables using both `<name>` and `global.<name>`.

---

## 3. Precedence, Local Shadowing & `{{global.var}}`

From highest priority to lowest:

1. **VU runtime mutations** (`extract:`, `context.<var> = ...`, `loop.over`)
2. **Replay / API overrides** (`POST /api/v1/tests/runs/{id}/replay` `variables`)
3. **Plan-level defaults** (`config.variables`)
4. **Profile global variables** (`(env, scope) -> ... -> (default, *)`)

Whenever `<var>` is shadowed locally in `config.variables`, a data source, or a Rhai script, **`{{global.var}}`** (or `${global.var}` / `context["global.var"]`) continues to return the unshadowed profile global value! See [`04_precedence_shadowing_and_explicit_global.yaml`](../../cookbook/recipes/11_global_variables/04_precedence_shadowing_and_explicit_global.yaml).

---

## 4. Secret Variables, Redaction, Replay & Audit Snapshots

When `secret: true` is set on a string variable:
- **At rest:** Value is encrypted via `SecretCipher` (`AES-256-GCM`, `enc:v1:...`) in Sled.
- **API / UI / MCP:** Masked as `"[REDACTED]"` with `has_secret: true`; submitting `""` or `"[REDACTED]"` on `PUT` preserves the existing ciphertext.
- **Wire & Telemetry:** Sent unmasked on live wire requests/headers when referenced, while every `context_before`/`context_after`, `StepRequestTrace`, `StepResponseTrace`, `FailureDetail`, and terminal `RunState::Failed` message scrubs both the key and any literal secret substring occurrences to `"[REDACTED]"`.
- **Audit Snapshots & Replay:** `RunOperationalStats` / `RunSummary` (and the Admin UI **Run Inspector**) store non-secret `resolved_global_variables` plus `secret_variable_names` (never secret values). Persisted `run:<id>:yaml` always retains raw `{{var}}` placeholders so replaying a run against a different `--env` or updated variable resolves fresh values automatically.

See [`05_secret_variables_redaction_and_audit_snapshot.yaml`](../../cookbook/recipes/11_global_variables/05_secret_variables_redaction_and_audit_snapshot.yaml).

> **Tip — Prefer `auth_profiles` for Credentials:** Use `ProfileKind::Auth` (`bearer`, `basic`, `api_key`, `oauth2_client_credentials`, `token_endpoint`) for HTTP/DB credentials so you gain automatic `401` refresh, single-flight token caching, and X.509/mTLS integration. Reserve `secret: true` variables for webhook HMAC keys, signing salts, or tenant secrets injected into custom headers or payloads.

---

## 5. Cautions, Anti-Patterns & Guardrails

| Guardrail | What Fails & Why | Fixture |
|-----------|------------------|---------|
| **No Raw Text Substitution (YAML Injection Safe)** | Values containing `:`, quotes, or newlines stay inside a single `serde_yaml::Value::String` scalar and cannot inject YAML keys into `config` or `scenario`. | Verified in unit & Cookbook guardrail suite |
| **No `config.env` Self-Reference** | `config.env` selects which environment's variables to load; using `{{...}}` inside `config.env` fails pre-run header inspection immediately. | [`06_global_var_env_self_reference.yaml`](../../cookbook/negative_fixtures/06_global_var_env_self_reference.yaml) |
| **Circular & Deep Nesting Guard** | Cycles (`a -> b -> a`) fail loudly on save (within same `(env, scope)`) and at resolution time with exact cycle path; nesting depth > `8` is rejected. | [`07_global_var_cycle_profiles.yaml`](../../cookbook/negative_fixtures/07_global_var_cycle_profiles.yaml) |
| **Pre-Run Type Safety** | Supplying a string variable (`"fast"`) to numeric/boolean `config` fields (`virtual_users`, `strict_variables`, `port`) fails pre-run deserialization loudly. | [`08_global_var_type_mismatch.yaml`](../../cookbook/negative_fixtures/08_global_var_type_mismatch.yaml) |
| **Strict Unresolved Checks** | With `strict_variables: true`, unresolved `{{missing}}` placeholders in `config`, `data_sources`, `connections`, or `scenario` fail pre-dispatch without sending literals on the wire. | [`09_global_var_strict_missing.yaml`](../../cookbook/negative_fixtures/09_global_var_strict_missing.yaml) |
| **Avoid Overusing `*` Scope** | Reserve `*` for truly universal settings (`api_host`, `region`). Put team/service keys under dotted scopes like `payments` or `payments.checkout` to prevent cross-team collisions. | Architectural convention |

### MCP Tools for Environment & Scoped Variables

AI clients and automation scripts can manage variables directly via dedicated MCP tools (or via `list_profiles`/`create_profile`/`update_profile`/`delete_profile` with `kind: "variables"`):
- `list_variables`: list secret-masked variables with optional `env` and `scope` filters.
- `set_variable`: idempotently create or update (`upsert`) a single variable (`name`, `value`, `env`, `scope`, `secret`, `description`).
- `bulk_set_variables`: batch upsert an ordered array of variables (ideal for exporting Postman, Bruno, or HTTPie environments), reporting per-item `results` and `errors`.
- `delete_variable`: delete a variable from `(env, scope, name)`.
