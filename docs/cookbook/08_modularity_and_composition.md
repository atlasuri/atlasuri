# Chapter 8 — Modularity & Composition

> **Series:** `atlasuri` eDSL Cookbook\
> **Prerequisites:** `cargo build`, `atlasuri-httpbin` on `:8082`, plus `atlasuri-grpcbin` on `:9000` (for Recipe `8.4`).\
> **Standalone Module Fixture:** [`cookbook/modules/auth_flow.yaml`](../../cookbook/modules/auth_flow.yaml)\
> **Verification Harness:** [`tests/cookbook_test.rs`](../../tests/cookbook_test.rs) (`cookbook_chapter_08_recipes_and_module_contracts`)

---

## Implemented Now vs Planned Runtime Expansion

| Pattern | Engine Status | When to Use |
|---------|---------------|-------------|
| **YAML Anchors (`&anchor`) & Merge Keys (`<<: *anchor`) + `x-*` Extensions** | **Implemented** | DRY headers, retry policies, step templates, and governance metadata within a test file; `schema_check` validates merged keys cleanly. |
| **Shared JSON Config `data_sources` + Standard `metadata`** | **Implemented** | Centralize environment/tenant settings in a shared JSON file ([`single_config.json`](../../cookbook/data/single_config.json)) referenced across multiple suites. |
| **Plan-Level Protocol Profiles (`config.grpc`, `config.ldap`)** | **Implemented** | Share endpoint, proto/descriptor set, TLS certs, base DN, bind credentials, and default metadata across all matching steps. |
| **Rhai Helper Libraries + `loop: { over, from }`** | **Implemented** | Parameterize subflow items dynamically in Rhai functions and invoke one anchored step template per item. |
| **External `imports`, `use_module`, `extends`, `base`** | **Schema-Only (`Planned` runtime)** | Parsed & validated by `TestPlan::from_yaml_str` and `ModuleDefinition::from_yaml_str`, but runtime module inlining/file inheritance is tracked on the roadmap (alongside Backlog #22 named auth/cert profiles). |

---

## Layer 1 — YAML Anchors & Merge Keys (`x-defaults`)

### Recipe 8.1: Sharing Headers & Retry Policies with Overrides
- **Status:** `Verified`
- **Recipe File:** [`01_yaml_anchors_and_merge_keys.yaml`](../../cookbook/recipes/08_modularity_composition/01_yaml_anchors_and_merge_keys.yaml)

Defines `&std_headers` and `&resilient_retry` under top-level `x-defaults` and merges them into two sequential HTTP POST steps via `<<: *std_headers` while overriding `X-Step` (`create` vs `confirm`). Note how `parse_merged_yaml_value` expands YAML aliases before running strict schema checks.

---

## Layer 2 — Reusable Step Templates

### Recipe 8.2: Stamping Out Multiple Lifecycle Steps from `x-step-templates`
- **Status:** `Verified`
- **Recipe File:** [`02_reusable_step_templates_and_overrides.yaml`](../../cookbook/recipes/08_modularity_composition/02_reusable_step_templates_and_overrides.yaml)

Defines one complete `&http_post_template` (`protocol`, `endpoint`, `method`, `headers`, `validate`) and instantiates `create_invoice`, `approve_invoice`, and `archive_invoice` with minimal per-step diff (`name`, `body`, `extract`).

---

## Layer 3 — Shared Config Data Sources & Governance Metadata

### Recipe 8.3: Centralizing Environment Settings Without Duplication
- **Status:** `Verified`
- **Recipe File:** [`03_shared_config_data_source_and_metadata.yaml`](../../cookbook/recipes/08_modularity_composition/03_shared_config_data_source_and_metadata.yaml)

Combines standard `metadata` (`author`, `created`, `tags`), `x-governance` custom keys (`x-owner`, `x-service-tier`, `x-jira`), and a single-row JSON config `data_sources` entry (`single_config.json`) so shared defaults update in one file across every suite.

---

## Layer 4 — Composable Protocol Defaults (`config.grpc` + `config.ldap`)

### Recipe 8.4: Plan-Level Endpoint/Auth/Metadata Defaults + Step Profiles
- **Status:** `Verified`
- **Recipe File:** [`04_composable_protocol_defaults_and_profiles.yaml`](../../cookbook/recipes/08_modularity_composition/04_composable_protocol_defaults_and_profiles.yaml)

Mixes plan-level `config.grpc` (including `authorization` header redaction and shared `.proto`), `config.ldap` (`ldap://noop`), and `x-profiles` YAML step headers across `DummyUnary`, `SpecificError`, and LDAP `ping` steps without repeating connection strings per step.

---

## Layer 5 — Parameterized Rhai Helper Subflows

### Recipe 8.5: Rhai Helper Functions Feeding an Anchored `loop` Template
- **Status:** `Verified`
- **Recipe File:** [`05_rhai_helper_library_and_data_driven_subflows.yaml`](../../cookbook/recipes/08_modularity_composition/05_rhai_helper_library_and_data_driven_subflows.yaml)

Encapsulates record mapping inside a reusable `fn build_dispatch_item(ord)` Rhai helper, generates a typed `dispatch_items` collection from `orders.json`, executes an anchored HTTP POST template inside `loop`, and gates total dispatched subflow executions via `validation.business_rules`.

---

## Standalone Module Schema Reference (`ModuleDefinition`)

[`cookbook/modules/auth_flow.yaml`](../../cookbook/modules/auth_flow.yaml) illustrates the standalone `module:` YAML contract validated by `ModuleDefinition::from_yaml_str` and `find_unknown_module_keys` (supported top-level keys: `module`, `inputs`, `outputs`, `scenario`). Until runtime `use_module` expansion lands, compose reusable flows locally with Recipes `8.1`–`8.5`.
