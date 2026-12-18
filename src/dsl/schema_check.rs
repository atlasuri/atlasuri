//! Recursive schema key validation and typo suggestions for Evento eDSL YAML documents.

use anyhow::{Context, Result};
use serde::Serialize;
use serde_yaml::Value;
use std::fmt;

/// Diagnostic describing an unrecognized key in an eDSL YAML document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UnknownKeyDiagnostic {
    pub path: String,
    pub key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suggestion: Option<String>,
}

impl fmt::Display for UnknownKeyDiagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.suggestion {
            Some(s) => write!(
                f,
                "Unknown YAML key '{}' (did you mean '{}'?)",
                self.path, s
            ),
            None => write!(f, "Unknown YAML key '{}'", self.path),
        }
    }
}

/// Parses raw YAML and expands YAML merge keys (`<<: *anchor`) before schema checks.
pub fn parse_merged_yaml_value(yaml: &str) -> Result<Value> {
    let mut value: Value = serde_yaml::from_str(yaml).with_context(|| "Failed to parse YAML")?;
    value
        .apply_merge()
        .with_context(|| "Failed to resolve YAML merge keys")?;
    Ok(value)
}

/// Parses a `TestPlan` YAML string and returns all unknown schema key diagnostics.
pub fn find_unknown_test_plan_keys(yaml: &str) -> Result<Vec<UnknownKeyDiagnostic>> {
    let value = parse_merged_yaml_value(yaml)?;
    Ok(find_unknown_test_plan_keys_in_value(&value))
}

/// Collects unknown schema keys from a pre-parsed `TestPlan` `serde_yaml::Value`.
#[must_use]
pub fn find_unknown_test_plan_keys_in_value(value: &Value) -> Vec<UnknownKeyDiagnostic> {
    let mut out = Vec::new();
    validate_test_plan(value, "", &mut out);
    out
}

/// Parses a `ModuleDefinition` YAML string and returns all unknown schema key diagnostics.
pub fn find_unknown_module_keys(yaml: &str) -> Result<Vec<UnknownKeyDiagnostic>> {
    let value = parse_merged_yaml_value(yaml)?;
    Ok(find_unknown_module_keys_in_value(&value))
}

/// Collects unknown schema keys from a pre-parsed `ModuleDefinition` `serde_yaml::Value`.
#[must_use]
pub fn find_unknown_module_keys_in_value(value: &Value) -> Vec<UnknownKeyDiagnostic> {
    let mut out = Vec::new();
    validate_module_definition(value, "", &mut out);
    out
}

const TEST_PLAN_KEYS: &[&str] = &[
    "test",
    "name",
    "description",
    "imports",
    "config",
    "data_sources",
    "functions",
    "scenario",
    "validation",
    "outputs",
    "metadata",
    "base",
    "extends",
];

const METADATA_KEYS: &[&str] = &["author", "created", "tags"];

const CONFIG_KEYS: &[&str] = &[
    "env",
    "connection",
    "auth_profile",
    "tls_profile",
    "mode",
    "source",
    "speed",
    "cron",
    "duration",
    "iterations",
    "circuit_breaker",
    "virtual_users",
    "ramp_up",
    "timeout",
    "step_timeout",
    "mock_strategy",
    "trace_mode",
    "fail_on_http_error",
    "isolated_client",
    "strict_variables",
    "variables",
    "grpc",
    "ldap",
];

const CIRCUIT_BREAKER_KEYS: &[&str] = &[
    "enabled",
    "window",
    "min_samples",
    "failure_rate_threshold",
    "consecutive_failures",
];

const RAMP_UP_KEYS: &[&str] = &["strategy", "duration", "steps"];

const GRPC_DEFAULTS_KEYS: &[&str] = &[
    "endpoint",
    "proto",
    "proto_includes",
    "descriptor_set",
    "metadata",
    "tls",
];

const GRPC_TLS_KEYS: &[&str] = &["ca_cert", "client_cert", "client_key", "domain_name"];

const LDAP_DEFAULTS_KEYS: &[&str] = &[
    "endpoint",
    "bind_dn",
    "bind_password",
    "base_dn",
    "pool_size",
    "timeout",
    "no_tls_verify",
    "starttls",
];

const DATA_SOURCE_KEYS: &[&str] = &[
    "name",
    "source",
    "generator",
    "connection",
    "query",
    "path",
    "has_header",
    "columns",
    "repeat",
    "sampling",
    "cache",
    "sample_size",
    "max_uses",
    "lease_batch_size",
    "on_exhausted",
    "seed",
    "fields",
];

const FUNCTION_KEYS: &[&str] = &["name", "language", "source"];

const OBSERVE_KEYS: &[&str] = &[
    "partitions",
    "format",
    "match",
    "min_count",
    "max_count",
    "absent",
    "fetch_max_wait",
    "max_scan_records",
    "max_record_bytes",
];
const STEP_KEYS: &[&str] = &[
    "name",
    "description",
    "protocol",
    "endpoint",
    "path",
    "auth_profile",
    "tls_profile",
    "method",
    "headers",
    "params",
    "query_params",
    "body",
    "expected_status",
    "fail_on_http_error",
    "isolated_client",
    "topic",
    "message",
    "mode",
    "observe",
    "expect",
    "within",
    "service",
    "metadata",
    "proto",
    "proto_includes",
    "descriptor_set",
    "tls",
    "ldap",
    "connection",
    "query",
    "async",
    "validate",
    "on_success",
    "on_failure",
    "parallel",
    "loop",
    "do",
    "wait_for",
    "timeout",
    "on_timeout",
    "retry",
    "extract",
    "track_metric",
    "script",
    "runtime",
    "transform",
    "use_module",
    "with",
    "outputs_to",
    "mock",
    "delay",
    "poll",
];

const INLINE_STEP_BODY_KEYS: &[&str] = &[
    "protocol",
    "endpoint",
    "path",
    "connection",
    "auth_profile",
    "tls_profile",
    "method",
    "headers",
    "params",
    "query_params",
    "body",
    "expected_status",
    "fail_on_http_error",
    "isolated_client",
    "service",
    "message",
    "metadata",
    "proto",
    "proto_includes",
    "descriptor_set",
    "tls",
    "ldap",
];

const LDAP_STEP_KEYS: &[&str] = &[
    "operation",
    "base_dn",
    "scope",
    "filter",
    "attributes",
    "user_dn",
    "password",
    "bind_dn",
    "bind_password",
    "dn_attribute",
    "page_size",
    "no_tls_verify",
    "starttls",
];

const LOOP_KEYS: &[&str] = &["count", "over", "from", "continue_on_failure"];
const RETRY_KEYS: &[&str] = &["max_attempts", "backoff", "delay", "retry_on"];
const DELAY_KEYS: &[&str] = &["duration", "min", "max", "jitter"];
const POLL_KEYS: &[&str] = &[
    "interval",
    "within",
    "max_attempts",
    "backoff",
    "max_interval",
    "jitter",
    "until",
];
const WITHIN_STRUCTURED_KEYS: &[&str] = &["duration", "since"];
const TRACK_METRIC_KEYS: &[&str] = &["name", "value", "dimensions"];
const TRANSFORM_KEYS: &[&str] = &["input", "function", "params", "output_to"];
const VALIDATION_BLOCK_KEYS: &[&str] = &["business_rules"];
const BUSINESS_RULE_KEYS: &[&str] = &["name", "threshold", "operator", "actual"];
const OUTPUT_KEYS: &[&str] = &["format", "endpoint", "file", "api_key"];

const MOCK_CONFIG_KEYS: &[&str] = &[
    "response",
    "responses",
    "on_exhausted",
    "behavior",
    "request_schema",
    "response_schema",
];

const MOCK_RESPONSE_KEYS: &[&str] = &[
    "status", "headers", "body", "latency", "delay", "message", "rows",
];

const MOCK_BEHAVIOR_KEYS: &[&str] = &["error_rate", "error_response", "latency", "timeout_rate"];

const MOCK_LATENCY_DIST_KEYS: &[&str] = &["distribution", "mean", "stddev", "min", "max"];

const MODULE_DEFINITION_KEYS: &[&str] = &["module", "inputs", "outputs", "scenario"];

fn join_path(base: &str, key: &str) -> String {
    if base.is_empty() {
        key.to_string()
    } else {
        format!("{base}.{key}")
    }
}

fn non_string_key_label(key: &Value) -> String {
    serde_yaml::to_string(key)
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| format!("{key:?}"))
}

/// Validates a mapping against `allowed` keys, skipping `x-` extensions and delegating known children.
fn validate_mapping<F>(
    value: &Value,
    base_path: &str,
    allowed: &[&str],
    out: &mut Vec<UnknownKeyDiagnostic>,
    mut on_known_child: F,
) where
    F: FnMut(&str, &Value, &str, &mut Vec<UnknownKeyDiagnostic>),
{
    let Some(map) = value.as_mapping() else {
        return;
    };

    for (k, v) in map {
        let Some(key_str) = k.as_str() else {
            let key_label = non_string_key_label(k);
            out.push(UnknownKeyDiagnostic {
                path: join_path(base_path, &key_label),
                key: key_label,
                suggestion: None,
            });
            continue;
        };

        if key_str.starts_with("x-") {
            continue;
        }

        let child_path = join_path(base_path, key_str);
        if allowed.contains(&key_str) {
            on_known_child(key_str, v, &child_path, out);
        } else {
            out.push(UnknownKeyDiagnostic {
                path: child_path,
                key: key_str.to_string(),
                suggestion: suggest_closest_key(key_str, allowed),
            });
        }
    }
}

fn validate_flat_mapping(
    value: &Value,
    path: &str,
    allowed: &[&str],
    out: &mut Vec<UnknownKeyDiagnostic>,
) {
    validate_mapping(value, path, allowed, out, |_, _, _, _| {});
}

fn validate_seq<F>(
    value: &Value,
    path: &str,
    out: &mut Vec<UnknownKeyDiagnostic>,
    mut visit_item: F,
) where
    F: FnMut(&Value, &str, &mut Vec<UnknownKeyDiagnostic>),
{
    if let Some(items) = value.as_sequence() {
        for (idx, item) in items.iter().enumerate() {
            let item_path = format!("{path}[{idx}]");
            visit_item(item, &item_path, out);
        }
    }
}

fn validate_test_plan(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        TEST_PLAN_KEYS,
        out,
        |key, v, child_path, o| match key {
            "config" => validate_config(v, child_path, o),
            "metadata" => validate_flat_mapping(v, child_path, METADATA_KEYS, o),
            "data_sources" => validate_seq(v, child_path, o, |item, p, o| {
                validate_flat_mapping(item, p, DATA_SOURCE_KEYS, o);
            }),
            "functions" => validate_seq(v, child_path, o, |item, p, o| {
                validate_flat_mapping(item, p, FUNCTION_KEYS, o);
            }),
            "scenario" => validate_seq(v, child_path, o, validate_step),
            "validation" => validate_validation_block(v, child_path, o),
            "outputs" => validate_seq(v, child_path, o, |item, p, o| {
                validate_flat_mapping(item, p, OUTPUT_KEYS, o);
            }),
            _ => {}
        },
    );
}

fn validate_module_definition(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        MODULE_DEFINITION_KEYS,
        out,
        |key, v, child_path, o| {
            if key == "scenario" {
                validate_seq(v, child_path, o, validate_step);
            }
        },
    );
}

fn validate_config(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        CONFIG_KEYS,
        out,
        |key, v, child_path, o| match key {
            "ramp_up" if v.is_mapping() => validate_flat_mapping(v, child_path, RAMP_UP_KEYS, o),
            "circuit_breaker" => validate_flat_mapping(v, child_path, CIRCUIT_BREAKER_KEYS, o),
            "grpc" => validate_grpc_defaults(v, child_path, o),
            "ldap" => validate_flat_mapping(v, child_path, LDAP_DEFAULTS_KEYS, o),
            "variables" => {}
            _ => {}
        },
    );
}

fn validate_grpc_defaults(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        GRPC_DEFAULTS_KEYS,
        out,
        |key, v, child_path, o| {
            if key == "tls" {
                validate_flat_mapping(v, child_path, GRPC_TLS_KEYS, o);
            }
        },
    );
}

fn validate_step(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        STEP_KEYS,
        out,
        |key, v, child_path, o| match key {
            "observe" => validate_flat_mapping(v, child_path, OBSERVE_KEYS, o),
            "within" if v.is_mapping() => {
                validate_flat_mapping(v, child_path, WITHIN_STRUCTURED_KEYS, o);
            }
            "tls" => validate_flat_mapping(v, child_path, GRPC_TLS_KEYS, o),
            "ldap" => validate_flat_mapping(v, child_path, LDAP_STEP_KEYS, o),
            "parallel" => {
                if let Some(branches) = v.as_sequence() {
                    for (b_idx, branch) in branches.iter().enumerate() {
                        let branch_path = format!("{child_path}[{b_idx}]");
                        validate_seq(branch, &branch_path, o, validate_step);
                    }
                }
            }
            "loop" => validate_flat_mapping(v, child_path, LOOP_KEYS, o),
            "do" => validate_do_block(v, child_path, o),
            "retry" => validate_flat_mapping(v, child_path, RETRY_KEYS, o),
            "delay" if v.is_mapping() => validate_flat_mapping(v, child_path, DELAY_KEYS, o),
            "poll" => validate_flat_mapping(v, child_path, POLL_KEYS, o),
            "track_metric" => validate_flat_mapping(v, child_path, TRACK_METRIC_KEYS, o),
            "transform" => validate_seq(v, child_path, o, |item, p, o| {
                validate_flat_mapping(item, p, TRANSFORM_KEYS, o);
            }),
            "mock" => validate_mock_config(v, child_path, o),
            _ => {}
        },
    );
}

fn validate_do_block(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    if value.is_sequence() {
        validate_seq(value, path, out, validate_step);
    } else if let Some(map) = value.as_mapping() {
        if map.contains_key(Value::String("name".to_string())) {
            validate_step(value, path, out);
        } else {
            validate_mapping(
                value,
                path,
                INLINE_STEP_BODY_KEYS,
                out,
                |key, v, child_path, o| match key {
                    "tls" => validate_flat_mapping(v, child_path, GRPC_TLS_KEYS, o),
                    "ldap" => validate_flat_mapping(v, child_path, LDAP_STEP_KEYS, o),
                    _ => {}
                },
            );
        }
    }
}

fn validate_validation_block(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        VALIDATION_BLOCK_KEYS,
        out,
        |key, v, child_path, o| {
            if key == "business_rules" {
                validate_seq(v, child_path, o, |item, p, o| {
                    validate_flat_mapping(item, p, BUSINESS_RULE_KEYS, o);
                });
            }
        },
    );
}

fn validate_mock_config(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        MOCK_CONFIG_KEYS,
        out,
        |key, v, child_path, o| match key {
            "response" => validate_flat_mapping(v, child_path, MOCK_RESPONSE_KEYS, o),
            "responses" => validate_seq(v, child_path, o, |item, p, o| {
                validate_flat_mapping(item, p, MOCK_RESPONSE_KEYS, o);
            }),
            "behavior" => validate_mock_behavior(v, child_path, o),
            _ => {}
        },
    );
}

fn validate_mock_behavior(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        MOCK_BEHAVIOR_KEYS,
        out,
        |key, v, child_path, o| match key {
            "error_response" => validate_flat_mapping(v, child_path, MOCK_RESPONSE_KEYS, o),
            "latency" if v.is_mapping() => {
                validate_flat_mapping(v, child_path, MOCK_LATENCY_DIST_KEYS, o);
            }
            _ => {}
        },
    );
}

fn levenshtein(a: &str, b: &str) -> usize {
    let a_chars: Vec<char> = a.chars().collect();
    let b_chars: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b_chars.len()).collect();
    let mut curr = vec![0; b_chars.len() + 1];

    for (i, ac) in a_chars.iter().enumerate() {
        curr[0] = i + 1;
        for (j, bc) in b_chars.iter().enumerate() {
            let cost = usize::from(ac != bc);
            curr[j + 1] = (prev[j + 1] + 1).min(curr[j] + 1).min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut curr);
    }

    prev[b_chars.len()]
}

fn suggest_closest_key(unknown: &str, allowed: &[&str]) -> Option<String> {
    let lower = unknown.to_ascii_lowercase();
    let max_dist = if lower.len() <= 5 {
        2
    } else {
        (lower.len() / 3).clamp(1, 3)
    };

    let mut best: Option<(usize, &str)> = None;
    for &candidate in allowed {
        let dist = levenshtein(&lower, &candidate.to_ascii_lowercase());
        if dist <= max_dist && best.is_none_or(|(best_dist, _)| dist < best_dist) {
            best = Some((dist, candidate));
        }
    }

    best.map(|(_, candidate)| candidate.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_reports_all_unknown_keys_across_nested_sections_with_suggestions() {
        let yaml = r#"
test: orders.typo_check
unknown_root: 123
config:
  virtual_user: 5
  ramp_up:
    strategy: step
    duration: 10s
    stepz: 2
  ldap:
    endpoint: ldap://noop
    timeout_sec: 5
scenario:
  - name: step1
    protocol: https
    endpoint: /api/orders
    headres:
      x-trace: "1"
    retrys:
      max_attempts: 2
    mock:
      response:
        status: 200
        bad_mock_field: true
      behavior:
        latency:
          distribution: uniform
          minimum: 10ms
    parallel:
      - - name: p1
          protocol: script
          script: "1 + 1;"
          bogus_parallel: true
    do:
      protocol: http
      endpoint: /ok
      bad_inline: 42
validation:
  business_rules:
    - name: err_rate
      actual: "0.0"
      threshhold: 0.05
outputs:
  - format: json
    filepath: out.json
"#;
        let diags = find_unknown_test_plan_keys(yaml).unwrap();
        let paths: Vec<&str> = diags.iter().map(|d| d.path.as_str()).collect();

        assert!(paths.contains(&"unknown_root"), "{paths:?}");
        assert!(paths.contains(&"config.virtual_user"), "{paths:?}");
        assert!(paths.contains(&"config.ramp_up.stepz"), "{paths:?}");
        assert!(paths.contains(&"config.ldap.timeout_sec"), "{paths:?}");
        assert!(paths.contains(&"scenario[0].headres"), "{paths:?}");
        assert!(paths.contains(&"scenario[0].retrys"), "{paths:?}");
        assert!(
            paths.contains(&"scenario[0].mock.response.bad_mock_field"),
            "{paths:?}"
        );
        assert!(
            paths.contains(&"scenario[0].mock.behavior.latency.minimum"),
            "{paths:?}"
        );
        assert!(
            paths.contains(&"scenario[0].parallel[0][0].bogus_parallel"),
            "{paths:?}"
        );
        assert!(paths.contains(&"scenario[0].do.bad_inline"), "{paths:?}");
        assert!(
            paths.contains(&"validation.business_rules[0].threshhold"),
            "{paths:?}"
        );
        assert!(paths.contains(&"outputs[0].filepath"), "{paths:?}");

        let find_sug = |p: &str| {
            diags
                .iter()
                .find(|d| d.path == p)
                .and_then(|d| d.suggestion.as_deref())
        };
        assert_eq!(find_sug("config.virtual_user"), Some("virtual_users"));
        assert_eq!(find_sug("config.ramp_up.stepz"), Some("steps"));
        assert_eq!(find_sug("scenario[0].headres"), Some("headers"));
        assert_eq!(find_sug("scenario[0].retrys"), Some("retry"));
        assert_eq!(
            find_sug("validation.business_rules[0].threshhold"),
            Some("threshold")
        );
        assert_eq!(find_sug("unknown_root"), None);
    }

    #[test]
    fn test_allows_x_extensions_anchors_merges_and_arbitrary_user_data_maps() {
        let yaml = r#"
test: orders.user_maps_and_extensions
x-owner: checkout-team
x-common-step: &base_step
  protocol: https
  method: POST
config:
  x-cost-center: cc-42
  virtual_users: 1
  grpc:
    endpoint: http://127.0.0.1:50051
    metadata:
      custom-grpc-header: abc
scenario:
  - <<: *base_step
    name: create_order
    x-jira: PAY-100
    endpoint: /api/orders
    headers:
      X-Arbitrary-Header: "value"
      x-anything: "ok"
    params:
      anyQueryKey: "foo"
    body:
      nestedArbitraryField:
        deepKey: 123
    extract:
      myVar: json.id
    with:
      customArg: true
    mock:
      request_schema:
        type: object
        properties:
          arbitraryProp: { type: string }
      response_schema:
        type: object
      response:
        status: 200
        headers:
          X-Mock-Out: "yes"
        body:
          customOut: true
    track_metric:
      name: orders_total
      value: "1"
      dimensions:
        region: us-east-1
data_sources:
  - name: users
    generator: faker
    fields:
      arbitrary_field_name: email
"#;
        let diags = find_unknown_test_plan_keys(yaml).unwrap();
        assert!(diags.is_empty(), "expected no unknown keys, got {diags:?}");
    }

    #[test]
    fn test_catches_unknown_keys_inside_merged_yaml_anchors_and_modules() {
        let anchored = r#"
test: orders.bad_anchor
x-bad-template: &bad
  protocl: https
scenario:
  - <<: *bad
    name: s1
    endpoint: /ok
"#;
        let diags = find_unknown_test_plan_keys(anchored).unwrap();
        assert_eq!(diags.len(), 1);
        assert_eq!(diags[0].path, "scenario[0].protocl");
        assert_eq!(diags[0].suggestion.as_deref(), Some("protocol"));

        let bad_mod = r#"
module: auth_flow
bad_module_key: true
scenario:
  - name: login
    protocol: http
    endpoint: /login
    methd: POST
"#;
        let mod_diags = find_unknown_module_keys(bad_mod).unwrap();
        assert_eq!(mod_diags.len(), 2);
        assert_eq!(mod_diags[0].path, "bad_module_key");
        assert_eq!(mod_diags[1].path, "scenario[0].methd");
        assert_eq!(mod_diags[1].suggestion.as_deref(), Some("method"));
    }

    #[test]
    fn test_accepts_headerless_csv_iterations_circuit_breaker_and_loop_keys() {
        let valid_yaml = r#"
test: orders.headerless_iterations_valid
config:
  iterations: until_eof
  circuit_breaker:
    enabled: true
    window: 10s
    min_samples: 5
    failure_rate_threshold: 0.5
    consecutive_failures: 3
data_sources:
  - name: users
    source: csv
    path: cookbook/data/users_headerless.csv
    has_header: false
    repeat: once
    columns:
      user_id: 0
      tier: 2
scenario:
  - name: batch_loop
    loop:
      over: item
      from: '["a","b"]'
      continue_on_failure: true
    do:
      - name: send_one
        protocol: http
        endpoint: /ok
"#;
        let diags = find_unknown_test_plan_keys(valid_yaml).unwrap();
        assert!(diags.is_empty(), "expected no unknown keys, got {diags:?}");

        let typo_yaml = r#"
test: orders.headerless_iterations_typos
config:
  iterationz: 3
  circuit_breaker:
    windw: 10s
data_sources:
  - name: users
    source: csv
    path: cookbook/data/users_headerless.csv
    has_headers: false
scenario:
  - name: batch_loop
    loop:
      count: 2
      continue_on_fail: true
    do:
      protocol: http
      endpoint: /ok
"#;
        let typos = find_unknown_test_plan_keys(typo_yaml).unwrap();
        assert!(typos.iter().any(
            |d| d.path == "config.iterationz" && d.suggestion.as_deref() == Some("iterations")
        ));
        assert!(
            typos
                .iter()
                .any(|d| d.path == "config.circuit_breaker.windw"
                    && d.suggestion.as_deref() == Some("window"))
        );
        assert!(typos.iter().any(|d| d.path == "data_sources[0].has_headers"
            && d.suggestion.as_deref() == Some("has_header")));
        assert!(typos.iter().any(|d| {
            d.path == "scenario[0].loop.continue_on_fail"
                && d.suggestion.as_deref() == Some("continue_on_failure")
        }));
    }
}
