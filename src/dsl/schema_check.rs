//! Recursive schema key validation and typo suggestions for Atlasuri eDSL YAML documents.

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
#[hotpath::measure]
pub fn parse_merged_yaml_value(yaml: &str) -> Result<Value> {
    let mut value: Value = serde_yaml::from_str(yaml).with_context(|| "Failed to parse YAML")?;
    value
        .apply_merge()
        .with_context(|| "Failed to resolve YAML merge keys")?;
    Ok(value)
}

/// Parses a `TestPlan` YAML string and returns all unknown schema key diagnostics.
#[hotpath::measure]
pub fn find_unknown_test_plan_keys(yaml: &str) -> Result<Vec<UnknownKeyDiagnostic>> {
    let value = parse_merged_yaml_value(yaml)?;
    Ok(find_unknown_test_plan_keys_in_value(&value))
}

/// Collects unknown schema keys from a pre-parsed `TestPlan` `serde_yaml::Value`.
#[must_use]
#[hotpath::measure]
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

// Ask Serde for each struct's accepted fields. This keeps aliases and renamed keys
// in sync with the AST and preserves recursive, multi-error diagnostics.
struct FieldProbe<'a>(&'a mut Option<&'static [&'static str]>);

impl<'de> serde::Deserializer<'de> for FieldProbe<'_> {
    type Error = serde::de::value::Error;
    fn deserialize_struct<V>(
        self,
        _name: &'static str,
        fields: &'static [&'static str],
        _visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: serde::de::Visitor<'de>,
    {
        *self.0 = Some(fields);
        Err(serde::de::Error::custom("schema field probe"))
    }
    fn deserialize_any<V>(self, _visitor: V) -> Result<V::Value, Self::Error>
    where
        V: serde::de::Visitor<'de>,
    {
        Err(serde::de::Error::custom("expected a struct"))
    }
    serde::forward_to_deserialize_any! { bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char str string bytes byte_buf option unit unit_struct newtype_struct seq tuple tuple_struct map enum identifier ignored_any }
}

fn fields<T: serde::de::DeserializeOwned>() -> &'static [&'static str] {
    let mut result = None;
    let _ = T::deserialize(FieldProbe(&mut result));
    result.expect("schema field probe requires a Serde struct")
}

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
                suggestion: if key_str == "step_timeout"
                    && allowed == fields::<crate::dsl::dsl_parser::Step>()
                {
                    Some("timeout".to_string())
                } else {
                    suggest_closest_key(key_str, allowed)
                },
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
        fields::<crate::dsl::dsl_parser::TestPlan>(),
        out,
        |key, v, child_path, o| match key {
            "config" => validate_config(v, child_path, o),
            "metadata" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::Metadata>(),
                o,
            ),
            "data_sources" => validate_seq(v, child_path, o, |item, p, o| {
                validate_flat_mapping(item, p, fields::<crate::dsl::dsl_parser::DataSource>(), o);
            }),
            "functions" => validate_seq(v, child_path, o, |item, p, o| {
                validate_flat_mapping(item, p, fields::<crate::dsl::dsl_parser::Function>(), o);
            }),
            "scenario" => validate_seq(v, child_path, o, validate_step),
            "validation" => validate_validation_block(v, child_path, o),
            "outputs" => validate_seq(v, child_path, o, |item, p, o| {
                validate_flat_mapping(item, p, fields::<crate::dsl::dsl_parser::Output>(), o);
            }),
            _ => {}
        },
    );
}

fn validate_module_definition(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        fields::<crate::dsl::dsl_parser::ModuleDefinition>(),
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
        fields::<crate::dsl::dsl_parser::Config>(),
        out,
        |key, v, child_path, o| match key {
            "ramp_up" if v.is_mapping() => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::RampUpConfig>(),
                o,
            ),
            "adaptive" => validate_adaptive_config(v, child_path, o),
            "resilience" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::ResilienceConfig>(),
                o,
            ),
            "circuit_breaker" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::CircuitBreakerConfig>(),
                o,
            ),
            "grpc" => validate_grpc_defaults(v, child_path, o),
            "ldap" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::LdapDefaults>(),
                o,
            ),
            "arrow_flight" | "flight_sql" => validate_flight_defaults(v, child_path, o),
            "cosmos" | "cosmos_nosql" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::CosmosDefaults>(),
                o,
            ),
            "solr" | "solrcloud" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::SolrDefaults>(),
                o,
            ),
            "postgres" | "pg" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::PostgresDefaults>(),
                o,
            ),
            "cassandra" | "cql" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::CassandraDefaults>(),
                o,
            ),
            "variables" => {}
            _ => {}
        },
    );
}

fn validate_adaptive_config(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        fields::<crate::dsl::dsl_parser::AdaptiveConfig>(),
        out,
        |key, v, child_path, o| {
            if key == "slo" {
                validate_flat_mapping(
                    v,
                    child_path,
                    fields::<crate::dsl::dsl_parser::AdaptiveSloConfig>(),
                    o,
                );
            }
        },
    );
}

fn validate_flight_defaults(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        fields::<crate::dsl::dsl_parser::FlightDefaults>(),
        out,
        |key, v, child_path, o| {
            if key == "tls" {
                validate_flat_mapping(
                    v,
                    child_path,
                    fields::<crate::dsl::dsl_parser::GrpcTlsConfig>(),
                    o,
                );
            }
        },
    );
}

fn validate_grpc_defaults(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        fields::<crate::dsl::dsl_parser::GrpcDefaults>(),
        out,
        |key, v, child_path, o| {
            if key == "tls" {
                validate_flat_mapping(
                    v,
                    child_path,
                    fields::<crate::dsl::dsl_parser::GrpcTlsConfig>(),
                    o,
                );
            }
        },
    );
}

fn validate_step(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        fields::<crate::dsl::dsl_parser::Step>(),
        out,
        |key, v, child_path, o| match key {
            "observe" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::ObserveConfig>(),
                o,
            ),
            "within" if v.is_mapping() => {
                validate_flat_mapping(
                    v,
                    child_path,
                    fields::<crate::dsl::dsl_parser::WithinStructured>(),
                    o,
                );
            }
            "tls" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::GrpcTlsConfig>(),
                o,
            ),
            "ldap" => validate_ldap_step(v, child_path, o),
            "flight" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::FlightStepConfig>(),
                o,
            ),
            "cosmos" | "cosmos_nosql" => validate_cosmos_step(v, child_path, o),
            "solr" | "solrcloud" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::SolrStepConfig>(),
                o,
            ),
            "postgres" | "pg" => validate_postgres_step(v, child_path, o),
            "cassandra" | "cql" => validate_cassandra_step(v, child_path, o),
            "parallel" => {
                if let Some(branches) = v.as_sequence() {
                    for (b_idx, branch) in branches.iter().enumerate() {
                        let branch_path = format!("{child_path}[{b_idx}]");
                        validate_seq(branch, &branch_path, o, validate_step);
                    }
                }
            }
            "loop" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::LoopConfig>(),
                o,
            ),
            "do" => validate_do_block(v, child_path, o),
            "retry" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::RetryConfig>(),
                o,
            ),
            "delay" if v.is_mapping() => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::DelayStructuredConfig>(),
                o,
            ),
            "poll" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::PollConfig>(),
                o,
            ),
            "track_metric" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::TrackMetric>(),
                o,
            ),
            "transform" => validate_seq(v, child_path, o, |item, p, o| {
                validate_flat_mapping(item, p, fields::<crate::dsl::dsl_parser::Transform>(), o);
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
                fields::<crate::dsl::dsl_parser::InlineStepBody>(),
                out,
                |key, v, child_path, o| match key {
                    "tls" => validate_flat_mapping(
                        v,
                        child_path,
                        fields::<crate::dsl::dsl_parser::GrpcTlsConfig>(),
                        o,
                    ),
                    "ldap" => validate_ldap_step(v, child_path, o),
                    "flight" => validate_flat_mapping(
                        v,
                        child_path,
                        fields::<crate::dsl::dsl_parser::FlightStepConfig>(),
                        o,
                    ),
                    "cosmos" | "cosmos_nosql" => validate_cosmos_step(v, child_path, o),
                    "solr" | "solrcloud" => validate_flat_mapping(
                        v,
                        child_path,
                        fields::<crate::dsl::dsl_parser::SolrStepConfig>(),
                        o,
                    ),
                    "postgres" | "pg" => validate_postgres_step(v, child_path, o),
                    "cassandra" | "cql" => validate_cassandra_step(v, child_path, o),
                    _ => {}
                },
            );
        }
    }
}

fn validate_ldap_step(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        fields::<crate::dsl::dsl_parser::LdapStepConfig>(),
        out,
        |key, v, child_path, o| {
            if key == "modifications" {
                validate_seq(v, child_path, o, |item, p, o| {
                    validate_flat_mapping(
                        item,
                        p,
                        fields::<crate::dsl::dsl_parser::LdapModification>(),
                        o,
                    );
                });
            }
        },
    );
}

fn validate_cassandra_step(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        fields::<crate::dsl::dsl_parser::CassandraStepConfig>(),
        out,
        |key, v, child_path, o| {
            if key == "statements" {
                validate_seq(v, child_path, o, |item, p, o| {
                    validate_flat_mapping(
                        item,
                        p,
                        fields::<crate::dsl::dsl_parser::CassandraStatement>(),
                        o,
                    );
                });
            }
        },
    );
}

fn validate_postgres_step(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        fields::<crate::dsl::dsl_parser::PostgresStepConfig>(),
        out,
        |key, v, child_path, o| {
            if key == "statements" {
                validate_seq(v, child_path, o, |item, p, o| {
                    validate_flat_mapping(
                        item,
                        p,
                        fields::<crate::dsl::dsl_parser::PostgresStatement>(),
                        o,
                    );
                });
            }
        },
    );
}

fn validate_cosmos_step(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        fields::<crate::dsl::dsl_parser::CosmosStepConfig>(),
        out,
        |key, v, child_path, o| match key {
            "patch_operations" => validate_seq(v, child_path, o, |item, p, o| {
                validate_flat_mapping(
                    item,
                    p,
                    fields::<crate::dsl::dsl_parser::CosmosPatchOp>(),
                    o,
                );
            }),
            "batch_operations" => validate_seq(v, child_path, o, |item, p, o| {
                validate_flat_mapping(
                    item,
                    p,
                    fields::<crate::dsl::dsl_parser::CosmosBatchOp>(),
                    o,
                );
            }),
            _ => {}
        },
    );
}

fn validate_validation_block(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        fields::<crate::dsl::dsl_parser::ValidationBlock>(),
        out,
        |key, v, child_path, o| {
            if key == "business_rules" {
                validate_seq(v, child_path, o, |item, p, o| {
                    validate_flat_mapping(
                        item,
                        p,
                        fields::<crate::dsl::dsl_parser::BusinessRule>(),
                        o,
                    );
                });
            }
        },
    );
}

fn validate_mock_config(value: &Value, path: &str, out: &mut Vec<UnknownKeyDiagnostic>) {
    validate_mapping(
        value,
        path,
        fields::<crate::dsl::dsl_parser::MockConfig>(),
        out,
        |key, v, child_path, o| match key {
            "response" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::MockResponse>(),
                o,
            ),
            "responses" => validate_seq(v, child_path, o, |item, p, o| {
                validate_flat_mapping(item, p, fields::<crate::dsl::dsl_parser::MockResponse>(), o);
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
        fields::<crate::dsl::dsl_parser::MockBehavior>(),
        out,
        |key, v, child_path, o| match key {
            "error_response" => validate_flat_mapping(
                v,
                child_path,
                fields::<crate::dsl::dsl_parser::MockResponse>(),
                o,
            ),
            "latency" if v.is_mapping() => {
                validate_flat_mapping(
                    v,
                    child_path,
                    fields::<crate::dsl::dsl_parser::MockLatencyDistribution>(),
                    o,
                );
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
    fn serde_step_fields_do_not_drift_from_schema_checks() {
        use crate::dsl::dsl_parser::{InlineStepBody, Step};
        for key in fields::<Step>() {
            let mut value = serde_yaml::Mapping::new();
            value.insert(Value::String((*key).to_string()), Value::Null);
            let mut diagnostics = Vec::new();
            validate_step(&Value::Mapping(value), "step", &mut diagnostics);
            assert!(diagnostics.is_empty(), "step field {key}: {diagnostics:?}");
        }
        for key in fields::<InlineStepBody>() {
            let mut value = serde_yaml::Mapping::new();
            value.insert(Value::String((*key).to_string()), Value::Null);
            let mut diagnostics = Vec::new();
            validate_do_block(&Value::Mapping(value), "do", &mut diagnostics);
            assert!(
                diagnostics.is_empty(),
                "inline field {key}: {diagnostics:?}"
            );
        }
    }

    #[test]
    fn serde_schema_field_probes_support_all_objects() {
        use crate::dsl::dsl_parser::*;
        macro_rules! check {
            ($($ty:ty),+ $(,)?) => { $(assert!(!fields::<$ty>().is_empty(), stringify!($ty));)+ };
        }
        check!(
            TestPlan,
            Metadata,
            Config,
            CircuitBreakerConfig,
            ResilienceConfig,
            RampUpConfig,
            GrpcDefaults,
            GrpcTlsConfig,
            LdapDefaults,
            DataSource,
            Function,
            ObserveConfig,
            Step,
            InlineStepBody,
            LdapStepConfig,
            LoopConfig,
            RetryConfig,
            DelayStructuredConfig,
            PollConfig,
            WithinStructured,
            TrackMetric,
            Transform,
            ValidationBlock,
            BusinessRule,
            Output,
            MockConfig,
            MockResponse,
            MockBehavior,
            MockLatencyDistribution,
            ModuleDefinition,
        );
    }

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
