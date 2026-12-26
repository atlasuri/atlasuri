use crate::dsl::schema_check::{find_unknown_test_plan_keys_in_value, parse_merged_yaml_value};
use crate::profiles::ResolvedVariables;
use anyhow::{Context, Result, bail};
use serde_yaml::Value;

/// Lightweight pre-parameterization header inspected before loading environment variables.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct YamlMetaHeader {
    pub env: Option<String>,
    pub test_namespace: Option<String>,
    pub strict_variables: Option<bool>,
}

/// Parses merged YAML metadata (`test`, `config.env`, `config.strict_variables`) and enforces `config.env` guardrails.
pub fn inspect_yaml_header(yaml: &str) -> Result<YamlMetaHeader> {
    let raw = parse_merged_yaml_value(yaml).with_context(|| "Failed to parse YAML test plan")?;
    inspect_yaml_header_value(&raw)
}

fn inspect_yaml_header_value(raw: &Value) -> Result<YamlMetaHeader> {
    let mut header = YamlMetaHeader::default();
    let Some(root) = raw.as_mapping() else {
        return Ok(header);
    };

    header.test_namespace = root
        .get(Value::String("test".to_string()))
        .or_else(|| root.get(Value::String("name".to_string())))
        .and_then(Value::as_str)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    if let Some(cfg) = root
        .get(Value::String("config".to_string()))
        .and_then(Value::as_mapping)
    {
        if let Some(env_val) = cfg.get(Value::String("env".to_string())) {
            let env_str = env_val
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("config.env must be a string"))?;
            if env_str.contains("{{") || env_str.contains("}}") {
                bail!(
                    "config.env cannot contain global variable placeholders ('{{{{...}}}}') because config.env selects the target environment"
                );
            }
            let trimmed = env_str.trim();
            if !trimmed.is_empty() {
                header.env = Some(trimmed.to_string());
            }
        }
        if let Some(strict_val) = cfg
            .get(Value::String("strict_variables".to_string()))
            .and_then(Value::as_bool)
        {
            header.strict_variables = Some(strict_val);
        }
    }

    Ok(header)
}

/// Resolves `{{var}}` and `{{global.var}}` inside the `config` and `data_sources` YAML AST subtrees.
///
/// Never performs raw text replacement; leaves `scenario`, `functions`, `validation`, `outputs`,
/// and `metadata` intact so runtime expressions remain deferred to `VuContext`.
#[hotpath::measure]
pub fn resolve_yaml_globals(
    yaml: &str,
    vars: &ResolvedVariables,
    strict_override: Option<bool>,
) -> Result<Value> {
    let mut raw =
        parse_merged_yaml_value(yaml).with_context(|| "Failed to parse YAML test plan")?;
    let header = inspect_yaml_header_value(&raw)?;

    let unknown = find_unknown_test_plan_keys_in_value(&raw);
    if !unknown.is_empty() {
        let messages: Vec<String> = unknown.iter().map(ToString::to_string).collect();
        bail!("{}", messages.join("; "));
    }

    let mut effective_strict = header.strict_variables.unwrap_or(false);
    if let Some(root) = raw.as_mapping()
        && let Some(cfg) = root
            .get(Value::String("config".to_string()))
            .and_then(Value::as_mapping)
        && let Some(Value::String(raw_strict)) =
            cfg.get(Value::String("strict_variables".to_string()))
        && let Ok(Value::Bool(resolved_bool)) = vars.interpolate_yaml_scalar(
            raw_strict,
            "config.strict_variables",
            strict_override.unwrap_or(false),
        )
    {
        effective_strict = resolved_bool;
    }
    if let Some(ovr) = strict_override {
        effective_strict = ovr;
    }

    if let Some(root) = raw.as_mapping_mut() {
        let config_key = Value::String("config".to_string());
        if let Some(cfg_val) = root.get_mut(&config_key) {
            resolve_config_subtree(cfg_val, "config", vars, effective_strict)?;
        }

        let ds_key = Value::String("data_sources".to_string());
        if let Some(ds_val) = root.get_mut(&ds_key) {
            resolve_subtree_scalars(ds_val, "data_sources", vars, effective_strict)?;
        }
    }

    Ok(raw)
}

fn resolve_config_subtree(
    val: &mut Value,
    path: &str,
    vars: &ResolvedVariables,
    strict: bool,
) -> Result<()> {
    let Some(map) = val.as_mapping_mut() else {
        return resolve_subtree_scalars(val, path, vars, strict);
    };
    for (k, child) in map.iter_mut() {
        let key_name = k.as_str().unwrap_or("");
        if key_name == "env" {
            continue;
        }
        let child_path = format!("{path}.{key_name}");
        resolve_subtree_scalars(child, &child_path, vars, strict)?;
    }
    Ok(())
}

fn resolve_subtree_scalars(
    val: &mut Value,
    path: &str,
    vars: &ResolvedVariables,
    strict: bool,
) -> Result<()> {
    match val {
        Value::String(s) => {
            let replaced = vars
                .interpolate_yaml_scalar(s, path, strict)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            *val = replaced;
        }
        Value::Sequence(items) => {
            for (idx, item) in items.iter_mut().enumerate() {
                let child_path = format!("{path}[{idx}]");
                resolve_subtree_scalars(item, &child_path, vars, strict)?;
            }
        }
        Value::Mapping(map) => {
            for (k, child) in map.iter_mut() {
                let key_label = k.as_str().unwrap_or("<key>");
                let child_path = format!("{path}.{key_label}");
                resolve_subtree_scalars(child, &child_path, vars, strict)?;
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Tagged(_) => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dsl::dsl_parser::TestPlan;
    use crate::profiles::{ResolvedVariable, VariableValue};

    fn make_vars(entries: Vec<(&str, VariableValue)>) -> ResolvedVariables {
        let mut out = ResolvedVariables::default();
        for (name, value) in entries {
            out.non_secret_snapshot
                .insert(name.to_string(), value.to_json_value());
            out.vars.insert(
                name.to_string(),
                ResolvedVariable {
                    name: name.to_string(),
                    value,
                    env: "prod".to_string(),
                    scope: "*".to_string(),
                    secret: false,
                },
            );
        }
        out
    }

    #[test]
    fn test_typed_ast_parameterization_and_scenario_preservation() {
        let yaml = r#"
test: typed-globals
config:
  env: prod
  virtual_users: "{{load_vus}}"
  timeout: "{{req_timeout}}"
  strict_variables: "{{strict_flag}}"
  speed: "{{replay_speed}}"
data_sources:
  - name: users
    source: csv
    path: "data/{{env_file}}.csv"
scenario:
  - name: hit
    protocol: http
    endpoint: "http://example.local/{{endpoint}}"
    method: GET
    headers:
      X-Var: "${$var_name}"
"#;
        let vars = make_vars(vec![
            ("load_vus", VariableValue::Integer(12)),
            ("req_timeout", VariableValue::String("5s".to_string())),
            ("strict_flag", VariableValue::Bool(true)),
            ("replay_speed", VariableValue::Float(2.5)),
            ("env_file", VariableValue::String("prod_users".to_string())),
        ]);

        let plan = TestPlan::from_yaml_str_with_globals(yaml, &vars, None).unwrap();
        let cfg = plan.config.expect("config should exist");
        assert_eq!(cfg.virtual_users, Some(12));
        assert_eq!(cfg.timeout.as_deref(), Some("5s"));
        assert_eq!(cfg.strict_variables, Some(true));
        assert_eq!(cfg.speed, Some(2.5));

        let resolved_ast = resolve_yaml_globals(yaml, &vars, None).unwrap();
        assert_eq!(resolved_ast["config"]["speed"].as_f64(), Some(2.5));
        assert_eq!(
            resolved_ast["data_sources"][0]["path"].as_str(),
            Some("data/prod_users.csv")
        );
        // Scenario remains completely untouched (neither {{endpoint}} nor ${$var_name} rewritten in AST)
        assert_eq!(
            resolved_ast["scenario"][0]["endpoint"].as_str(),
            Some("http://example.local/{{endpoint}}")
        );
        assert_eq!(
            resolved_ast["scenario"][0]["headers"]["X-Var"].as_str(),
            Some("${$var_name}")
        );
    }

    #[test]
    fn test_type_mismatch_and_strict_missing_and_yaml_injection_safety() {
        let bad_type_yaml = r#"
test: bad-type
config:
  env: prod
  virtual_users: "{{load_vus}}"
scenario:
  - name: hit
    protocol: http
    endpoint: "http://example.local"
    method: GET
"#;
        let bad_vars = make_vars(vec![(
            "load_vus",
            VariableValue::String("not-a-number".to_string()),
        )]);
        let err = TestPlan::from_yaml_str_with_globals(bad_type_yaml, &bad_vars, None).unwrap_err();
        let err_msg = format!("{err:#}");
        assert!(
            err_msg.contains("invalid type") && err_msg.contains("u32"),
            "expected type mismatch error for u32, got: {err_msg}"
        );

        // config.env placeholder is always rejected
        let self_ref_yaml = r#"
test: bad-env
config:
  env: "{{target_env}}"
scenario:
  - name: hit
    protocol: http
    endpoint: "http://example.local"
    method: GET
"#;
        let header_err = inspect_yaml_header(self_ref_yaml).unwrap_err();
        assert!(header_err.to_string().contains("config.env"));
        let ast_err =
            resolve_yaml_globals(self_ref_yaml, &ResolvedVariables::default(), None).unwrap_err();
        assert!(ast_err.to_string().contains("config.env"));

        // strict_variables rejects missing placeholder in config or data_sources
        let missing_yaml = r#"
test: missing-strict
config:
  env: prod
  strict_variables: true
  timeout: "{{missing_timeout}}"
scenario:
  - name: hit
    protocol: http
    endpoint: "http://example.local"
    method: GET
"#;
        let missing_err =
            resolve_yaml_globals(missing_yaml, &ResolvedVariables::default(), None).unwrap_err();
        let missing_msg = format!("{missing_err:#}");
        assert!(missing_msg.contains("missing_timeout"), "{missing_msg}");
        assert!(missing_msg.contains("config.timeout"), "{missing_msg}");

        // YAML injection safety: colons, newlines, brackets remain a literal string inside config
        let injection_payload = "5s\n  extra_key: hacked\n  arr: [1, 2]";
        let safe_yaml = r#"
test: yaml-injection-safe
config:
  env: prod
  timeout: "{{raw_note}}"
scenario:
  - name: hit
    protocol: http
    endpoint: "http://example.local"
    method: GET
"#;
        let inj_vars = make_vars(vec![(
            "raw_note",
            VariableValue::String(injection_payload.to_string()),
        )]);
        let resolved_ast = resolve_yaml_globals(safe_yaml, &inj_vars, None).unwrap();
        assert_eq!(
            resolved_ast["config"]["timeout"].as_str(),
            Some(injection_payload)
        );
        assert!(resolved_ast["config"].get("extra_key").is_none());
    }

    #[test]
    fn test_adaptive_config_typed_globals_and_strict_missing() {
        let yaml = r#"
test: adaptive-globals
config:
  env: prod
  strict_variables: true
  virtual_users: "{{max_vus}}"
  adaptive:
    strategy: "{{strategy}}"
    initial_vus: "{{init_vus}}"
    step_vus: "{{step_vus}}"
    min_step_vus: 2
    backoff_factor: "{{backoff}}"
    evaluation_interval: "{{eval_iv}}"
    settle_window: "0s"
    min_window_samples: "{{min_samples}}"
    confirm_breaches: 2
    stop_on_breakpoint: "{{stop_bp}}"
    slo:
      max_p99_ms: "{{p99_cap}}"
      max_error_rate: 0.02
      max_client_cpu: "{{cpu_cap}}"
scenario:
  - name: hit
    protocol: http
    endpoint: "http://example.local"
    method: GET
"#;
        let vars = make_vars(vec![
            ("max_vus", VariableValue::Integer(80)),
            ("strategy", VariableValue::String("breakpoint".to_string())),
            ("init_vus", VariableValue::Integer(10)),
            ("step_vus", VariableValue::Integer(15)),
            ("backoff", VariableValue::Float(0.5)),
            ("eval_iv", VariableValue::String("2s".to_string())),
            ("min_samples", VariableValue::Integer(25)),
            ("stop_bp", VariableValue::Bool(true)),
            ("p99_cap", VariableValue::Float(250.0)),
            ("cpu_cap", VariableValue::Float(0.85)),
        ]);

        let plan = TestPlan::from_yaml_str_with_globals(yaml, &vars, None).unwrap();
        let adaptive = plan
            .config
            .expect("config present")
            .adaptive
            .expect("adaptive present");
        assert_eq!(adaptive.strategy.as_deref(), Some("breakpoint"));
        assert_eq!(adaptive.initial_vus, Some(10));
        assert_eq!(adaptive.step_vus, Some(15));
        assert_eq!(adaptive.backoff_factor, Some(0.5));
        assert_eq!(adaptive.evaluation_interval.as_deref(), Some("2s"));
        assert_eq!(adaptive.min_window_samples, Some(25));
        assert_eq!(adaptive.stop_on_breakpoint, Some(true));
        assert_eq!(adaptive.slo.max_p99_ms, Some(250.0));
        assert_eq!(adaptive.slo.max_client_cpu, Some(0.85));

        let missing_yaml = yaml.replace("\"{{p99_cap}}\"", "\"{{missing_p99}}\"");
        let err = TestPlan::from_yaml_str_with_globals(&missing_yaml, &vars, None).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("missing_p99"), "unexpected error: {msg}");
        assert!(
            msg.contains("config.adaptive.slo.max_p99_ms"),
            "unexpected error: {msg}"
        );
    }
}
