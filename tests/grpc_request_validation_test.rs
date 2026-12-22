use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::mcp::server::validate_dsl_payload;

#[test]
fn rejects_grpc_body_at_each_scenario_depth() {
    let cases = [
        (
            "null_unary",
            "  - name: null_unary\n    protocol: grpc\n    body: null\n",
        ),
        (
            "null_stream",
            "  - name: null_stream\n    protocol: grpc.server_streaming\n    body: ~\n",
        ),
        (
            "null_inline",
            "  - name: null_inline\n    loop: {count: 1}\n    do:\n      protocol: grpc\n      body:\n",
        ),
        (
            "null_parallel",
            "  - name: outer\n    parallel:\n      - - name: null_parallel\n          protocol: grpc\n          body: null\n",
        ),
        (
            "unary",
            "  - name: unary\n    protocol: grpc\n    body: {id: 1}\n",
        ),
        (
            "stream",
            "  - name: stream\n    protocol: grpc.server_streaming\n    body: {}\n",
        ),
        (
            "both",
            "  - name: both\n    protocol: grpc\n    body: {}\n    message: {}\n",
        ),
        (
            "inner",
            "  - name: outer\n    parallel:\n      - - name: inner\n          protocol: grpc\n          body: {id: 1}\n",
        ),
        (
            "child",
            "  - name: loop\n    loop: {count: 1}\n    do:\n      - name: child\n        protocol: grpc\n        body: {id: 1}\n",
        ),
        (
            "loop_inline",
            "  - name: loop_inline\n    loop: {count: 1}\n    do:\n      protocol: grpc.server_streaming\n      body: {id: 1}\n",
        ),
    ];
    for (name, scenario) in cases {
        let yaml = format!("test: grpc.invalid\nscenario:\n{scenario}");
        let plan = TestPlan::from_yaml_str(&yaml).unwrap();
        let error = Compiler::compile(&plan).unwrap_err().to_string();
        assert!(
            error.contains(name) && error.contains("Did you mean 'message'?"),
            "{error}"
        );
        let globals = atlasuri::profiles::ResolvedVariables::default();
        let resolved = TestPlan::from_yaml_str_with_globals(&yaml, &globals, Some(true)).unwrap();
        assert!(
            Compiler::compile(&resolved)
                .unwrap_err()
                .to_string()
                .contains("Did you mean 'message'?")
        );
        let validation = validate_dsl_payload(&yaml);
        assert_eq!(validation["valid"], false, "{validation}");
        assert!(
            validation["errors"]
                .to_string()
                .contains("Did you mean 'message'?"),
            "{validation}"
        );
    }
}

#[test]
fn accepts_grpc_message_and_http_and_mock_bodies() {
    let yaml = r#"
test: grpc.allowed
scenario:
  - name: unary
    protocol: grpc
    message: {id: 1}
    mock:
      response: {status: 0, body: {id: 1}}
  - name: streaming
    protocol: grpc.server_streaming
    message: {}
  - name: http
    protocol: http
    body: {id: 1}
  - name: http_null
    protocol: http
    body: null
  - name: null_mock_body
    protocol: grpc
    mock:
      response: {status: 0, body: null}
  - name: empty_message
    protocol: grpc
"#;
    let plan = TestPlan::from_yaml_str(yaml).unwrap();
    let execution = Compiler::compile(&plan).unwrap();
    let http_null = execution
        .tasks
        .iter()
        .find(|task| task.step_name == "http_null")
        .unwrap();
    assert!(http_null.step_definition.body.is_none());
    assert_eq!(validate_dsl_payload(yaml)["valid"], true);
}
