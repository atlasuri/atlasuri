use serde_json::{Value, json};
use std::{net::TcpListener, process::Stdio, time::Duration};
use tempfile::tempdir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    time::{sleep, timeout},
};

fn initialize(id: Value) -> Value {
    json!({"jsonrpc":"2.0", "id":id, "method":"initialize", "params":{
        "protocolVersion":"2025-06-18", "capabilities":{}, "clientInfo":{"name":"atlasuri-test", "version":"1"}
    }})
}

#[tokio::test]
async fn stdio_handles_string_ids_and_keeps_stdout_clean() {
    let dir = tempdir().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_atlasuri"))
        .args(["mcp", "--transport", "stdio", "--data-dir"])
        .arg(dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    input
        .write_all(format!("{}\n", initialize(json!("hello"))).as_bytes())
        .await
        .unwrap();
    let line = timeout(Duration::from_secs(20), output.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let result: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(result["id"], "hello");
    assert_eq!(result["result"]["protocolVersion"], "2025-03-26");
    input.write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n{\"jsonrpc\":\"2.0\",\"id\":\"list\",\"method\":\"tools/list\"}\n").await.unwrap();
    let line = timeout(Duration::from_secs(10), output.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let result: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(result["id"], "list");
    assert!(
        result["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "validate_dsl")
    );
}

#[tokio::test]
async fn http_initializes_lists_tools_and_checks_requests() {
    let dir = tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let mut child = Command::new(env!("CARGO_BIN_EXE_atlasuri"))
        .args([
            "mcp",
            "--transport",
            "streamable-http",
            "--host",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--auth-token",
            "integration-test-token",
            "--data-dir",
        ])
        .arg(dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::AUTHORIZATION,
        "Bearer integration-test-token".parse().unwrap(),
    );
    let client = reqwest::Client::builder()
        .default_headers(headers)
        .build()
        .unwrap();
    let url = format!("http://127.0.0.1:{port}/mcp");
    let mut initialized = None;
    for _ in 0..100 {
        if let Ok(response) = client
            .post(&url)
            .json(&initialize(json!("init")))
            .send()
            .await
        {
            initialized = Some(response);
            break;
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("MCP server exited: {status}");
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        reqwest::Client::new()
            .get(&url)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let response = initialized.expect("MCP server did not start");
    assert_eq!(response.status(), 200);
    let response: Value = response.json().await.unwrap();
    assert_eq!(response["id"], "init");
    assert_eq!(response["result"]["protocolVersion"], "2025-03-26");
    let response = client
        .post(&url)
        .json(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 202);
    let response = client
        .post(&url)
        .header("mcp-protocol-version", "2025-03-26")
        .json(&json!({"jsonrpc":"2.0","id":"list","method":"tools/list"}))
        .send()
        .await
        .unwrap();
    let response: Value = response.json().await.unwrap();
    assert_eq!(response["id"], "list");
    assert!(
        response["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "validate_dsl")
    );
    let tool = response["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "validate_dsl")
        .unwrap();
    assert_eq!(tool["inputSchema"]["properties"]["probe"]["default"], false);
    let target = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = target.local_addr().unwrap();
    drop(target);
    let yaml = format!(
        "test: mcp.probe\nconfig: {{mock_strategy: disabled}}\nscenario:\n  - name: closed\n    protocol: http\n    endpoint: http://{addr}/\n"
    );
    let result: Value = client.post(&url).json(&json!({"jsonrpc":"2.0","id":"live","method":"tools/call",
        "params":{"name":"validate_dsl","arguments":{"yaml_content":yaml,"probe":true,"probe_timeout":"1s"}}}))
        .send().await.unwrap().json().await.unwrap();
    let report: Value =
        serde_json::from_str(result["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(report["valid"], false, "{report}");
    assert_eq!(report["probes"][0]["target"], addr.to_string());
    let response = client.post(&url)
        .json(&json!({"jsonrpc":"2.0", "id":"call", "method":"tools/call", "params":{"name":"get_dsl_specification", "arguments":{}}}))
        .send().await.unwrap();
    let response: Value = response.json().await.unwrap();
    assert_eq!(response["id"], "call");
    assert!(
        response["result"]["content"]
            .as_array()
            .is_some_and(|items| !items.is_empty())
    );
    let ping: Value = client
        .post(&url)
        .json(&json!({"jsonrpc":"2.0", "id":"ping", "method":"ping"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ping["result"], json!({}));
    let mut legacy = client
        .get(format!("http://127.0.0.1:{port}/sse"))
        .send()
        .await
        .unwrap();
    assert_eq!(legacy.status(), 200);
    let event = timeout(Duration::from_secs(5), legacy.chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&event).contains("event: endpoint"));
    assert_eq!(client.get(&url).send().await.unwrap().status(), 405);
    assert_eq!(
        client
            .post(&url)
            .header("origin", "http://evil.example")
            .json(&initialize(json!(1)))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        client
            .post(&url)
            .header("mcp-protocol-version", "invalid")
            .json(&initialize(json!(1)))
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
}
