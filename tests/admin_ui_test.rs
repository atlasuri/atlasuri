use actix_web::{App, http::StatusCode, middleware::from_fn, test, web};
use atlasuri::admin::auth::{ServerAuthConfig, server_auth_middleware};
use atlasuri::admin::metrics::{PrometheusMetrics, http_metrics_middleware};
use atlasuri::admin::server::{
    AppState, RunLimiter, SystemMetricSnapshot, SystemStatus, configure_admin_routes,
};
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::storage::SqlStore;
use scraper::{Html, Selector};
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::Arc;
use tempfile::{TempDir, tempdir};
use tokio::sync::RwLock;
use tokio::time::{Duration, sleep};

fn create_mock_state_with_auth(
    max_concurrent_runs: usize,
    max_active_vus: u32,
    auth: ServerAuthConfig,
) -> (web::Data<AppState>, TempDir) {
    let temp = tempdir().unwrap();
    let config = StorageConfig {
        data_dir: temp.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&config).unwrap());
    let profile_store = Arc::new(atlasuri::profiles::SledProfileStore::new(store.clone()).unwrap());
    let testcase_store = Arc::new(atlasuri::testcases::store::SledTestCaseStore::new(
        store.clone(),
    ));

    let state = web::Data::new(AppState {
        status: Arc::new(RwLock::new(SystemStatus {
            atlasuri_core: "Active".to_string(),
            storage_backend: "sqlite".to_string(),
            storage_status: "Green".to_string(),
            cluster_mode: "standalone".to_string(),
            managers_online: 1,
            workers_online: 1,
            sled_store: "Green".to_string(),
            postgres_store: "Disabled (SQLite-only)".to_string(),
            mcp_server: "Green (:8090)".to_string(),
            uptime_seconds: 42,
            version: env!("CARGO_PKG_VERSION").to_string(),
            live_stats_interval: "1m".to_string(),
        })),
        metrics_history: Arc::new(RwLock::new(VecDeque::<SystemMetricSnapshot>::new())),
        feed_store: Arc::new(
            atlasuri::engine::feed_store::FeedStore::from_env(store.data_dir()).unwrap(),
        ),
        store,
        profiles: profile_store,
        testcases: testcase_store,
        limiter: Arc::new(RunLimiter::new(max_concurrent_runs, max_active_vus)),
        auth: Arc::new(auth),
        prometheus: Arc::new(PrometheusMetrics::new()),
        retention_ttl: config.retention_ttl,
        retention_max_runs: config.retention_max_runs,
        distributed_dispatch: false,
        run_runtime: atlasuri::engine::manager::multi_thread_runtime_handle(),
        live_stats_interval: atlasuri::engine::config::LiveStatsInterval::OneMinute,
        live_registry: Arc::new(atlasuri::metrics::LiveRunRegistry::new()),
    });
    (state, temp)
}

fn create_mock_state(
    max_concurrent_runs: usize,
    max_active_vus: u32,
) -> (web::Data<AppState>, TempDir) {
    create_mock_state_with_auth(
        max_concurrent_runs,
        max_active_vus,
        ServerAuthConfig::disabled(),
    )
}

#[actix_web::test]
async fn replay_replaces_only_the_selected_http_body_on_the_wire() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let target = tokio::spawn(async move {
        let mut observed = Vec::new();
        for _ in 0..8 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut header = Vec::new();
            while !header.ends_with(b"\r\n\r\n") {
                header.push(socket.read_u8().await.unwrap());
            }
            let header = String::from_utf8(header).unwrap();
            let size: usize = header
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .unwrap()
                .parse()
                .unwrap();
            let mut body = vec![0; size];
            socket.read_exact(&mut body).await.unwrap();
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK")
                .await
                .unwrap();
            observed.push((header, String::from_utf8(body).unwrap()));
        }
        observed
    });
    let (state, _temp) = create_mock_state(12, 500);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes),
    )
    .await;
    let yaml = format!(
        "test: workflow.replaybody\nconfig: {{mock_strategy: disabled}}\nscenario:\n  - name: first\n    protocol: http\n    endpoint: http://127.0.0.1:{port}/first\n    method: POST\n    body: original\n  - name: second\n    protocol: http\n    endpoint: http://127.0.0.1:{port}/second\n    method: POST\n    body: unchanged\n"
    );
    let source: Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/tests/run")
            .set_json(serde_json::json!({"yaml_content":yaml}))
            .to_request(),
    )
    .await;
    let id = source["run_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{source}"));
    let wait_for_run = |id: String| {
        let state = state.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(8), async {
                loop {
                    if state.store.get_run_state(&id).unwrap().as_deref() == Some("\"Completed\"") {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
        }
    };
    wait_for_run(id.to_owned()).await;
    let uri = format!("/api/v1/tests/runs/{id}/replay");
    for body in [
        serde_json::json!({"format":"json","value":{"item":"A123"}}),
        serde_json::json!({"format":"raw","value":"raw=payload"}),
        serde_json::json!({"format":"json","value":null}),
    ] {
        let replay: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri(&uri)
                .set_json(serde_json::json!({"request_bodies":{"first":body}}))
                .to_request(),
        )
        .await;
        assert_eq!(replay["replayed_from_run_id"], id);
        wait_for_run(replay["run_id"].as_str().unwrap().to_owned()).await;
    }
    let records = target.await.unwrap();
    assert_eq!(
        records
            .iter()
            .map(|(_, body)| body.as_str())
            .collect::<Vec<_>>(),
        [
            "original",
            "unchanged",
            r#"{"item":"A123"}"#,
            "unchanged",
            "raw=payload",
            "unchanged",
            "null",
            "unchanged"
        ]
    );
    assert!(records[2].0.contains("content-type: application/json"));
    let rejected = test::call_service(
        &app,
        test::TestRequest::post()
            .uri(&uri)
            .set_json(
                serde_json::json!({"request_bodies":{"missing":{"format":"raw","value":"test"}}}),
            )
            .to_request(),
    )
    .await;
    assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
}

#[actix_web::test]
async fn replay_per_step_requests_overrides_reach_http_server_and_redact_secrets() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let target = tokio::spawn(async move {
        let mut records = Vec::new();
        for _ in 0..4 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0_u8; 2048];
            let header_end = loop {
                let n = socket.read(&mut chunk).await.unwrap();
                if n == 0 {
                    break buf.len();
                }
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos + 4;
                }
            };
            let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
            let content_len = head
                .lines()
                .find_map(|line| {
                    let (k, v) = line.split_once(':')?;
                    k.eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            while buf.len() < header_end + content_len {
                let n = socket.read(&mut chunk).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            let body =
                String::from_utf8_lossy(&buf[header_end..header_end + content_len]).into_owned();
            records.push((head.to_ascii_lowercase(), body));
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
        }
        records
    });

    let (state, _dir) = create_mock_state(12, 500);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes),
    )
    .await;

    let yaml = format!(
        r#"
test: replay.per_step_overrides
config:
  virtual_users: 1
  iterations: 1
  mock_strategy: disabled
scenario:
  - name: first
    protocol: http
    method: POST
    endpoint: http://127.0.0.1:{port}/first
    params:
      keep: "1"
      drop_me: "old"
    headers:
      accept: text/html
      x-drop: bye
    body: orig-1
  - name: second
    protocol: http
    method: POST
    endpoint: http://127.0.0.1:{port}/second
    headers:
      x-second: stay
    body: orig-2
"#
    );

    let submit: Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/tests/run")
            .set_json(serde_json::json!({ "yaml_content": yaml }))
            .to_request(),
    )
    .await;
    let source_id = submit["run_id"].as_str().unwrap().to_owned();

    let wait_for_run = |id: String| {
        let state = state.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if state.store.get_run_state(&id).unwrap().as_deref() == Some("\"Completed\"") {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
        }
    };
    wait_for_run(source_id.clone()).await;

    let replay_uri = format!("/api/v1/tests/runs/{source_id}/replay");
    let replay: Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::post()
            .uri(&replay_uri)
            .set_json(serde_json::json!({
                "requests": {
                    "first": {
                        "params": { "keep": "2", "added": "yes" },
                        "remove_params": ["drop_me"],
                        "headers": {
                            "accept": "application/json",
                            "authorization": "Bearer super-secret-replay-token"
                        },
                        "remove_headers": ["x-drop"],
                        "body": { "format": "json", "value": { "ok": true } }
                    }
                }
            }))
            .to_request(),
    )
    .await;
    let replay_id = replay["run_id"].as_str().unwrap().to_owned();
    wait_for_run(replay_id.clone()).await;

    let records = target.await.unwrap();
    assert_eq!(records.len(), 4);

    // Replayed "first" step (records[2]) reflects all per-step overrides on the wire
    let (replayed_first_head, replayed_first_body) = &records[2];
    assert!(
        replayed_first_head.contains("keep=2"),
        "{replayed_first_head}"
    );
    assert!(
        replayed_first_head.contains("added=yes"),
        "{replayed_first_head}"
    );
    assert!(
        !replayed_first_head.contains("drop_me="),
        "{replayed_first_head}"
    );
    assert!(
        replayed_first_head.contains("accept: application/json"),
        "{replayed_first_head}"
    );
    assert!(
        replayed_first_head.contains("authorization: bearer super-secret-replay-token"),
        "{replayed_first_head}"
    );
    assert!(
        !replayed_first_head.contains("x-drop:"),
        "{replayed_first_head}"
    );
    assert_eq!(replayed_first_body, r#"{"ok":true}"#);

    // Untouched "second" step (records[3]) remains completely unchanged
    let (replayed_second_head, replayed_second_body) = &records[3];
    assert!(
        replayed_second_head.contains("x-second: stay"),
        "{replayed_second_head}"
    );
    assert_eq!(replayed_second_body, "orig-2");

    // Stored replay plan must redact the secret authorization header
    let stored_run: Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{replay_id}"))
            .to_request(),
    )
    .await;
    let stored_json = stored_run.to_string();
    assert!(
        !stored_json.contains("super-secret-replay-token"),
        "secret token leaked in stored replay plan: {stored_json}"
    );

    // Negative conflict checks fail loudly with 400 Bad Request
    for bad_payload in [
        serde_json::json!({
            "requests": { "first": { "clear_body": true, "body": { "format": "raw", "value": "x" } } }
        }),
        serde_json::json!({
            "requests": { "first": { "clear_auth_profile": true, "auth_profile": "some-auth" } }
        }),
    ] {
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri(&replay_uri)
                .set_json(bad_payload)
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }
}

#[actix_web::test]
async fn managed_case_request_parameters_reach_http_server() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let capture = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buffer = Vec::new();
        while !buffer.ends_with(b"\r\n\r\n") {
            buffer.push(socket.read_u8().await.unwrap());
        }
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK")
            .await
            .unwrap();
        String::from_utf8(buffer).unwrap()
    });
    let (state, _temp) = create_mock_state(10, 500);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;
    let yaml = format!(
        "test: workflow.parameters\nconfig: {{mock_strategy: disabled, strict_variables: true}}\nscenario:\n  - name: lookup\n    protocol: http\n    endpoint: 'http://127.0.0.1:{port}/items/{{{{item}}}}'\n    params: {{size: small}}\n    headers: {{X-Test: initial}}\n"
    );
    let created: Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/testcases")
            .set_json(serde_json::json!({"name":"Inputs","status":"active","yaml_content":yaml}))
            .to_request(),
    )
    .await;
    let id = created["id"]
        .as_str()
        .unwrap_or_else(|| panic!("{created}"));
    let response = test::call_service(
        &app,
        test::TestRequest::post()
            .uri(&format!("/api/v1/testcases/{id}/run"))
            .set_json(
                serde_json::json!({"version":1,"variables":{"item":"A123"},"requests":{"lookup":{
                    "params":{"size":"L & XL"},"headers":{"x-test":"override"}
                }}}),
            )
            .to_request(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let request = tokio::time::timeout(Duration::from_secs(8), capture)
        .await
        .unwrap()
        .unwrap();
    assert!(
        request.starts_with("GET /items/A123?size=L+%26+XL HTTP/1.1"),
        "{request}"
    );
    assert!(request.contains("x-test: override"), "{request}");
}

#[actix_web::test]
async fn delete_environment_protects_default_and_scoped_profiles() {
    let (state, _temp) = create_mock_state(10, 500);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;
    let uri = "/api/v1/environments/temporary";
    let variables = format!("{uri}/variables");
    let response = test::call_service(&app, test::TestRequest::post().uri(&variables)
        .set_json(serde_json::json!({"name":"region","scope":"orders","value":{"type":"string","value":"local"}})).to_request()).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let response =
        test::call_service(&app, test::TestRequest::delete().uri(uri).to_request()).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let report: Value = test::read_body_json(response).await;
    assert_eq!(report["code"], "environment_not_empty");
    assert_eq!(report["environment"]["variable_count"], 1);
    let response = test::call_service(
        &app,
        test::TestRequest::delete()
            .uri(&format!("{variables}/region?scope=orders"))
            .to_request(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    for (url, status) in [
        (uri, StatusCode::NO_CONTENT),
        ("/api/v1/environments/default", StatusCode::CONFLICT),
    ] {
        assert_eq!(
            test::call_service(&app, test::TestRequest::delete().uri(url).to_request())
                .await
                .status(),
            status
        );
    }
    let report: Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/environments")
            .to_request(),
    )
    .await;
    assert!(
        report
            .as_array()
            .unwrap()
            .iter()
            .all(|env| env["name"] != "temporary")
    );
}

#[actix_web::test]
async fn validation_diagnostics_match_mcp_and_rest() {
    let (state, _temp) = create_mock_state(10, 500);
    let backend = atlasuri::mcp::server::McpBackend::Embedded {
        store: state.store.clone(),
        profiles: state.profiles.clone(),
        testcases: state.testcases.clone(),
        limiter: state.limiter.clone(),
        prometheus: None,
    };
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;
    for yaml in [
        "test: bad\nconfig: {virtual_user: 2}\nscenario:\n  - name: s\n    protocol: http\n",
        "test: missing\nconfig: {connection: missing}\nscenario:\n  - name: s\n    protocol: http\n",
        "test: planned\nconfig: {mode: realtime}\nscenario:\n  - name: s\n    protocol: http\n    runtime: python\n",
    ] {
        let req = test::TestRequest::post()
            .uri("/api/v1/tests/validate")
            .set_json(serde_json::json!({"yaml_content": yaml}))
            .to_request();
        let rest: Value = test::read_body_json(test::call_service(&app, req).await).await;
        let args = [("yaml_content".to_string(), Value::String(yaml.to_string()))]
            .into_iter()
            .collect();
        let mcp: Value =
            serde_json::from_str(&backend.handle_tool("validate_dsl", &args).await).unwrap();
        assert_eq!(rest, mcp);
    }
}

#[actix_web::test]
async fn rest_and_remote_mcp_forward_live_validation_options() {
    let (state, _temp) = create_mock_state(10, 500);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = actix_web::HttpServer::new(move || {
        App::new()
            .app_data(state.clone())
            .route(
                "/ready",
                web::head().to(|| async { actix_web::HttpResponse::Ok().finish() }),
            )
            .configure(configure_admin_routes)
    })
    .workers(1)
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    tokio::spawn(server);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let backend = atlasuri::mcp::server::McpBackend::Remote {
        server_url: format!("http://{addr}"),
        client,
    };
    let yaml = format!(
        "test: remote.probe\nconfig: {{mock_strategy: disabled}}\nscenario:\n  - name: service\n    protocol: http\n    endpoint: http://{addr}/ready\n"
    );
    for (duration, valid) in [("1s", true), ("0s", false)] {
        let args = [
            ("yaml_content".to_owned(), Value::String(yaml.clone())),
            ("probe".to_owned(), Value::Bool(true)),
            ("probe_timeout".to_owned(), Value::String(duration.into())),
        ]
        .into_iter()
        .collect();
        let report: Value =
            serde_json::from_str(&backend.handle_tool("validate_dsl", &args).await).unwrap();
        assert_eq!(report["valid"], valid, "{report}");
        if valid {
            assert_eq!(report["probes"][0]["detail"], "HTTP HEAD returned 200");
        }
    }
    handle.stop(false).await;
}

#[actix_web::test]
async fn observe_warning_is_returned_on_validation_and_submission() {
    let (state, _temp) = create_mock_state(10, 500);
    let backend = atlasuri::mcp::server::McpBackend::Embedded {
        store: state.store.clone(),
        profiles: state.profiles.clone(),
        testcases: state.testcases.clone(),
        limiter: state.limiter.clone(),
        prometheus: None,
    };
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;
    let yaml = "test: warning.api\nconfig: {virtual_users: 2, mock_strategy: required}\nscenario:\n  - name: watch\n    protocol: kafka\n    mode: observe\n    topic: orders\n    within: 1s\n";
    let mut run_id = String::new();
    for path in ["/api/v1/tests/validate", "/api/v1/tests/run"] {
        let req = test::TestRequest::post()
            .uri(path)
            .set_json(serde_json::json!({"yaml_content": yaml}))
            .to_request();
        let response = test::call_service(&app, req).await;
        assert!(
            response.status().is_success(),
            "{path}: {}",
            response.status()
        );
        let body: Value = test::read_body_json(response).await;
        assert_eq!(
            body["warnings"][0]["code"], "observe_skipped_in_load_test",
            "{body}"
        );
        assert_eq!(body["warnings"][0]["step"], "watch");
        if path.ends_with("/run") {
            run_id = body["run_id"].as_str().unwrap().to_string();
        }
    }
    let replay = test::TestRequest::post()
        .uri(&format!("/api/v1/tests/runs/{run_id}/replay"))
        .set_json(serde_json::json!({"config": {"virtual_users": 1}}))
        .to_request();
    let response = test::call_service(&app, replay).await;
    assert!(response.status().is_success(), "{}", response.status());
    let replayed: Value = test::read_body_json(response).await;
    let req = test::TestRequest::get()
        .uri(&format!(
            "/api/v1/tests/runs/{}",
            replayed["run_id"].as_str().unwrap()
        ))
        .to_request();
    let body: Value = test::read_body_json(test::call_service(&app, req).await).await;
    assert_eq!(body["plan"]["skip_observe"], false);
    assert!(body["plan"]["warnings"].is_null());
    let args = [("yaml_content".to_string(), Value::String(yaml.to_string()))]
        .into_iter()
        .collect();
    for tool in ["validate_dsl", "run_test"] {
        let body: Value = serde_json::from_str(&backend.handle_tool(tool, &args).await).unwrap();
        assert_eq!(
            body["warnings"][0]["code"], "observe_skipped_in_load_test",
            "{body}"
        );
    }
}

#[actix_web::test]
async fn test_admin_ui_html_components() {
    let (state, _temp) = create_mock_state(10, 500);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let req = test::TestRequest::get().uri("/").to_request();
    let resp = test::call_service(&app, req).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let content_type = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        content_type.contains("text/html"),
        "Expected text/html, got {content_type}"
    );
    let cache_control = resp
        .headers()
        .get("cache-control")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        cache_control.contains("no-cache"),
        "Expected no-cache on index.html, got {cache_control}"
    );

    let body = test::read_body(resp).await;
    let html_str = String::from_utf8(body.to_vec()).expect("Response is not valid UTF-8");
    let document = Html::parse_document(&html_str);

    // Air-gap invariant: zero external CDN scripts or stylesheets
    for forbidden_cdn in ["cdn.jsdelivr.net", "fonts.googleapis.com", "unpkg.com"] {
        assert!(
            !html_str.contains(forbidden_cdn),
            "Admin UI HTML must not reference external CDN {forbidden_cdn}"
        );
    }

    let title_sel = Selector::parse("title").unwrap();
    let title_text = document
        .select(&title_sel)
        .next()
        .map(|el| el.text().collect::<String>())
        .unwrap_or_default();
    assert_eq!(title_text.trim(), "Atlasuri Admin Dashboard");

    let root_sel = Selector::parse("#root").unwrap();
    assert!(
        document.select(&root_sel).next().is_some(),
        "Missing #root mount element in Admin UI HTML"
    );

    let script_sel = Selector::parse("script[type='module'][src]").unwrap();
    let js_src = document
        .select(&script_sel)
        .filter_map(|el| el.value().attr("src"))
        .find(|src| src.starts_with("/assets/"))
        .expect("Missing local /assets/*.js module script")
        .to_string();

    let link_sel = Selector::parse("link[rel='stylesheet'][href]").unwrap();
    let css_href = document
        .select(&link_sel)
        .filter_map(|el| el.value().attr("href"))
        .find(|href| href.starts_with("/assets/"))
        .expect("Missing local /assets/*.css stylesheet")
        .to_string();

    // Verify bundled JS asset serves cleanly with immutable cache header
    let js_req = test::TestRequest::get().uri(&js_src).to_request();
    let js_resp = test::call_service(&app, js_req).await;
    assert_eq!(js_resp.status(), StatusCode::OK);
    let js_ct = js_resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(js_ct.contains("javascript"), "Unexpected JS MIME: {js_ct}");
    let js_cc = js_resp
        .headers()
        .get("cache-control")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        js_cc.contains("immutable"),
        "Expected immutable cache on hashed JS asset, got {js_cc}"
    );

    // Verify bundled CSS asset serves cleanly with immutable cache header
    let css_req = test::TestRequest::get().uri(&css_href).to_request();
    let css_resp = test::call_service(&app, css_req).await;
    assert_eq!(css_resp.status(), StatusCode::OK);
    let css_ct = css_resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(css_ct.contains("text/css"), "Unexpected CSS MIME: {css_ct}");
    let css_cc = css_resp
        .headers()
        .get("cache-control")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        css_cc.contains("immutable"),
        "Expected immutable cache on hashed CSS asset, got {css_cc}"
    );

    // Client-side SPA routes resolve to index.html
    let spa_req = test::TestRequest::get().uri("/runs").to_request();
    let spa_resp = test::call_service(&app, spa_req).await;
    assert_eq!(spa_resp.status(), StatusCode::OK);
    let spa_ct = spa_resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(spa_ct.contains("text/html"));

    // Unknown API paths and missing static assets return 404 (never SPA HTML fallback)
    let bad_api_req = test::TestRequest::get()
        .uri("/api/v1/does-not-exist")
        .to_request();
    let bad_api_resp = test::call_service(&app, bad_api_req).await;
    assert_eq!(bad_api_resp.status(), StatusCode::NOT_FOUND);

    let missing_asset_req = test::TestRequest::get()
        .uri("/assets/nonexistent.js")
        .to_request();
    let missing_asset_resp = test::call_service(&app, missing_asset_req).await;
    assert_eq!(missing_asset_resp.status(), StatusCode::NOT_FOUND);
}

#[actix_web::test]
async fn test_admin_api_status() {
    let (state, _temp) = create_mock_state(10, 500);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let req = test::TestRequest::get().uri("/api/status").to_request();
    let resp = test::call_service(&app, req).await;
    assert!(resp.status().is_success());

    let body = test::read_body(resp).await;
    let json: Value = serde_json::from_slice(&body).expect("Response is not valid JSON");

    assert!(json.get("atlasuri_core").is_some());
    assert!(json.get("storage_backend").is_some());
    assert!(json.get("storage_status").is_some());
    assert!(json.get("sled_store").is_some());
    assert!(json.get("postgres_store").is_some());
    assert!(json.get("mcp_server").is_some());
    assert_eq!(json["version"], env!("CARGO_PKG_VERSION"));
}

#[actix_web::test]
async fn test_admin_api_run_lifecycle_and_cancel() {
    let (state, _temp) = create_mock_state(10, 500);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let yaml = r#"
test: api.lifecycle_check
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: step_ok
    protocol: https
    endpoint: /api/ping
    method: POST
    headers:
      X-Trace-Id: "trace-ui-1"
    body:
      hello: "world"
    mock:
      response:
        status: 200
        headers:
          X-Response-Id: "resp-ui-1"
        body:
          ok: true
    extract:
      pingOk: json.ok
    validate:
      - response.status == 200
      - json.ok == true
"#;

    let submit_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let submit_resp = test::call_service(&app, submit_req).await;
    assert_eq!(submit_resp.status(), StatusCode::ACCEPTED);
    let submit_json: Value = test::read_body_json(submit_resp).await;
    let run_id = submit_json["run_id"].as_str().unwrap().to_string();

    // Poll until completed
    for _ in 0..40 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", run_id))
            .to_request();
        let get_resp = test::call_service(&app, get_req).await;
        assert!(get_resp.status().is_success());
        let get_json: Value = test::read_body_json(get_resp).await;
        if get_json["state"] == "Completed" {
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }

    let summary_req = test::TestRequest::get()
        .uri(&format!("/api/v1/tests/runs/{}/summary", run_id))
        .to_request();
    let summary_resp = test::call_service(&app, summary_req).await;
    assert!(summary_resp.status().is_success());
    let summary: Value = test::read_body_json(summary_resp).await;
    assert_eq!(summary["total_steps"], 1);
    assert_eq!(summary["passed_steps"], 1);
    assert_eq!(summary["failed_steps"], 0);

    let results_req = test::TestRequest::get()
        .uri(&format!("/api/v1/tests/runs/{}/results", run_id))
        .to_request();
    let results_resp = test::call_service(&app, results_req).await;
    assert!(results_resp.status().is_success());
    let results: Value = test::read_body_json(results_resp).await;
    let results_arr = results.as_array().unwrap();
    assert_eq!(results_arr.len(), 1);
    let step_res = &results_arr[0];
    assert_eq!(step_res["request"]["method"], "POST");
    assert_eq!(step_res["request"]["headers"]["X-Trace-Id"], "trace-ui-1");
    assert_eq!(step_res["request"]["body"]["hello"], "world");
    assert_eq!(step_res["response"]["status_code"], 200);
    assert_eq!(
        step_res["response"]["headers"]["X-Response-Id"],
        "resp-ui-1"
    );
    assert_eq!(step_res["response"]["body"]["ok"], true);
    assert_eq!(step_res["context_diff"]["pingOk"]["change"], "added");
    assert_eq!(step_res["context_diff"]["pingOk"]["value"], "true");
    assert_eq!(step_res["validations"].as_array().unwrap().len(), 2);

    let cancel_req = test::TestRequest::delete()
        .uri(&format!("/api/v1/tests/runs/{}", run_id))
        .to_request();
    let cancel_resp = test::call_service(&app, cancel_req).await;
    assert!(cancel_resp.status().is_success());
    let cancel_json: Value = test::read_body_json(cancel_resp).await;
    assert_eq!(cancel_json["status"], "Cancelled");
}

#[actix_web::test]
async fn test_admin_api_returns_429_when_limiter_saturated() {
    let (state, _temp) = create_mock_state(1, 2);
    // Hold the sole permit via limiter directly so the next POST hits 429 deterministically
    let _held = state.limiter.try_acquire(1).unwrap();
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let yaml = r#"
test: api.overloaded
config:
  virtual_users: 1
scenario:
  - name: s1
    protocol: https
    endpoint: /
    mock:
      response:
        status: 200
"#;
    let req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let resp = test::call_service(&app, req).await;
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
}

#[actix_web::test]
async fn test_admin_api_operational_telemetry_and_vu_stats() {
    let (state, _temp) = create_mock_state(10, 500);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let yaml = r#"
test: api.p0_operational_telemetry
config:
  mock_strategy: required
  virtual_users: 2
scenario:
  - name: fast_pass
    protocol: https
    endpoint: /api/ok
    method: GET
    mock:
      response:
        status: 200
        body:
          ok: true
  - name: retry_recover
    protocol: https
    endpoint: /api/flaky
    method: GET
    retry:
      max_attempts: 2
      backoff: constant
      delay: 25ms
    mock:
      responses:
        - status: 503
          body:
            ok: false
        - status: 200
          body:
            ok: true
    validate:
      - response.status == 200
"#;

    let submit_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let submit_resp = test::call_service(&app, submit_req).await;
    assert_eq!(submit_resp.status(), StatusCode::ACCEPTED);
    let submit_json: Value = test::read_body_json(submit_resp).await;
    let run_id = submit_json["run_id"].as_str().unwrap().to_string();

    let mut run_json = Value::Null;
    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", run_id))
            .to_request();
        let get_resp = test::call_service(&app, get_req).await;
        assert!(get_resp.status().is_success());
        let body: Value = test::read_body_json(get_resp).await;
        if body["state"] == "Completed" && body["completed_at"].is_string() {
            run_json = body;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }

    assert_eq!(
        run_json["state"], "Completed",
        "Run did not complete: {run_json}"
    );
    assert!(run_json["started_at"].is_string());
    assert!(run_json["completed_at"].is_string());
    assert!(run_json["elapsed_ms"].as_u64().unwrap() >= 20);
    assert!(run_json["resources"]["samples"].as_u64().unwrap() >= 1);
    assert!(run_json["resources"]["peak_rss_mb"].as_f64().unwrap() > 0.0);

    let vu_stats = run_json["vu_stats"].as_array().unwrap();
    assert_eq!(vu_stats.len(), 2);
    for (idx, vu) in vu_stats.iter().enumerate() {
        assert_eq!(vu["vu_id"].as_u64().unwrap(), idx as u64);
        assert_eq!(vu["state"], "Completed");
        assert_eq!(vu["steps_passed"], 2);
        assert_eq!(vu["steps_failed"], 1);
        assert!(vu["elapsed_ms"].as_u64().unwrap() >= 20);
    }

    let sum_req = test::TestRequest::get()
        .uri(&format!("/api/v1/tests/runs/{}/summary", run_id))
        .to_request();
    let sum_resp = test::call_service(&app, sum_req).await;
    assert!(sum_resp.status().is_success());
    let summary: Value = test::read_body_json(sum_resp).await;
    assert_eq!(summary["total_steps"], 6);
    assert_eq!(summary["passed_steps"], 4);
    assert_eq!(summary["failed_steps"], 2);
    assert_eq!(summary["unrecovered_failures"], 0);
    assert!(summary["started_at"].is_string());
    assert!(summary["completed_at"].is_string());
    assert!(summary["elapsed_ms"].is_u64());
    assert!(summary["throughput_steps_per_sec"].as_f64().unwrap() > 0.0);
    assert!(summary["resources"]["samples"].as_u64().unwrap() >= 1);
    assert_eq!(summary["vu_stats"].as_array().unwrap().len(), 2);
}

#[actix_web::test]
async fn test_admin_api_rejects_unknown_yaml_keys_and_allows_x_extensions() {
    let (state, _temp) = create_mock_state(10, 100);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let typo_yaml = r#"
test: api.unknown_key_typo
config:
  virtual_user: 4
scenario:
  - name: s1
    protocol: https
    endpoint: /api/ok
    mock:
      response:
        status: 200
"#;
    let bad_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": typo_yaml }))
        .to_request();
    let bad_resp = test::call_service(&app, bad_req).await;
    assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);
    let bad_body = String::from_utf8(test::read_body(bad_resp).await.to_vec()).unwrap();
    assert!(bad_body.contains("config.virtual_user"), "{bad_body}");
    assert!(bad_body.contains("virtual_users"), "{bad_body}");

    let ext_yaml = r#"
test: api.x_extension_ok
x-team: platform
config:
  x-tier: smoke
  virtual_users: 1
scenario:
  - name: s1
    x-jira: PLAT-42
    protocol: https
    endpoint: /api/ok
    headers:
      X-Custom-App-Header: "value"
    mock:
      response:
        status: 200
"#;
    let ok_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": ext_yaml }))
        .to_request();
    let ok_resp = test::call_service(&app, ok_req).await;
    assert_eq!(ok_resp.status(), StatusCode::ACCEPTED);
}

#[actix_web::test]
async fn test_admin_api_seeds_and_redacts_initial_vu_variables_from_csv_data_source() {
    let (state, temp_dir) = create_mock_state(10, 100);
    let csv_path = temp_dir.path().join("seed_users.csv");
    std::fs::write(
        &csv_path,
        "id,email,password\n00123,alice@example.com,super_secret_pw\n",
    )
    .unwrap();

    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let yaml = format!(
        r#"
test: api.initial_vu_vars_csv
config:
  mock_strategy: required
  virtual_users: 1
data_sources:
  - name: users
    source: csv
    path: "{}"
scenario:
  - name: call_with_seed
    protocol: https
    endpoint: /api/users
    method: POST
    body:
      userId: "${{$users.id}}"
      email: "${{$users.email}}"
    mock:
      response:
        status: 200
        body:
          ok: true
"#,
        csv_path.display()
    );

    let submit_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let submit_resp = test::call_service(&app, submit_req).await;
    assert_eq!(submit_resp.status(), StatusCode::ACCEPTED);
    let submit_json: Value = test::read_body_json(submit_resp).await;
    let run_id = submit_json["run_id"].as_str().unwrap().to_string();

    let mut run_json = Value::Null;
    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", run_id))
            .to_request();
        let get_resp = test::call_service(&app, get_req).await;
        assert!(get_resp.status().is_success());
        let body: Value = test::read_body_json(get_resp).await;
        if body["state"] == "Completed" {
            run_json = body;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }

    assert_eq!(run_json["state"], "Completed", "{run_json}");
    assert_eq!(run_json["plan"]["data_sources"][0]["name"], "users");

    let res_req = test::TestRequest::get()
        .uri(&format!("/api/v1/tests/runs/{}/results", run_id))
        .to_request();
    let res_resp = test::call_service(&app, res_req).await;
    assert!(res_resp.status().is_success());
    let results_val: Value = test::read_body_json(res_resp).await;
    let results = results_val.as_array().unwrap();
    assert_eq!(results.len(), 1);
    let ctx_before = &results[0]["context_before"];
    assert_eq!(ctx_before["users.id"], "00123");
    assert_eq!(ctx_before["users.email"], "alice@example.com");
    assert_eq!(ctx_before["users.password"], "[REDACTED]");
    let nested_users: Value = serde_json::from_str(ctx_before["users"].as_str().unwrap()).unwrap();
    assert_eq!(nested_users["password"], "[REDACTED]");
    assert_eq!(nested_users["id"], "00123");
}

#[actix_web::test]
async fn test_admin_api_exposes_custom_metrics_and_business_rules_in_summary() {
    let (state, _temp) = create_mock_state(10, 100);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let yaml = r#"
test: api.business_rules_summary
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: charge_card
    protocol: https
    endpoint: /api/charge
    method: POST
    body:
      method: "card"
      amount: 120
    track_metric:
      name: approval_rate
      value: "json.parse(response.body).status == 'approved'"
      dimensions:
        payment_method: request.body.method
    mock:
      response:
        status: 200
        body:
          status: "approved"
    validate:
      - response.status == 200
validation:
  business_rules:
    - name: min_approval
      operator: ">="
      threshold: 0.90
      actual: "${$metrics.approval_rate}"
    - name: zero_error_rate
      actual: "metrics.error_rate == 0.0"
"#;

    let submit_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let submit_resp = test::call_service(&app, submit_req).await;
    assert_eq!(submit_resp.status(), StatusCode::ACCEPTED);
    let submit_json: Value = test::read_body_json(submit_resp).await;
    let run_id = submit_json["run_id"].as_str().unwrap().to_string();

    let mut run_json = Value::Null;
    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", run_id))
            .to_request();
        let get_resp = test::call_service(&app, get_req).await;
        assert!(get_resp.status().is_success());
        let body: Value = test::read_body_json(get_resp).await;
        if body["state"] == "Completed" {
            run_json = body;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(run_json["state"], "Completed", "{run_json}");
    assert_eq!(run_json["business_rules"].as_array().unwrap().len(), 2);

    let sum_req = test::TestRequest::get()
        .uri(&format!("/api/v1/tests/runs/{}/summary", run_id))
        .to_request();
    let sum_resp = test::call_service(&app, sum_req).await;
    assert!(sum_resp.status().is_success());
    let summary: Value = test::read_body_json(sum_resp).await;

    let cm = &summary["custom_metrics"][0];
    assert_eq!(cm["name"], "approval_rate");
    assert_eq!(cm["count"], 1);
    assert_eq!(cm["avg"], 1.0);
    assert_eq!(
        cm["by_dimension"][0]["dimensions"]["payment_method"],
        "card"
    );

    let br = summary["business_rules"].as_array().unwrap();
    assert_eq!(br.len(), 2);
    assert_eq!(br[0]["name"], "min_approval");
    assert_eq!(br[0]["passed"], true);
    assert_eq!(br[1]["name"], "zero_error_rate");
    assert_eq!(br[1]["passed"], true);
}

#[actix_web::test]
async fn test_admin_api_strict_variables_override() {
    let (state, _temp) = create_mock_state(10, 100);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let yaml = r#"
test: api.strict_variables_override
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: call_with_typo
    protocol: https
    endpoint: /api/orders
    headers:
      Authorization: "Bearer ${MISSING_ADMIN_TOKEN}"
    mock:
      response:
        status: 200
        body:
          ok: true
"#;

    // Default (non-strict) allows unresolved placeholder passthrough and completes
    let permissive_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let permissive_resp = test::call_service(&app, permissive_req).await;
    assert_eq!(permissive_resp.status(), StatusCode::ACCEPTED);
    let permissive_json: Value = test::read_body_json(permissive_resp).await;
    let permissive_id = permissive_json["run_id"].as_str().unwrap().to_string();

    let mut permissive_state = Value::Null;
    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", permissive_id))
            .to_request();
        let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
        if body["state"] == "Completed" {
            permissive_state = body["state"].clone();
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(permissive_state, "Completed");

    // Enabling strict_variables on POST /api/v1/tests/run fails the run cleanly
    let strict_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({
            "yaml_content": yaml,
            "strict_variables": true
        }))
        .to_request();
    let strict_resp = test::call_service(&app, strict_req).await;
    assert_eq!(strict_resp.status(), StatusCode::ACCEPTED);
    let strict_json: Value = test::read_body_json(strict_resp).await;
    let strict_id = strict_json["run_id"].as_str().unwrap().to_string();

    let mut strict_state = Value::Null;
    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", strict_id))
            .to_request();
        let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
        if body["state"].is_object() {
            strict_state = body["state"].clone();
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    let failed_msg = strict_state["Failed"].as_str().unwrap_or("");
    assert!(
        failed_msg.contains("Unresolved variable(s) in strict mode"),
        "{strict_state}"
    );
    assert!(failed_msg.contains("MISSING_ADMIN_TOKEN"), "{strict_state}");
}

#[actix_web::test]
async fn test_admin_api_rejects_invalid_compound_validate_expression() {
    let (state, _temp) = create_mock_state(10, 100);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let bad_yaml = r#"
test: api.invalid_validate_regex
config:
  mock_strategy: required
scenario:
  - name: s1
    protocol: https
    endpoint: /api/orders
    mock:
      response:
        status: 200
    validate:
      - '!(json.id =~ "[unclosed")'
"#;

    let req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": bad_yaml }))
        .to_request();
    let resp = test::call_service(&app, req).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let body = String::from_utf8(test::read_body(resp).await.to_vec()).unwrap();
    assert!(body.contains("Compilation failed"), "{body}");
}

#[actix_web::test]
async fn test_admin_api_single_run_replay_with_overrides_lineage_and_redaction() {
    let (state, _temp) = create_mock_state(10, 100);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let yaml = r#"
test: api.replay_flow
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: check_env
    protocol: https
    endpoint: /api/env
    method: POST
    headers:
      X-Env: "${$env_label}"
    body:
      env: "${$env_label}"
    mock:
      response:
        status: 200
        body:
          env: "${$request.body.env}"
    validate:
      - response.status == 200
      - json.env == "${$env_label}"
"#;

    let submit_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let submit_resp = test::call_service(&app, submit_req).await;
    assert_eq!(submit_resp.status(), StatusCode::ACCEPTED);
    let submit_json: Value = test::read_body_json(submit_resp).await;
    let orig_run_id = submit_json["run_id"].as_str().unwrap().to_string();

    let mut orig_run = Value::Null;
    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", orig_run_id))
            .to_request();
        let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
        if body["state"] == "Completed" || body["state"].is_object() {
            orig_run = body;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(orig_run["state"], "Completed", "{orig_run}");
    assert_eq!(orig_run["replayable"], true);

    // Replay with config & variable overrides (including a sensitive key)
    let replay_req = test::TestRequest::post()
        .uri(&format!("/api/v1/tests/runs/{}/replay", orig_run_id))
        .set_json(serde_json::json!({
            "config": {
                "virtual_users": 2,
                "mock_strategy": "required",
                "trace_mode": "full",
                "strict_variables": true
            },
            "variables": {
                "env_label": "replay-staging",
                "api_token": "super_secret_replay_token"
            }
        }))
        .to_request();
    let replay_resp = test::call_service(&app, replay_req).await;
    assert_eq!(replay_resp.status(), StatusCode::ACCEPTED);
    let replay_json: Value = test::read_body_json(replay_resp).await;
    let replay_id = replay_json["run_id"].as_str().unwrap().to_string();
    assert_ne!(replay_id, orig_run_id);
    assert_eq!(replay_json["replayed_from_run_id"], orig_run_id);
    assert_eq!(replay_json["status"], "Submitted");

    let mut replayed_run = Value::Null;
    for _ in 0..80 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", replay_id))
            .to_request();
        let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
        if body["state"] == "Completed" || body["state"].is_object() {
            replayed_run = body;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(replayed_run["state"], "Completed", "{replayed_run}");
    assert_eq!(replayed_run["replayable"], true);
    assert_eq!(replayed_run["replayed_from_run_id"], orig_run_id);
    assert_eq!(
        replayed_run["plan"]["metadata"]["replayed_from_run_id"],
        orig_run_id
    );
    assert_eq!(replayed_run["plan"]["config"]["virtual_users"], 2);
    assert_eq!(replayed_run["plan"]["config"]["strict_variables"], true);
    assert_eq!(
        replayed_run["plan"]["initial_variables"]["env_label"],
        "replay-staging"
    );
    assert_eq!(
        replayed_run["plan"]["initial_variables"]["api_token"],
        "[REDACTED]"
    );

    // Summary propagates lineage and executed steps across 2 VUs
    let sum_req = test::TestRequest::get()
        .uri(&format!("/api/v1/tests/runs/{}/summary", replay_id))
        .to_request();
    let sum_json: Value = test::read_body_json(test::call_service(&app, sum_req).await).await;
    assert_eq!(sum_json["total_steps"], 2);
    assert_eq!(sum_json["passed_steps"], 2);
    assert_eq!(sum_json["replayed_from_run_id"], orig_run_id);

    // Step results confirm env_label applied on request and api_token redacted in context
    let res_req = test::TestRequest::get()
        .uri(&format!("/api/v1/tests/runs/{}/results", replay_id))
        .to_request();
    let results: Value = test::read_body_json(test::call_service(&app, res_req).await).await;
    let arr = results.as_array().unwrap();
    assert_eq!(arr.len(), 2);
    for step in arr {
        assert_eq!(step["request"]["headers"]["X-Env"], "replay-staging");
        assert_eq!(step["context_before"]["env_label"], "replay-staging");
        assert_eq!(step["context_before"]["api_token"], "[REDACTED]");
    }

    // Replayed runs are themselves replayable via the /api/runs/{id}/replay alias with empty body
    let gen2_req = test::TestRequest::post()
        .uri(&format!("/api/runs/{}/replay", replay_id))
        .to_request();
    let gen2_resp = test::call_service(&app, gen2_req).await;
    assert_eq!(gen2_resp.status(), StatusCode::ACCEPTED);
    let gen2_json: Value = test::read_body_json(gen2_resp).await;
    let gen2_id = gen2_json["run_id"].as_str().unwrap().to_string();
    assert_eq!(gen2_json["replayed_from_run_id"], replay_id);

    let mut gen2_state = Value::Null;
    for _ in 0..80 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", gen2_id))
            .to_request();
        let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
        if body["state"] == "Completed" || body["state"].is_object() {
            gen2_state = body["state"].clone();
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(gen2_state, "Completed");
}

#[actix_web::test]
async fn test_admin_api_replay_failure_states_missing_legacy_invalid_and_limiter() {
    let (state, _temp) = create_mock_state(2, 100);
    // Seed a legacy run directly without calling store_run_yaml
    let legacy_plan = serde_json::json!({
        "run_id": "legacy-run-1",
        "namespace": "legacy/smoke",
        "config": {
            "virtual_users": 1,
            "timeout_ms": 60000,
            "step_timeout_ms": 10000,
            "mock_strategy": "required",
            "trace_mode": "full",
            "fail_on_http_error": true,
            "strict_variables": false
        },
        "tasks": [],
        "metadata": {
            "submitted_at": "2026-12-04T00:00:00Z"
        }
    });
    state
        .store
        .store_run("legacy-run-1", &legacy_plan.to_string())
        .unwrap();
    state
        .store
        .set_run_state("legacy-run-1", "\"Completed\"")
        .unwrap();

    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes),
    )
    .await;

    // 1. Missing run_id -> 404
    let missing_req = test::TestRequest::post()
        .uri("/api/v1/tests/runs/does-not-exist/replay")
        .to_request();
    let missing_resp = test::call_service(&app, missing_req).await;
    assert_eq!(missing_resp.status(), StatusCode::NOT_FOUND);
    let missing_json: Value = test::read_body_json(missing_resp).await;
    assert_eq!(missing_json["code"], "run_not_found");

    // 2. Legacy run without persisted YAML -> replayable: false & 422
    let get_legacy_req = test::TestRequest::get()
        .uri("/api/v1/tests/runs/legacy-run-1")
        .to_request();
    let get_legacy_json: Value =
        test::read_body_json(test::call_service(&app, get_legacy_req).await).await;
    assert_eq!(get_legacy_json["replayable"], false);

    let legacy_replay_req = test::TestRequest::post()
        .uri("/api/runs/legacy-run-1/replay")
        .to_request();
    let legacy_replay_resp = test::call_service(&app, legacy_replay_req).await;
    assert_eq!(
        legacy_replay_resp.status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    let legacy_replay_json: Value = test::read_body_json(legacy_replay_resp).await;
    assert_eq!(legacy_replay_json["code"], "missing_persisted_yaml");

    // Submit a valid replayable run for override and limiter checks
    let yaml = r#"
test: api.replay_errors
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: ok
    protocol: https
    endpoint: /api/ok
    mock:
      response:
        status: 200
"#;
    let sub_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let sub_json: Value = test::read_body_json(test::call_service(&app, sub_req).await).await;
    let valid_id = sub_json["run_id"].as_str().unwrap().to_string();

    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", valid_id))
            .to_request();
        let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
        if body["state"] == "Completed" {
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }

    // 3. Invalid config overrides -> 400
    for bad_cfg in [
        serde_json::json!({ "config": { "virtual_users": 0 } }),
        serde_json::json!({ "config": { "mock_strategy": "bogus" } }),
        serde_json::json!({ "config": { "trace_mode": "bogus" } }),
    ] {
        let bad_req = test::TestRequest::post()
            .uri(&format!("/api/v1/tests/runs/{}/replay", valid_id))
            .set_json(bad_cfg)
            .to_request();
        let bad_resp = test::call_service(&app, bad_req).await;
        assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);
        let bad_json: Value = test::read_body_json(bad_resp).await;
        assert_eq!(bad_json["code"], "invalid_override");
    }

    // 4. Saturated RunLimiter -> 429 Too Many Requests
    let _p1 = state.limiter.try_acquire(1).unwrap();
    let _p2 = state.limiter.try_acquire(1).unwrap();
    let sat_req = test::TestRequest::post()
        .uri(&format!("/api/v1/tests/runs/{}/replay", valid_id))
        .to_request();
    let sat_resp = test::call_service(&app, sat_req).await;
    assert_eq!(sat_resp.status(), StatusCode::TOO_MANY_REQUESTS);
    let sat_json: Value = test::read_body_json(sat_resp).await;
    assert_eq!(sat_json["code"], "concurrency_limit_exceeded");
    assert_eq!(sat_json["active_runs"], 2);
    assert_eq!(sat_json["max_concurrent_runs"], 2);
}

#[actix_web::test]
async fn test_admin_api_batch_replay_success_partial_failure_and_limiter() {
    let (state, _temp) = create_mock_state(3, 100);
    // Seed a legacy run without persisted YAML
    let legacy_plan = serde_json::json!({
        "run_id": "legacy-batch-1",
        "namespace": "legacy/batch",
        "config": {
            "virtual_users": 1,
            "timeout_ms": 60000,
            "step_timeout_ms": 10000,
            "mock_strategy": "required",
            "trace_mode": "full",
            "fail_on_http_error": true,
            "strict_variables": false
        },
        "tasks": [],
        "metadata": { "submitted_at": "2026-12-04T00:00:00Z" }
    });
    state
        .store
        .store_run("legacy-batch-1", &legacy_plan.to_string())
        .unwrap();
    state
        .store
        .set_run_state("legacy-batch-1", "\"Completed\"")
        .unwrap();

    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes),
    )
    .await;

    let yaml = r#"
test: api.batch_replay
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: step_a
    protocol: https
    endpoint: /api/a
    mock:
      response:
        status: 200
"#;
    let mut seed_ids = Vec::new();
    for _ in 0..2 {
        let req = test::TestRequest::post()
            .uri("/api/v1/tests/run")
            .set_json(serde_json::json!({ "yaml_content": yaml }))
            .to_request();
        let json: Value = test::read_body_json(test::call_service(&app, req).await).await;
        seed_ids.push(json["run_id"].as_str().unwrap().to_string());
    }
    for id in &seed_ids {
        for _ in 0..60 {
            let get_req = test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{}", id))
                .to_request();
            let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
            if body["state"] == "Completed" {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    }

    // 1. Empty batch -> 400
    let empty_req = test::TestRequest::post()
        .uri("/api/runs/replay")
        .set_json(serde_json::json!({ "run_ids": [] }))
        .to_request();
    let empty_resp = test::call_service(&app, empty_req).await;
    assert_eq!(empty_resp.status(), StatusCode::BAD_REQUEST);

    // 2. All-succeed batch via /api/runs/replay -> 202 Accepted
    let ok_batch_req = test::TestRequest::post()
        .uri("/api/runs/replay")
        .set_json(serde_json::json!({
            "run_ids": seed_ids,
            "config": { "trace_mode": "full" }
        }))
        .to_request();
    let ok_batch_resp = test::call_service(&app, ok_batch_req).await;
    assert_eq!(ok_batch_resp.status(), StatusCode::ACCEPTED);
    let ok_batch_json: Value = test::read_body_json(ok_batch_resp).await;
    assert_eq!(ok_batch_json["total"], 2);
    assert_eq!(ok_batch_json["succeeded"], 2);
    assert_eq!(ok_batch_json["failed"], 0);

    for item in ok_batch_json["results"].as_array().unwrap() {
        let child_id = item["run_id"].as_str().unwrap();
        for _ in 0..60 {
            let get_req = test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{}", child_id))
                .to_request();
            let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
            if body["state"] == "Completed" {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    }

    // 3. Partial-failure batch -> 207 Multi-Status with per-run details
    let partial_req = test::TestRequest::post()
        .uri("/api/v1/tests/runs/replay")
        .set_json(serde_json::json!({
            "run_ids": [seed_ids[0], "missing-batch-id", "legacy-batch-1"]
        }))
        .to_request();
    let partial_resp = test::call_service(&app, partial_req).await;
    assert_eq!(partial_resp.status(), StatusCode::MULTI_STATUS);
    let partial_json: Value = test::read_body_json(partial_resp).await;
    assert_eq!(partial_json["total"], 3);
    assert_eq!(partial_json["succeeded"], 1);
    assert_eq!(partial_json["failed"], 2);
    let items = partial_json["results"].as_array().unwrap();
    assert_eq!(items[0]["http_status"], 202);
    assert_eq!(items[0]["replayed_from_run_id"], seed_ids[0]);
    assert_eq!(items[1]["http_status"], 404);
    assert_eq!(items[1]["code"], "run_not_found");
    assert_eq!(items[2]["http_status"], 422);
    assert_eq!(items[2]["code"], "missing_persisted_yaml");

    // Wait for item[0] to complete before saturating limiter
    let partial_ok_id = items[0]["run_id"].as_str().unwrap();
    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", partial_ok_id))
            .to_request();
        let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
        if body["state"] == "Completed" {
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }

    // 4. Saturated limiter across entire batch -> 429 Too Many Requests
    for _ in 0..40 {
        if state
            .limiter
            .active_runs
            .load(std::sync::atomic::Ordering::SeqCst)
            == 0
        {
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
    let _p1 = state.limiter.try_acquire(1).unwrap();
    let _p2 = state.limiter.try_acquire(1).unwrap();
    let _p3 = state.limiter.try_acquire(1).unwrap();
    let sat_batch_req = test::TestRequest::post()
        .uri("/api/v1/tests/runs/replay")
        .set_json(serde_json::json!({ "run_ids": seed_ids }))
        .to_request();
    let sat_batch_resp = test::call_service(&app, sat_batch_req).await;
    assert_eq!(sat_batch_resp.status(), StatusCode::TOO_MANY_REQUESTS);
    let sat_batch_json: Value = test::read_body_json(sat_batch_resp).await;
    assert_eq!(sat_batch_json["succeeded"], 0);
    assert_eq!(sat_batch_json["failed"], 2);
    assert_eq!(
        sat_batch_json["results"][0]["code"],
        "concurrency_limit_exceeded"
    );
}

#[actix_web::test]
async fn test_admin_api_and_mcp_profiles_crud_conflict_validate_tls_and_env_replay() {
    use atlasuri::mcp::server::McpBackend;
    use std::collections::HashMap;
    use std::process::Command;

    let (state, _temp) = create_mock_state(10, 100);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes),
    )
    .await;

    // Generate ephemeral X.509 v3 cert/key pair in tempdir for validate-tls endpoint
    let pki_dir = tempdir().unwrap();
    let p = pki_dir.path();
    let run_ssl = |args: &[&str]| {
        let out = Command::new("openssl")
            .args(args)
            .current_dir(p)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "openssl failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_ssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "10",
        "-subj",
        "/CN=Admin API Test CA",
        "-keyout",
        "ca.key",
        "-out",
        "ca.crt",
    ]);
    let ca_pem = std::fs::read_to_string(p.join("ca.crt")).unwrap();

    // 1. Validate TLS endpoint (valid + invalid)
    let val_ok_req = test::TestRequest::post()
        .uri("/api/v1/profiles/validate-tls")
        .set_json(serde_json::json!({ "ca_cert_pem": ca_pem }))
        .to_request();
    let val_ok_resp = test::call_service(&app, val_ok_req).await;
    assert_eq!(val_ok_resp.status(), StatusCode::OK);
    let val_ok_json: Value = test::read_body_json(val_ok_resp).await;
    assert_eq!(val_ok_json["valid"], true);
    assert!(
        val_ok_json["metadata"]["subject"]
            .as_str()
            .unwrap()
            .contains("Admin API Test CA")
    );

    let val_bad_req = test::TestRequest::post()
        .uri("/api/v1/profiles/validate-tls")
        .set_json(serde_json::json!({ "ca_cert_pem": "bad-pem" }))
        .to_request();
    let val_bad_resp = test::call_service(&app, val_bad_req).await;
    assert_eq!(val_bad_resp.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // 2. Create auth + tls + connection in `dev`, verify secret masking and PUT preservation
    let create_auth = test::TestRequest::post()
        .uri("/api/v1/environments/dev/auth")
        .set_json(serde_json::json!({
            "name": "dev_bearer",
            "type": "bearer",
            "token": "secret-token-xyz"
        }))
        .to_request();
    let resp = test::call_service(&app, create_auth).await;
    assert_eq!(resp.status(), StatusCode::CREATED);
    let auth_view: Value = test::read_body_json(resp).await;
    assert_eq!(auth_view["token"], "[REDACTED]");
    assert_eq!(auth_view["has_secret"], true);

    let update_auth = test::TestRequest::put()
        .uri("/api/v1/environments/dev/auth/dev_bearer")
        .set_json(serde_json::json!({
            "type": "bearer",
            "token": "[REDACTED]"
        }))
        .to_request();
    let upd_resp = test::call_service(&app, update_auth).await;
    assert_eq!(upd_resp.status(), StatusCode::OK);
    let upd_json: Value = test::read_body_json(upd_resp).await;
    assert_eq!(upd_json["version"], 2);
    // Secret was preserved in Sled
    let decrypted = state
        .profiles
        .get_auth_decrypted("dev", "dev_bearer")
        .unwrap();
    assert_eq!(
        decrypted.spec,
        atlasuri::profiles::AuthProfile::Bearer {
            token: "secret-token-xyz".to_string()
        }
    );

    // Create connection referencing dev_bearer
    let create_conn = test::TestRequest::post()
        .uri("/api/v1/environments/dev/connections")
        .set_json(serde_json::json!({
            "name": "orders_svc",
            "protocol": "http",
            "base_url": "http://127.0.0.1:9999",
            "auth_profile": "dev_bearer"
        }))
        .to_request();
    assert_eq!(
        test::call_service(&app, create_conn).await.status(),
        StatusCode::CREATED
    );

    // 3. Delete guard returns 409 Conflict unless ?force=true
    let del_conflict = test::TestRequest::delete()
        .uri("/api/v1/environments/dev/auth/dev_bearer")
        .to_request();
    let conflict_resp = test::call_service(&app, del_conflict).await;
    assert_eq!(conflict_resp.status(), StatusCode::CONFLICT);
    let conflict_json: Value = test::read_body_json(conflict_resp).await;
    assert_eq!(conflict_json["code"], "profile_in_use");
    assert_eq!(
        conflict_json["referencing_connections"][0],
        "dev/orders_svc"
    );

    // 4. List environments shows counts
    let envs_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/environments")
            .to_request(),
    )
    .await;
    assert_eq!(envs_resp.status(), StatusCode::OK);
    let envs: Vec<Value> = test::read_body_json(envs_resp).await;
    assert!(
        envs.iter()
            .any(|e| e["name"] == "dev" && e["auth_count"] == 1 && e["connection_count"] == 1)
    );

    // 5. Submit run with unknown env fails loudly (422)
    let bad_run_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({
            "yaml_content": "test: api.env_check\nconfig:\n  connection: orders_svc\n  mock_strategy: required\nscenario:\n  - name: s1\n    protocol: https\n    path: /ok\n    mock:\n      response:\n        status: 200\n",
            "env": "missing_env"
        }))
        .to_request();
    assert_eq!(
        test::call_service(&app, bad_run_req).await.status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );

    // 6. Submit run with env="dev", then replay with config.env="stage" (after creating stage profile)
    let ok_run_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({
            "yaml_content": "test: api.env_check\nconfig:\n  connection: orders_svc\n  mock_strategy: required\nscenario:\n  - name: s1\n    protocol: https\n    path: /ok\n    mock:\n      response:\n        status: 200\n",
            "env": "dev"
        }))
        .to_request();
    let ok_run_resp = test::call_service(&app, ok_run_req).await;
    assert_eq!(ok_run_resp.status(), StatusCode::ACCEPTED);
    let ok_run_json: Value = test::read_body_json(ok_run_resp).await;
    let dev_run_id = ok_run_json["run_id"].as_str().unwrap().to_string();

    for _ in 0..40 {
        let get_r = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{dev_run_id}"))
                .to_request(),
        )
        .await;
        let body: Value = test::read_body_json(get_r).await;
        if body["state"] == "Completed" {
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }

    // Create stage connection via MCP tool and replay into `stage`
    let backend = McpBackend::Embedded {
        store: state.store.clone(),
        profiles: state.profiles.clone(),
        testcases: state.testcases.clone(),
        limiter: state.limiter.clone(),
        prometheus: Some(state.prometheus.clone()),
    };
    let mcp_create: HashMap<String, Value> = [
        ("env".to_string(), Value::String("stage".to_string())),
        ("kind".to_string(), Value::String("connections".to_string())),
        ("name".to_string(), Value::String("orders_svc".to_string())),
        (
            "config".to_string(),
            serde_json::json!({
                "protocol": "http",
                "base_url": "http://127.0.0.1:8888"
            }),
        ),
    ]
    .into_iter()
    .collect();
    let mcp_created: Value =
        serde_json::from_str(&backend.handle_tool("create_profile", &mcp_create).await).unwrap();
    assert_eq!(mcp_created["env"], "stage");

    // Replaying with "Keep original" (no config.env) preserves source run's `dev` env
    let keep_replay_req = test::TestRequest::post()
        .uri(&format!("/api/v1/tests/runs/{dev_run_id}/replay"))
        .set_json(serde_json::json!({}))
        .to_request();
    let keep_replay_resp = test::call_service(&app, keep_replay_req).await;
    assert_eq!(keep_replay_resp.status(), StatusCode::ACCEPTED);
    let keep_replay_json: Value = test::read_body_json(keep_replay_resp).await;
    let keep_run_id = replay_resp_id(&keep_replay_json);
    let keep_get: Value = test::read_body_json(
        test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{keep_run_id}"))
                .to_request(),
        )
        .await,
    )
    .await;
    assert_eq!(keep_get["plan"]["config"]["env"], "dev");

    // Batch replay with "Keep original" also preserves `dev` env
    let batch_keep_req = test::TestRequest::post()
        .uri("/api/v1/tests/runs/replay")
        .set_json(serde_json::json!({ "run_ids": [dev_run_id] }))
        .to_request();
    let batch_keep_resp = test::call_service(&app, batch_keep_req).await;
    assert_eq!(batch_keep_resp.status(), StatusCode::ACCEPTED);
    let batch_keep_json: Value = test::read_body_json(batch_keep_resp).await;
    assert_eq!(batch_keep_json["succeeded"], 1);

    let replay_req = test::TestRequest::post()
        .uri(&format!("/api/v1/tests/runs/{dev_run_id}/replay"))
        .set_json(serde_json::json!({
            "config": { "env": "stage" }
        }))
        .to_request();
    let replay_resp = test::call_service(&app, replay_req).await;
    assert_eq!(replay_resp.status(), StatusCode::ACCEPTED);
    let replay_json: Value = test::read_body_json(replay_resp).await;
    let stage_run_id = replay_resp_id(&replay_json);
    let stage_get: Value = test::read_body_json(
        test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{stage_run_id}"))
                .to_request(),
        )
        .await,
    )
    .await;
    assert_eq!(stage_get["plan"]["config"]["env"], "stage");

    // Force delete via REST succeeds
    let force_del = test::TestRequest::delete()
        .uri("/api/v1/environments/dev/auth/dev_bearer?force=true")
        .to_request();
    assert_eq!(
        test::call_service(&app, force_del).await.status(),
        StatusCode::OK
    );

    // /profiles SPA route returns 200 HTML
    let spa_resp =
        test::call_service(&app, test::TestRequest::get().uri("/profiles").to_request()).await;
    assert_eq!(spa_resp.status(), StatusCode::OK);
}

fn replay_resp_id(v: &Value) -> String {
    v["run_id"].as_str().unwrap().to_string()
}

fn seed_run_record(
    store: &SqlStore,
    run_id: &str,
    namespace: &str,
    env: &str,
    state_json: &str,
    started_at: chrono::DateTime<chrono::Utc>,
    completed_at: Option<chrono::DateTime<chrono::Utc>>,
) {
    let plan_json = serde_json::json!({
        "run_id": run_id,
        "namespace": namespace,
        "config": { "env": env },
        "metadata": { "submitted_at": started_at.to_rfc3339() }
    })
    .to_string();
    store.store_run(run_id, &plan_json).unwrap();
    store.set_run_state(run_id, state_json).unwrap();
    let meta_json = serde_json::json!({
        "started_at": started_at.to_rfc3339(),
        "completed_at": completed_at.map(|t| t.to_rfc3339()),
        "elapsed_ms": 15
    })
    .to_string();
    store.set_run_meta(run_id, &meta_json).unwrap();
    store.store_run_yaml(run_id, "test: seeded.plan\n").unwrap();
}

#[actix_web::test]
async fn test_server_auth_static_bearer_and_oidc_jwks_route_matrix() {
    use actix_web::{HttpResponse, HttpServer, get};
    use base64::Engine as _;
    use chrono::Utc;
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    use rand_core::OsRng;
    use rsa::{RsaPrivateKey, pkcs8::EncodePrivateKey, traits::PublicKeyParts};
    use std::net::TcpListener;

    // 1. Auth disabled: all routes accessible without credentials
    let (state_open, _tmp_open) = create_mock_state(10, 100);
    let app_open = test::init_service(
        App::new()
            .app_data(state_open)
            .wrap(from_fn(http_metrics_middleware))
            .wrap(from_fn(server_auth_middleware))
            .configure(configure_admin_routes),
    )
    .await;
    for uri in [
        "/health",
        "/metrics",
        "/",
        "/api/status",
        "/api/v1/tests/runs",
    ] {
        let resp =
            test::call_service(&app_open, test::TestRequest::get().uri(uri).to_request()).await;
        assert_eq!(resp.status(), StatusCode::OK, "open {uri} should be 200");
    }

    // 2. Static Bearer tokens (primary + rotated)
    let auth_static =
        ServerAuthConfig::from_env_and_cli(Some("tok-1, tok-2".to_string()), None, None).unwrap();
    let (state_static, _tmp_static) = create_mock_state_with_auth(10, 100, auth_static);
    let app_static = test::init_service(
        App::new()
            .app_data(state_static)
            .wrap(from_fn(http_metrics_middleware))
            .wrap(from_fn(server_auth_middleware))
            .configure(configure_admin_routes),
    )
    .await;

    // Public endpoints stay open without auth
    for pub_uri in ["/health", "/metrics", "/"] {
        let resp = test::call_service(
            &app_static,
            test::TestRequest::get().uri(pub_uri).to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "public {pub_uri} must bypass auth"
        );
    }

    // Protected API endpoints reject missing or wrong Bearer token with 401
    for priv_uri in ["/api/status", "/api/v1/tests/runs", "/api/v1/environments"] {
        let unauth = test::call_service(
            &app_static,
            test::TestRequest::get().uri(priv_uri).to_request(),
        )
        .await;
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
        let bad_tok = test::call_service(
            &app_static,
            test::TestRequest::get()
                .uri(priv_uri)
                .insert_header(("Authorization", "Bearer wrong"))
                .to_request(),
        )
        .await;
        assert_eq!(bad_tok.status(), StatusCode::UNAUTHORIZED);
        let ok_tok2 = test::call_service(
            &app_static,
            test::TestRequest::get()
                .uri(priv_uri)
                .insert_header(("Authorization", "Bearer tok-2"))
                .to_request(),
        )
        .await;
        assert_eq!(ok_tok2.status(), StatusCode::OK);
    }

    let prune_unauth = test::call_service(
        &app_static,
        test::TestRequest::post()
            .uri("/api/v1/admin/retention/prune")
            .to_request(),
    )
    .await;
    assert_eq!(prune_unauth.status(), StatusCode::UNAUTHORIZED);
    let prune_ok = test::call_service(
        &app_static,
        test::TestRequest::post()
            .uri("/api/v1/admin/retention/prune")
            .insert_header(("Authorization", "Bearer tok-1"))
            .to_request(),
    )
    .await;
    assert_eq!(prune_ok.status(), StatusCode::OK);

    // 3. OIDC RS256 against local mock discovery + JWKS server (valid, expired, wrong aud, rotated kid)
    let key1 = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let key2 = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let make_jwk = |kid: &str, k: &RsaPrivateKey| {
        let pk = k.to_public_key();
        serde_json::json!({
            "kty": "RSA",
            "kid": kid,
            "use": "sig",
            "alg": "RS256",
            "n": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(pk.n().to_bytes_be()),
            "e": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(pk.e().to_bytes_be()),
        })
    };
    let sign_jwt = |kid: &str, k: &RsaPrivateKey, iss: &str, aud: &str, exp_delta: i64| {
        let pem = k.to_pkcs8_pem(rsa::pkcs8::LineEnding::LF).unwrap();
        let mut hdr = Header::new(Algorithm::RS256);
        hdr.kid = Some(kid.to_string());
        encode(
            &hdr,
            &serde_json::json!({
                "sub": "ci-bot",
                "iss": iss,
                "aud": aud,
                "exp": Utc::now().timestamp() + exp_delta
            }),
            &EncodingKey::from_rsa_pem(pem.as_bytes()).unwrap(),
        )
        .unwrap()
    };

    let jwks_state = Arc::new(std::sync::RwLock::new(serde_json::json!({
        "keys": [make_jwk("kid-1", &key1)]
    })));
    let jwks_srv = Arc::clone(&jwks_state);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let issuer = format!("http://127.0.0.1:{port}");
    let jwks_uri = format!("{issuer}/jwks.json");

    #[get("/.well-known/openid-configuration")]
    async fn oidc_disc(uri: web::Data<String>) -> HttpResponse {
        HttpResponse::Ok().json(serde_json::json!({ "jwks_uri": uri.get_ref() }))
    }

    let jwks_server = HttpServer::new(move || {
        let st = Arc::clone(&jwks_srv);
        App::new()
            .app_data(web::Data::new(jwks_uri.clone()))
            .service(oidc_disc)
            .route(
                "/jwks.json",
                web::get().to(move || {
                    let s = Arc::clone(&st);
                    async move { HttpResponse::Ok().json(s.read().unwrap().clone()) }
                }),
            )
    })
    .workers(1)
    .listen(listener)
    .unwrap()
    .run();
    let jwks_handle = jwks_server.handle();
    tokio::spawn(jwks_server);

    let auth_oidc = ServerAuthConfig::from_env_and_cli(
        None,
        Some(issuer.clone()),
        Some("atlasuri-api".to_string()),
    )
    .unwrap();
    let (state_oidc, _tmp_oidc) = create_mock_state_with_auth(10, 100, auth_oidc);
    let app_oidc = test::init_service(
        App::new()
            .app_data(state_oidc)
            .wrap(from_fn(http_metrics_middleware))
            .wrap(from_fn(server_auth_middleware))
            .configure(configure_admin_routes),
    )
    .await;

    let jwt_valid = sign_jwt("kid-1", &key1, &issuer, "atlasuri-api", 300);
    let resp_ok = test::call_service(
        &app_oidc,
        test::TestRequest::get()
            .uri("/api/v1/tests/runs")
            .insert_header(("Authorization", format!("Bearer {jwt_valid}")))
            .to_request(),
    )
    .await;
    assert_eq!(resp_ok.status(), StatusCode::OK);

    let jwt_expired = sign_jwt("kid-1", &key1, &issuer, "atlasuri-api", -60);
    let resp_exp = test::call_service(
        &app_oidc,
        test::TestRequest::get()
            .uri("/api/v1/tests/runs")
            .insert_header(("Authorization", format!("Bearer {jwt_expired}")))
            .to_request(),
    )
    .await;
    assert_eq!(resp_exp.status(), StatusCode::UNAUTHORIZED);

    let jwt_bad_aud = sign_jwt("kid-1", &key1, &issuer, "wrong-aud", 300);
    let resp_aud = test::call_service(
        &app_oidc,
        test::TestRequest::get()
            .uri("/api/v1/tests/runs")
            .insert_header(("Authorization", format!("Bearer {jwt_bad_aud}")))
            .to_request(),
    )
    .await;
    assert_eq!(resp_aud.status(), StatusCode::UNAUTHORIZED);

    // Rotate JWK to kid-2
    *jwks_state.write().unwrap() = serde_json::json!({ "keys": [make_jwk("kid-2", &key2)] });
    let jwt_rotated = sign_jwt("kid-2", &key2, &issuer, "atlasuri-api", 300);
    let resp_rot = test::call_service(
        &app_oidc,
        test::TestRequest::get()
            .uri("/api/v1/tests/runs")
            .insert_header(("Authorization", format!("Bearer {jwt_rotated}")))
            .to_request(),
    )
    .await;
    assert_eq!(resp_rot.status(), StatusCode::OK);

    jwks_handle.stop(true).await;
}

#[actix_web::test]
async fn test_mcp_sse_auth_proxy_rejects_unauth_and_streams_valid_bearer() {
    use atlasuri::mcp::server::{McpBackend, McpServer, McpTransport};
    use futures_util::StreamExt as _;
    use std::net::TcpListener;

    let (state, _tmp) = create_mock_state(4, 20);
    let backend = McpBackend::Embedded {
        store: state.store.clone(),
        profiles: state.profiles.clone(),
        testcases: state.testcases.clone(),
        limiter: state.limiter.clone(),
        prometheus: Some(state.prometheus.clone()),
    };

    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let mcp_port = probe.local_addr().unwrap().port();
    drop(probe);

    let auth = Arc::new(
        ServerAuthConfig::from_env_and_cli(Some("mcp-secret-tok".to_string()), None, None).unwrap(),
    );
    let server = McpServer::new(
        McpTransport::Sse {
            host: "127.0.0.1".to_string(),
            port: mcp_port,
        },
        backend,
    )
    .with_auth(auth);

    let mcp_task = tokio::spawn(async move {
        let _ = server.start().await;
    });

    let client = atlasuri::admin::auth::build_http_client_with_bearer(None).unwrap();
    let sse_url = format!("http://127.0.0.1:{mcp_port}/sse");

    // Wait for proxy port to accept connections
    let mut unauth_resp = None;
    for _ in 0..40 {
        if let Ok(resp) = client.get(&sse_url).send().await {
            unauth_resp = Some(resp);
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    let unauth_resp = unauth_resp.expect("MCP SSE auth proxy did not start in time");
    assert_eq!(unauth_resp.status().as_u16(), 401);

    let bad_msg_resp = client
        .post(format!(
            "http://127.0.0.1:{mcp_port}/message?sessionId=test"
        ))
        .header("Authorization", "Bearer wrong")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_msg_resp.status().as_u16(), 401);

    let authed_client =
        atlasuri::admin::auth::build_http_client_with_bearer(Some("mcp-secret-tok")).unwrap();
    let stream_resp = authed_client.get(&sse_url).send().await.unwrap();
    assert_eq!(stream_resp.status().as_u16(), 200);
    let ct = stream_resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(ct.contains("text/event-stream"), "got content-type: {ct}");

    let mut stream = stream_resp.bytes_stream();
    let first_chunk = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("timed out reading first SSE event")
        .expect("SSE stream ended early")
        .unwrap();
    let text = String::from_utf8_lossy(&first_chunk);
    assert!(
        text.contains("endpoint") && text.contains("message"),
        "expected SSE endpoint event, got: {text}"
    );

    mcp_task.abort();
}

#[actix_web::test]
async fn test_runs_pagination_filtering_and_backwards_compat() {
    use atlasuri::mcp::server::McpBackend;
    use chrono::Utc;
    use std::collections::HashMap;

    let (state, _tmp) = create_mock_state(10, 100);
    let now = Utc::now();
    let sec = chrono::Duration::seconds(1);

    seed_run_record(
        &state.store,
        "run-1",
        "orders/create",
        "dev",
        "\"Completed\"",
        now,
        Some(now),
    );
    seed_run_record(
        &state.store,
        "run-2",
        "orders/update",
        "stage",
        r#"{"Failed":"http 503"}"#,
        now + sec * 10,
        Some(now + sec * 10),
    );
    seed_run_record(
        &state.store,
        "run-3",
        "payments/charge",
        "stage",
        "\"Completed\"",
        now + sec * 20,
        Some(now + sec * 20),
    );
    seed_run_record(
        &state.store,
        "run-4",
        "orders/cancel",
        "dev",
        "\"Running\"",
        now + sec * 30,
        None,
    );

    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .wrap(from_fn(http_metrics_middleware))
            .wrap(from_fn(server_auth_middleware))
            .configure(configure_admin_routes),
    )
    .await;

    // Bare GET without query params stays backwards-compatible Vec<String>
    let bare_json: Vec<String> = test::read_body_json(
        test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/tests/runs")
                .to_request(),
        )
        .await,
    )
    .await;
    assert_eq!(bare_json.len(), 4);

    // Paginated GET sorts newest-first with limit/offset
    let page_json: Value = test::read_body_json(
        test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/tests/runs?limit=2&offset=1")
                .to_request(),
        )
        .await,
    )
    .await;
    assert_eq!(page_json["total"], 4);
    assert_eq!(page_json["limit"], 2);
    assert_eq!(page_json["offset"], 1);
    let items = page_json["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["run_id"], "run-3");
    assert_eq!(items[1]["run_id"], "run-2");

    // Combined namespace + state + env filtering (pass & empty non-match cases)
    let filtered: Value = test::read_body_json(
        test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/tests/runs?namespace=orders&state=failed&env=stage")
                .to_request(),
        )
        .await,
    )
    .await;
    assert_eq!(filtered["total"], 1);
    assert_eq!(filtered["items"][0]["run_id"], "run-2");

    let empty_filter: Value = test::read_body_json(
        test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/tests/runs?namespace=nonexistent&offset=50")
                .to_request(),
        )
        .await,
    )
    .await;
    assert_eq!(empty_filter["total"], 0);
    assert!(empty_filter["items"].as_array().unwrap().is_empty());

    // MCP list_runs with pagination & filters
    let backend = McpBackend::Embedded {
        store: state.store.clone(),
        profiles: state.profiles.clone(),
        testcases: state.testcases.clone(),
        limiter: state.limiter.clone(),
        prometheus: Some(state.prometheus.clone()),
    };
    let mcp_args: HashMap<String, Value> = [
        ("state".to_string(), Value::String("active".to_string())),
        ("limit".to_string(), serde_json::json!(10)),
    ]
    .into_iter()
    .collect();
    let mcp_res: Value =
        serde_json::from_str(&backend.handle_tool("list_runs", &mcp_args).await).unwrap();
    assert_eq!(mcp_res["total"], 1);
    assert_eq!(mcp_res["items"][0]["run_id"], "run-4");
}

#[actix_web::test]
async fn test_retention_prune_endpoint_protects_active_runs_and_profiles() {
    use atlasuri::profiles::AuthProfile;
    use chrono::Utc;

    let (state, _tmp) = create_mock_state(10, 100);
    let now = Utc::now();
    let day = chrono::Duration::days(1);

    seed_run_record(
        &state.store,
        "old-done",
        "orders/read",
        "dev",
        "\"Completed\"",
        now - day * 45,
        Some(now - day * 45),
    );
    seed_run_record(
        &state.store,
        "recent-done",
        "orders/read",
        "dev",
        "\"Completed\"",
        now - day * 2,
        Some(now - day * 2),
    );
    seed_run_record(
        &state.store,
        "old-running",
        "orders/read",
        "dev",
        "\"Running\"",
        now - day * 60,
        None,
    );
    seed_run_record(
        &state.store,
        "old-submitted",
        "orders/read",
        "dev",
        "\"Submitted\"",
        now - day * 60,
        None,
    );
    state
        .profiles
        .create_auth(
            Some("dev"),
            "kept_auth",
            AuthProfile::Bearer {
                token: "keep-token".to_string(),
            },
        )
        .unwrap();

    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .wrap(from_fn(http_metrics_middleware))
            .wrap(from_fn(server_auth_middleware))
            .configure(configure_admin_routes),
    )
    .await;

    // Invalid JSON returns 400
    let bad_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/admin/retention/prune")
            .set_payload("{bad-json")
            .to_request(),
    )
    .await;
    assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);

    // Valid prune removes old-done while protecting active runs & profiles
    let prune_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/admin/retention/prune")
            .to_request(),
    )
    .await;
    assert_eq!(prune_resp.status(), StatusCode::OK);
    let report: Value = test::read_body_json(prune_resp).await;
    assert_eq!(report["scanned"], 4);
    assert_eq!(report["deleted"], 1);
    assert_eq!(report["skipped_active"], 2);

    assert!(state.store.get_run("old-done").unwrap().is_none());
    assert!(state.store.get_run("recent-done").unwrap().is_some());
    assert!(state.store.get_run("old-running").unwrap().is_some());
    assert!(state.store.get_run("old-submitted").unwrap().is_some());
    assert!(
        state
            .profiles
            .get_auth_masked(Some("dev"), "kept_auth")
            .is_ok()
    );
}

#[actix_web::test]
async fn test_prometheus_metrics_endpoint_records_runs_steps_http_and_retention() {
    let (state, _tmp) = create_mock_state(10, 100);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .wrap(from_fn(http_metrics_middleware))
            .wrap(from_fn(server_auth_middleware))
            .configure(configure_admin_routes),
    )
    .await;

    let ok_yaml = r#"
test: prom.orders.ok
config:
  env: dev
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: step_ok
    protocol: https
    endpoint: /api/orders
    mock:
      response:
        status: 200
"#;
    let run_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/tests/run")
            .set_json(serde_json::json!({ "yaml_content": ok_yaml }))
            .to_request(),
    )
    .await;
    assert_eq!(run_resp.status(), StatusCode::ACCEPTED);
    let run_json: Value = test::read_body_json(run_resp).await;
    let run_id = run_json["run_id"].as_str().unwrap().to_string();

    for _ in 0..60 {
        let get_r = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{run_id}"))
                .to_request(),
        )
        .await;
        let body: Value = test::read_body_json(get_r).await;
        if body["state"] == "Completed" {
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }

    // Trigger prune and scrape /metrics
    let _ = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/admin/retention/prune")
            .set_json(serde_json::json!({ "max_runs": 0 }))
            .to_request(),
    )
    .await;

    let metrics_resp =
        test::call_service(&app, test::TestRequest::get().uri("/metrics").to_request()).await;
    assert_eq!(metrics_resp.status(), StatusCode::OK);
    let ct = metrics_resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert_eq!(ct, "text/plain; version=0.0.4; charset=utf-8");

    let text = String::from_utf8(test::read_body(metrics_resp).await.to_vec()).unwrap();
    assert!(text.contains("atlasuri_active_runs 0"));
    assert!(text.contains("atlasuri_max_concurrent_runs 10"));
    assert!(text.contains("atlasuri_max_active_vus 100"));
    assert!(text.contains(
        "atlasuri_runs_total{state=\"completed\",namespace=\"prom/orders/ok\",env=\"dev\"} 1"
    ));
    assert!(text.contains(
        "atlasuri_steps_total{protocol=\"https\",status=\"success\",namespace=\"prom/orders/ok\",step=\"step_ok\",env=\"dev\"} 1"
    ));
    assert!(text.contains(
        "atlasuri_step_duration_seconds_count{protocol=\"https\",namespace=\"prom/orders/ok\",step=\"step_ok\",env=\"dev\"} 1"
    ));
    assert!(
        text.contains("atlasuri_http_requests_total{route=\"/api/v1/tests/run\",status=\"202\"} 1")
    );
    assert!(text.contains("atlasuri_retention_pruned_runs_total 1"));
    assert!(text.contains("atlasuri_sled_runs_stored 0"));
    assert!(
        !text.contains("run_id="),
        "high-cardinality run_id must not appear in metrics"
    );
}

#[actix_web::test]
async fn test_prometheus_live_per_step_metrics_and_bounded_loop_labels() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let target_server = actix_web::HttpServer::new(|| {
        App::new()
            .route(
                "/ok",
                web::get().to(|| async {
                    actix_web::HttpResponse::Ok().json(serde_json::json!({ "ok": true }))
                }),
            )
            .route(
                "/fail",
                web::get().to(|| async {
                    actix_web::HttpResponse::InternalServerError()
                        .json(serde_json::json!({ "error": "boom" }))
                }),
            )
    })
    .listen(listener)
    .unwrap()
    .run();
    let server_handle = target_server.handle();
    tokio::spawn(target_server);

    let (state, _temp) = create_mock_state(10, 100);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .wrap(from_fn(http_metrics_middleware))
            .configure(configure_admin_routes),
    )
    .await;

    let base = format!("http://{addr}");
    let loop_yaml = format!(
        r#"test: prom.live.loop_test
config:
  env: stage
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: item_loop
    loop:
      count: 3
    do:
      - name: fetch_item
        protocol: http
        endpoint: {base}/ok
        method: GET
        validate:
          - response.status == 200
      - name: pause_between
        delay: 350ms
"#
    );

    let run_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/tests/run")
            .set_json(serde_json::json!({ "yaml_content": loop_yaml }))
            .to_request(),
    )
    .await;
    assert_eq!(run_resp.status(), StatusCode::ACCEPTED);
    let run_json: Value = test::read_body_json(run_resp).await;
    let run_id = run_json["run_id"].as_str().unwrap().to_string();

    // Poll /metrics while the run is still active and verify step metrics update before completion
    let mut saw_mid_run_step = false;
    for _ in 0..40 {
        let metrics_resp =
            test::call_service(&app, test::TestRequest::get().uri("/metrics").to_request()).await;
        let text = String::from_utf8(test::read_body(metrics_resp).await.to_vec()).unwrap();
        if text.contains("atlasuri_active_runs 1")
            && (text.contains(
                "atlasuri_steps_total{protocol=\"http\",status=\"success\",namespace=\"prom/live/loop_test\",step=\"fetch_item\",env=\"stage\"} 1",
            ) || text.contains(
                "atlasuri_steps_total{protocol=\"http\",status=\"success\",namespace=\"prom/live/loop_test\",step=\"fetch_item\",env=\"stage\"} 2",
            ))
        {
            saw_mid_run_step = true;
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    assert!(
        saw_mid_run_step,
        "expected fetch_item step count to stream into /metrics while run is still active"
    );

    for _ in 0..80 {
        let get_r = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{run_id}"))
                .to_request(),
        )
        .await;
        let body: Value = test::read_body_json(get_r).await;
        if body["state"] == "Completed" {
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }

    // Trigger a failing HTTP step against /fail (negative path)
    let fail_yaml = format!(
        r#"test: prom.live.fail_test
config:
  env: stage
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: fail_probe
    protocol: http
    endpoint: {base}/fail
    method: GET
"#
    );
    let fail_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/tests/run")
            .set_json(serde_json::json!({ "yaml_content": fail_yaml }))
            .to_request(),
    )
    .await;
    assert_eq!(fail_resp.status(), StatusCode::ACCEPTED);
    let fail_json: Value = test::read_body_json(fail_resp).await;
    let fail_id = fail_json["run_id"].as_str().unwrap().to_string();

    let mut fail_done = false;
    for _ in 0..80 {
        let get_r = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{fail_id}"))
                .to_request(),
        )
        .await;
        let body: Value = test::read_body_json(get_r).await;
        if body["state"].get("Failed").is_some() {
            fail_done = true;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert!(fail_done, "expected fail_test run to reach Failed state");

    let metrics_resp =
        test::call_service(&app, test::TestRequest::get().uri("/metrics").to_request()).await;
    assert_eq!(metrics_resp.status(), StatusCode::OK);
    let text = String::from_utf8(test::read_body(metrics_resp).await.to_vec()).unwrap();

    assert!(
        text.contains(
            "atlasuri_steps_total{protocol=\"http\",status=\"success\",namespace=\"prom/live/loop_test\",step=\"fetch_item\",env=\"stage\"} 3"
        ),
        "metrics:\n{text}"
    );
    assert!(
        text.contains(
            "atlasuri_step_duration_seconds_count{protocol=\"http\",namespace=\"prom/live/loop_test\",step=\"fetch_item\",env=\"stage\"} 3"
        ),
        "metrics:\n{text}"
    );
    assert!(
        text.contains(
            "atlasuri_steps_total{protocol=\"delay\",status=\"success\",namespace=\"prom/live/loop_test\",step=\"pause_between\",env=\"stage\"} 3"
        ),
        "metrics:\n{text}"
    );
    assert!(
        text.contains(
            "atlasuri_steps_total{protocol=\"http\",status=\"failed\",namespace=\"prom/live/fail_test\",step=\"fail_probe\",env=\"stage\"} 1"
        ),
        "metrics:\n{text}"
    );
    assert!(
        text.contains(
            "atlasuri_runs_total{state=\"failed\",namespace=\"prom/live/fail_test\",env=\"stage\"} 1"
        ),
        "metrics:\n{text}"
    );
    assert!(
        !text.contains("_iter_"),
        "dynamic loop task_id suffixes must never leak into step labels"
    );
    assert!(
        !text.contains("run_id="),
        "high-cardinality run_id must never appear in metrics"
    );

    server_handle.stop(true).await;
}

#[actix_web::test]
async fn test_scoped_global_variables_rest_crud_validate_and_security() {
    use atlasuri::profiles::REDACTED_SENTINEL;

    let (state, _temp) = create_mock_state(10, 500);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes),
    )
    .await;

    // 1. Create scoped typed variables via REST
    let create_vus = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/environments/dev/variables")
            .set_json(serde_json::json!({
                "name": "target_vus",
                "scope": "payments.checkout",
                "value": { "type": "integer", "value": 3 },
                "secret": false,
                "description": "VU count for checkout"
            }))
            .to_request(),
    )
    .await;
    assert_eq!(create_vus.status(), StatusCode::CREATED);
    let vus_view: Value = test::read_body_json(create_vus).await;
    assert_eq!(vus_view["name"], "target_vus");
    assert_eq!(vus_view["scope"], "payments.checkout");
    assert_eq!(vus_view["value"]["type"], "integer");
    assert_eq!(vus_view["value"]["value"], 3);

    let create_secret = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/environments/dev/variables")
            .set_json(serde_json::json!({
                "name": "secret_key",
                "scope": "payments",
                "value": { "type": "string", "value": "top_secret_rest_val_123" },
                "secret": true,
                "description": "Payments API secret"
            }))
            .to_request(),
    )
    .await;
    assert_eq!(create_secret.status(), StatusCode::CREATED);
    let secret_view: Value = test::read_body_json(create_secret).await;
    assert_eq!(secret_view["value"]["value"], REDACTED_SENTINEL);
    assert_eq!(secret_view["has_secret"], true);

    // 2. Environment summary counts variable_count
    let envs: Vec<Value> = test::read_body_json(
        test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/environments")
                .to_request(),
        )
        .await,
    )
    .await;
    let dev_env = envs.iter().find(|e| e["name"] == "dev").unwrap();
    assert_eq!(dev_env["variable_count"], 2);

    // 3. Scope filter query param on list
    let filtered: Vec<Value> = test::read_body_json(
        test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/environments/dev/variables?scope=payments")
                .to_request(),
        )
        .await,
    )
    .await;
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0]["name"], "secret_key");

    // 4. Get masked & blank-preserve update on secret
    let got_secret: Value = test::read_body_json(
        test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/environments/dev/variables/secret_key?scope=payments")
                .to_request(),
        )
        .await,
    )
    .await;
    assert_eq!(got_secret["value"]["value"], REDACTED_SENTINEL);

    let upd_secret = test::call_service(
        &app,
        test::TestRequest::put()
            .uri("/api/v1/environments/dev/variables/secret_key?scope=payments")
            .set_json(serde_json::json!({
                "scope": "payments",
                "value": { "type": "string", "value": REDACTED_SENTINEL },
                "secret": true,
                "description": "Updated secret description"
            }))
            .to_request(),
    )
    .await;
    assert_eq!(upd_secret.status(), StatusCode::OK);
    let upd_json: Value = test::read_body_json(upd_secret).await;
    assert_eq!(upd_json["version"], 2);
    assert_eq!(upd_json["value"]["value"], REDACTED_SENTINEL);
    let decrypted = state
        .profiles
        .get_variable_decrypted("dev", "payments", "secret_key")
        .unwrap();
    assert_eq!(
        decrypted.spec.value.to_display_string(),
        "top_secret_rest_val_123"
    );

    // 5. Cycle detection returns 422
    test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/environments/dev/variables")
            .set_json(serde_json::json!({
                "name": "cyc_a",
                "scope": "*",
                "value": { "type": "string", "value": "{{cyc_b}}" },
                "secret": false
            }))
            .to_request(),
    )
    .await;
    let cyc_b_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/environments/dev/variables")
            .set_json(serde_json::json!({
                "name": "cyc_b",
                "scope": "*",
                "value": { "type": "string", "value": "{{cyc_a}}" },
                "secret": false
            }))
            .to_request(),
    )
    .await;
    assert_eq!(cyc_b_resp.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // 6. POST /api/v1/tests/validate resolves typed globals + reports audit snapshot
    let validate_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/tests/validate")
            .set_json(serde_json::json!({
                "yaml_content": r#"
test: payments.checkout.api_check
config:
  env: dev
  virtual_users: "{{target_vus}}"
  strict_variables: true
scenario:
  - name: ping
    protocol: http
    endpoint: http://127.0.0.1:9999/health
    method: GET
    headers:
      X-Key: "{{secret_key}}"
"#
            }))
            .to_request(),
    )
    .await;
    assert_eq!(validate_resp.status(), StatusCode::OK);
    let val_json: Value = test::read_body_json(validate_resp).await;
    assert_eq!(val_json["valid"], true, "{val_json:?}");
    assert_eq!(val_json["virtual_users"], 3);
    assert_eq!(val_json["resolved_global_variables"]["target_vus"], 3);
    assert!(
        val_json["resolved_global_variables"]
            .get("secret_key")
            .is_none()
    );
    assert!(
        val_json["secret_variable_names"]
            .as_array()
            .unwrap()
            .contains(&Value::String("secret_key".to_string()))
    );

    // 7. Delete scoped variable
    let del_resp = test::call_service(
        &app,
        test::TestRequest::delete()
            .uri("/api/v1/environments/dev/variables/target_vus?scope=payments.checkout")
            .to_request(),
    )
    .await;
    assert_eq!(del_resp.status(), StatusCode::OK);
    assert!(
        state
            .profiles
            .get_variable_masked(Some("dev"), Some("payments.checkout"), "target_vus")
            .is_err()
    );
}

#[actix_web::test]
async fn test_scoped_global_variables_live_wire_replay_mcp_and_cli() {
    use actix_web::{HttpRequest, HttpResponse, HttpServer};
    use atlasuri::mcp::server::McpBackend;
    use atlasuri::profiles::FileProfileLoader;
    use std::collections::HashMap;
    use std::net::TcpListener;
    use std::sync::Mutex;

    // 1. Ephemeral wire HTTP server capturing path, headers, and parsed JSON bodies
    type WireCapture = Arc<Mutex<Vec<(String, HashMap<String, String>, Value)>>>;
    let captured: WireCapture = Arc::new(Mutex::new(Vec::new()));
    let captured_srv = Arc::clone(&captured);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let wire_srv = HttpServer::new(move || {
        let captured = Arc::clone(&captured_srv);
        App::new().default_service(web::to(move |req: HttpRequest, body: web::Bytes| {
            let captured = Arc::clone(&captured);
            async move {
                let mut hdrs = HashMap::new();
                for (k, v) in req.headers() {
                    if let Ok(s) = v.to_str() {
                        hdrs.insert(k.as_str().to_ascii_lowercase(), s.to_string());
                    }
                }
                let json_body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                captured.lock().unwrap().push((
                    req.path().to_string(),
                    hdrs.clone(),
                    json_body.clone(),
                ));
                HttpResponse::Ok().json(serde_json::json!({
                    "path": req.path(),
                    "headers": hdrs,
                    "json": json_body,
                }))
            }
        }))
    })
    .listen(listener)
    .unwrap()
    .run();
    let wire_handle = wire_srv.handle();
    tokio::spawn(wire_srv);

    // 2. Populate multi-env profiles in SledProfileStore
    let (state, _temp) = create_mock_state(10, 500);
    let seed_yaml = format!(
        r#"
environments:
  default:
    variables:
      api_host: "127.0.0.1:{port}"
      env_tag: "DEFAULT"
      api_ver: "v0"
    auth_profiles:
      global_key_auth:
        type: api_key
        key: "demo-static-key"
        header: "X-{{{{env_tag}}}}-Key"
    connections:
      gateway_conn:
        protocol: http
        base_url: "http://{{{{api_host}}}}/{{{{api_ver}}}}"
        auth_profile: global_key_auth
        headers:
          X-Conn-Env: "{{{{env_tag}}}}"
  dev:
    variables:
      env_tag: "DEV"
      api_ver: "v1"
      load_vus: 1
      api_secret:
        value: "dev_super_secret_xyz"
        scope: "payments"
        secret: true
  prod:
    variables:
      env_tag: "PROD"
      api_ver: "v2"
      load_vus: 2
      api_secret:
        value: "prod_super_secret_abc"
        scope: "payments"
        secret: true
"#
    );
    FileProfileLoader::from_yaml_str(&seed_yaml)
        .unwrap()
        .seed_into_store(&state.profiles)
        .unwrap();

    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes),
    )
    .await;

    let plan_yaml = r#"
test: payments.orders.smoke
config:
  env: dev
  connection: gateway_conn
  mock_strategy: disabled
  virtual_users: "{{load_vus}}"
  strict_variables: true
  trace_mode: full
scenario:
  - name: send_order
    protocol: http
    path: /orders
    method: POST
    headers:
      X-Secret: "{{api_secret}}"
    body:
      bare_tag: "{{env_tag}}"
      global_tag: "{{global.env_tag}}"
    validate:
      - response.status == 200
"#;

    // 3. Submit live run against `dev`
    let run_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/tests/run")
            .set_json(serde_json::json!({
                "yaml_content": plan_yaml
            }))
            .to_request(),
    )
    .await;
    assert_eq!(run_resp.status(), StatusCode::ACCEPTED);
    let run_json: Value = test::read_body_json(run_resp).await;
    let dev_run_id = run_json["run_id"].as_str().unwrap().to_string();

    let mut dev_run_detail = Value::Null;
    for _ in 0..80 {
        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{dev_run_id}"))
                .to_request(),
        )
        .await;
        dev_run_detail = test::read_body_json(resp).await;
        if dev_run_detail["state"] == "Completed" {
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(dev_run_detail["state"], "Completed", "{dev_run_detail:?}");
    let dev_results: Vec<Value> = test::read_body_json(
        test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{dev_run_id}/results"))
                .to_request(),
        )
        .await,
    )
    .await;
    assert_eq!(dev_results.len(), 1, "{dev_results:?}");
    assert_eq!(
        dev_run_detail["resolved_global_variables"]["env_tag"],
        "DEV"
    );
    assert!(
        dev_run_detail["resolved_global_variables"]
            .get("api_secret")
            .is_none()
    );
    assert!(
        dev_run_detail["secret_variable_names"]
            .as_array()
            .unwrap()
            .contains(&Value::String("api_secret".to_string()))
    );

    // Wire received decrypted secret + interpolated dev headers; Sled redacted secret
    {
        let cap = captured.lock().unwrap();
        let dev_hit = cap
            .iter()
            .find(|(p, _, _)| p == "/v1/orders")
            .expect("expected wire request to /v1/orders");
        assert_eq!(
            dev_hit.1.get("x-dev-key").map(String::as_str),
            Some("demo-static-key")
        );
        assert_eq!(
            dev_hit.1.get("x-secret").map(String::as_str),
            Some("dev_super_secret_xyz")
        );
        assert_eq!(dev_hit.2["bare_tag"], "DEV");
        assert_eq!(dev_hit.2["global_tag"], "DEV");
    }
    let dev_detail_str = serde_json::to_string(&(&dev_run_detail, &dev_results)).unwrap();
    assert!(!dev_detail_str.contains("dev_super_secret_xyz"));

    // Raw uninterpolated placeholders preserved in Sled YAML for replay
    let stored_raw_yaml = state.store.get_run_yaml(&dev_run_id).unwrap().unwrap();
    assert!(stored_raw_yaml.contains("{{load_vus}}"));
    assert!(stored_raw_yaml.contains("{{env_tag}}"));

    // 4. Replay into `prod` with `env_tag` runtime override (leaving {{global.env_tag}} as PROD and VUs = 2)
    let replay_resp = test::call_service(
        &app,
        test::TestRequest::post()
            .uri(&format!("/api/v1/tests/runs/{dev_run_id}/replay"))
            .set_json(serde_json::json!({
                "config": { "env": "prod" },
                "variables": { "env_tag": "REPLAY_OVERRIDE" }
            }))
            .to_request(),
    )
    .await;
    assert_eq!(replay_resp.status(), StatusCode::ACCEPTED);
    let replay_json: Value = test::read_body_json(replay_resp).await;
    let replay_run_id = replay_json["run_id"].as_str().unwrap().to_string();

    let mut prod_run_detail = Value::Null;
    for _ in 0..80 {
        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{replay_run_id}"))
                .to_request(),
        )
        .await;
        prod_run_detail = test::read_body_json(resp).await;
        if prod_run_detail["state"] == "Completed" {
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(prod_run_detail["state"], "Completed", "{prod_run_detail:?}");
    let prod_results: Vec<Value> = test::read_body_json(
        test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{replay_run_id}/results"))
                .to_request(),
        )
        .await,
    )
    .await;
    assert_eq!(prod_results.len(), 2, "{prod_results:?}");
    assert_eq!(
        prod_run_detail["resolved_global_variables"]["env_tag"],
        "PROD"
    );
    let prod_detail_str = serde_json::to_string(&(&prod_run_detail, &prod_results)).unwrap();
    assert!(!prod_detail_str.contains("prod_super_secret_abc"));
    {
        let cap = captured.lock().unwrap();
        let prod_hits: Vec<_> = cap.iter().filter(|(p, _, _)| p == "/v2/orders").collect();
        assert_eq!(prod_hits.len(), 2);
        for (_, hdrs, body) in prod_hits {
            assert_eq!(
                hdrs.get("x-prod-key").map(String::as_str),
                Some("demo-static-key")
            );
            assert_eq!(
                hdrs.get("x-secret").map(String::as_str),
                Some("prod_super_secret_abc")
            );
            assert_eq!(body["bare_tag"], "REPLAY_OVERRIDE");
            assert_eq!(body["global_tag"], "PROD");
        }
    }

    // 5. MCP tools end-to-end (create_profile, list_profiles, update_profile, validate_dsl, run_test, delete_profile)
    let backend = McpBackend::Embedded {
        store: Arc::clone(&state.store),
        profiles: Arc::clone(&state.profiles),
        testcases: Arc::clone(&state.testcases),
        limiter: Arc::clone(&state.limiter),
        prometheus: Some(Arc::clone(&state.prometheus)),
    };

    let mcp_create: Value = serde_json::from_str(
        &backend
            .handle_tool(
                "create_profile",
                &[
                    ("env".to_string(), serde_json::json!("dev")),
                    ("kind".to_string(), serde_json::json!("variables")),
                    ("name".to_string(), serde_json::json!("mcp_scope_var")),
                    ("scope".to_string(), serde_json::json!("payments")),
                    (
                        "config".to_string(),
                        serde_json::json!({
                            "value": { "type": "string", "value": "mcp-initial" },
                            "scope": "payments",
                            "secret": false
                        }),
                    ),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(mcp_create["name"], "mcp_scope_var");

    let mcp_list: Value = serde_json::from_str(
        &backend
            .handle_tool(
                "list_profiles",
                &[
                    ("env".to_string(), serde_json::json!("dev")),
                    ("kind".to_string(), serde_json::json!("variables")),
                    ("scope".to_string(), serde_json::json!("payments")),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert!(
        mcp_list["profiles"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["name"] == "mcp_scope_var")
    );

    let mcp_update: Value = serde_json::from_str(
        &backend
            .handle_tool(
                "update_profile",
                &[
                    ("env".to_string(), serde_json::json!("dev")),
                    ("kind".to_string(), serde_json::json!("variables")),
                    ("name".to_string(), serde_json::json!("mcp_scope_var")),
                    ("scope".to_string(), serde_json::json!("payments")),
                    (
                        "config".to_string(),
                        serde_json::json!({
                            "value": { "type": "string", "value": "mcp-updated" },
                            "scope": "payments",
                            "secret": false
                        }),
                    ),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(mcp_update["version"], 2);

    let mcp_validate: Value = serde_json::from_str(
        &backend
            .handle_tool(
                "validate_dsl",
                &[(
                    "yaml_content".to_string(),
                    Value::String(plan_yaml.to_string()),
                )]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(mcp_validate["valid"], true, "{mcp_validate:?}");
    assert_eq!(mcp_validate["virtual_users"], 1);

    let mcp_run: Value = serde_json::from_str(
        &backend
            .handle_tool(
                "run_test",
                &[(
                    "yaml_content".to_string(),
                    Value::String(plan_yaml.to_string()),
                )]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(mcp_run["state"], "Completed", "{mcp_run:?}");

    let mcp_delete: Value = serde_json::from_str(
        &backend
            .handle_tool(
                "delete_profile",
                &[
                    ("env".to_string(), serde_json::json!("dev")),
                    ("kind".to_string(), serde_json::json!("variables")),
                    ("name".to_string(), serde_json::json!("mcp_scope_var")),
                    ("scope".to_string(), serde_json::json!("payments")),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(mcp_delete["deleted"], true);

    // 6. CLI binary end-to-end smoke test (profiles CRUD + validate + run with --profiles & --env)
    let bin = env!("CARGO_BIN_EXE_atlasuri");
    let cli_dir = tempdir().unwrap();
    let cli_data = cli_dir.path().join("data");

    let cli_create = std::process::Command::new(bin)
        .args([
            "profiles",
            "--data-dir",
            cli_data.to_str().unwrap(),
            "create",
            "--env",
            "stage",
            "--kind",
            "variables",
            "--scope",
            "payments.smoke",
            "--type",
            "integer",
            "--value",
            "2",
            "cli_vus",
        ])
        .output()
        .unwrap();
    assert!(
        cli_create.status.success(),
        "cli create failed: {}",
        String::from_utf8_lossy(&cli_create.stderr)
    );

    let cli_list = std::process::Command::new(bin)
        .args([
            "profiles",
            "--data-dir",
            cli_data.to_str().unwrap(),
            "list",
            "--env",
            "stage",
            "--kind",
            "variables",
            "--scope",
            "payments.smoke",
        ])
        .output()
        .unwrap();
    assert!(cli_list.status.success());
    assert!(String::from_utf8_lossy(&cli_list.stdout).contains("cli_vus"));

    let cli_get = std::process::Command::new(bin)
        .args([
            "profiles",
            "--data-dir",
            cli_data.to_str().unwrap(),
            "get",
            "--env",
            "stage",
            "--kind",
            "variables",
            "--scope",
            "payments.smoke",
            "cli_vus",
        ])
        .output()
        .unwrap();
    assert!(cli_get.status.success());

    let cli_update = std::process::Command::new(bin)
        .args([
            "profiles",
            "--data-dir",
            cli_data.to_str().unwrap(),
            "update",
            "--env",
            "stage",
            "--kind",
            "variables",
            "--scope",
            "payments.smoke",
            "--type",
            "integer",
            "--value",
            "3",
            "cli_vus",
        ])
        .output()
        .unwrap();
    assert!(cli_update.status.success());

    let cli_delete = std::process::Command::new(bin)
        .args([
            "profiles",
            "--data-dir",
            cli_data.to_str().unwrap(),
            "delete",
            "--env",
            "stage",
            "--kind",
            "variables",
            "--scope",
            "payments.smoke",
            "cli_vus",
        ])
        .output()
        .unwrap();
    assert!(cli_delete.status.success());

    let cli_profiles = cli_dir.path().join("cli_profiles.yaml");
    std::fs::write(&cli_profiles, &seed_yaml).unwrap();
    let cli_plan = cli_dir.path().join("cli_plan.yaml");
    std::fs::write(&cli_plan, plan_yaml).unwrap();

    let cli_validate = std::process::Command::new(bin)
        .args([
            "validate",
            "--plan",
            cli_plan.to_str().unwrap(),
            "--profiles",
            cli_profiles.to_str().unwrap(),
            "--env",
            "prod",
        ])
        .output()
        .unwrap();
    assert!(
        cli_validate.status.success(),
        "cli validate failed: {}",
        String::from_utf8_lossy(&cli_validate.stderr)
    );

    let cli_run = std::process::Command::new(bin)
        .env("RUST_LOG", "off")
        .args([
            "run",
            "--plan",
            cli_plan.to_str().unwrap(),
            "--profiles",
            cli_profiles.to_str().unwrap(),
            "--env",
            "prod",
            "--data-dir",
            cli_data.to_str().unwrap(),
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    assert!(
        cli_run.status.success(),
        "cli run failed: {} / {}",
        String::from_utf8_lossy(&cli_run.stdout),
        String::from_utf8_lossy(&cli_run.stderr)
    );
    let cli_run_json: Value = serde_json::from_slice(&cli_run.stdout).unwrap();
    assert_eq!(cli_run_json["state"], "Completed", "{cli_run_json:?}");
    assert_eq!(
        cli_run_json["summary"]["resolved_global_variables"]["env_tag"],
        "PROD"
    );

    wire_handle.stop(true).await;
}

#[actix_web::test]
async fn test_mcp_dedicated_variable_tools_embedded_and_remote_live_wire() {
    use actix_web::HttpServer;
    use atlasuri::mcp::server::{McpBackend, profile_and_variable_tool_definitions};
    use atlasuri::profiles::REDACTED_SENTINEL;
    use std::collections::HashMap;
    use std::net::TcpListener;

    // 1. Tool discovery & schema verification
    let defs = profile_and_variable_tool_definitions();
    let find_tool = |name: &str| {
        defs.iter()
            .find(|t| t.name == name)
            .unwrap_or_else(|| panic!("Missing registered MCP tool '{name}'"))
    };

    let set_var_tool = find_tool("set_variable");
    assert_eq!(
        set_var_tool.input_schema["required"],
        serde_json::json!(["name", "value"])
    );
    let bulk_var_tool = find_tool("bulk_set_variables");
    assert_eq!(
        bulk_var_tool.input_schema["required"],
        serde_json::json!(["variables"])
    );
    assert!(
        bulk_var_tool
            .description
            .as_deref()
            .unwrap_or("")
            .contains("Postman")
    );
    let list_var_tool = find_tool("list_variables");
    assert!(
        list_var_tool.input_schema["properties"]
            .get("scope")
            .is_some()
    );
    let del_var_tool = find_tool("delete_variable");
    assert_eq!(
        del_var_tool.input_schema["required"],
        serde_json::json!(["name"])
    );

    let create_profile_tool = find_tool("create_profile");
    assert!(
        create_profile_tool
            .description
            .as_deref()
            .unwrap_or("")
            .contains("variables")
    );
    assert!(
        create_profile_tool.input_schema["properties"]["config"]["properties"]
            .get("value")
            .is_some()
    );

    // 2. Embedded backend tests
    let (state, _temp) = create_mock_state(10, 500);
    let embedded = McpBackend::Embedded {
        store: Arc::clone(&state.store),
        profiles: Arc::clone(&state.profiles),
        testcases: Arc::clone(&state.testcases),
        limiter: Arc::clone(&state.limiter),
        prometheus: Some(Arc::clone(&state.prometheus)),
    };

    // Idempotent set_variable create + upsert + leading-zero string + secret preservation
    let created_str: Value = serde_json::from_str(
        &embedded
            .handle_tool(
                "set_variable",
                &[
                    ("env".to_string(), serde_json::json!("stage")),
                    ("name".to_string(), serde_json::json!("account_code")),
                    ("value".to_string(), serde_json::json!("00123")),
                    ("scope".to_string(), serde_json::json!("payments")),
                    (
                        "description".to_string(),
                        serde_json::json!("Leading zero code"),
                    ),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(created_str["version"], 1);
    assert_eq!(created_str["kind"], "variables");
    assert_eq!(created_str["value"]["type"], "string");
    assert_eq!(created_str["value"]["value"], "00123");

    let upserted_int: Value = serde_json::from_str(
        &embedded
            .handle_tool(
                "set_variable",
                &[
                    ("env".to_string(), serde_json::json!("stage")),
                    ("name".to_string(), serde_json::json!("virtual_users")),
                    ("value".to_string(), serde_json::json!(4)),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(upserted_int["version"], 1);
    assert_eq!(upserted_int["value"]["type"], "integer");
    assert_eq!(upserted_int["value"]["value"], 4);

    let upserted_int_v2: Value = serde_json::from_str(
        &embedded
            .handle_tool(
                "set_variable",
                &[
                    ("env".to_string(), serde_json::json!("stage")),
                    ("name".to_string(), serde_json::json!("virtual_users")),
                    ("value".to_string(), serde_json::json!(8)),
                    (
                        "description".to_string(),
                        serde_json::json!("Updated concurrency"),
                    ),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(upserted_int_v2["version"], 2);
    assert_eq!(upserted_int_v2["value"]["value"], 8);

    // Secret create & preserve on update via [REDACTED]
    let secret_v1: Value = serde_json::from_str(
        &embedded
            .handle_tool(
                "set_variable",
                &[
                    ("env".to_string(), serde_json::json!("stage")),
                    ("name".to_string(), serde_json::json!("postman_api_key")),
                    ("value".to_string(), serde_json::json!("pm_live_secret_abc")),
                    ("secret".to_string(), serde_json::json!(true)),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(secret_v1["has_secret"], true);
    assert_eq!(secret_v1["value"]["value"], REDACTED_SENTINEL);

    let secret_v2: Value = serde_json::from_str(
        &embedded
            .handle_tool(
                "set_variable",
                &[
                    ("env".to_string(), serde_json::json!("stage")),
                    ("name".to_string(), serde_json::json!("postman_api_key")),
                    ("value".to_string(), serde_json::json!(REDACTED_SENTINEL)),
                    ("secret".to_string(), serde_json::json!(true)),
                    (
                        "description".to_string(),
                        serde_json::json!("Preserved via upsert"),
                    ),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(secret_v2["version"], 2);
    assert_eq!(secret_v2["value"]["value"], REDACTED_SENTINEL);
    assert_eq!(
        state
            .profiles
            .get_variable_decrypted("stage", "*", "postman_api_key")
            .unwrap()
            .spec
            .value
            .to_display_string(),
        "pm_live_secret_abc"
    );

    // bulk_set_variables with mixed valid entries + partial failures
    let bulk_res: Value = serde_json::from_str(
        &embedded
            .handle_tool(
                "bulk_set_variables",
                &[
                    ("env".to_string(), serde_json::json!("stage")),
                    ("scope".to_string(), serde_json::json!("checkout")),
                    (
                        "variables".to_string(),
                        serde_json::json!([
                            { "name": "rate_limit", "value": 2.5 },
                            { "name": "strict_flag", "value": true },
                            { "name": "tagged_zip", "value": { "type": "string", "value": "02139" } },
                            { "name": "cyc_a", "value": "{{cyc_b}}" },
                            { "name": "cyc_b", "value": "{{cyc_a}}" },
                            { "name": "", "value": "bad-empty-name" }
                        ]),
                    ),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(bulk_res["total"], 6, "{bulk_res:?}");
    assert_eq!(bulk_res["succeeded"], 4, "{bulk_res:?}");
    assert_eq!(bulk_res["failed"], 2, "{bulk_res:?}");
    assert_eq!(bulk_res["errors"][0]["name"], "cyc_b");
    assert_eq!(bulk_res["errors"][1]["index"], 5);

    // list_variables filtering by env + scope
    let list_checkout: Value = serde_json::from_str(
        &embedded
            .handle_tool(
                "list_variables",
                &[
                    ("env".to_string(), serde_json::json!("stage")),
                    ("scope".to_string(), serde_json::json!("checkout")),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(list_checkout["count"], 4, "{list_checkout:?}");
    assert!(
        !serde_json::to_string(&list_checkout)
            .unwrap()
            .contains("pm_live_secret_abc")
    );

    // delete_variable
    let del_res: Value = serde_json::from_str(
        &embedded
            .handle_tool(
                "delete_variable",
                &[
                    ("env".to_string(), serde_json::json!("stage")),
                    ("name".to_string(), serde_json::json!("rate_limit")),
                    ("scope".to_string(), serde_json::json!("checkout")),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(del_res["deleted"], true);
    assert_eq!(del_res["scope"], "checkout");

    // 3. Remote backend live HTTP tests against Actix admin API
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let state_srv = state.clone();
    let srv = HttpServer::new(move || {
        App::new()
            .app_data(state_srv.clone())
            .configure(configure_admin_routes)
    })
    .listen(listener)
    .unwrap()
    .run();
    let srv_handle = srv.handle();
    tokio::spawn(srv);

    let remote = McpBackend::Remote {
        server_url: format!("http://127.0.0.1:{port}"),
        client: reqwest::Client::new(),
    };

    // Remote set_variable create (PUT 404 -> POST fallback) + upsert (PUT v2) + secret masking
    let remote_create: Value = serde_json::from_str(
        &remote
            .handle_tool(
                "set_variable",
                &[
                    ("env".to_string(), serde_json::json!("prod")),
                    ("name".to_string(), serde_json::json!("bruno_token")),
                    ("value".to_string(), serde_json::json!("bruno_secret_999")),
                    ("scope".to_string(), serde_json::json!("orders")),
                    ("secret".to_string(), serde_json::json!(true)),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(remote_create["version"], 1, "{remote_create:?}");
    assert_eq!(remote_create["kind"], "variables");
    assert_eq!(remote_create["value"]["value"], REDACTED_SENTINEL);

    let remote_upsert: Value = serde_json::from_str(
        &remote
            .handle_tool(
                "set_variable",
                &[
                    ("env".to_string(), serde_json::json!("prod")),
                    ("name".to_string(), serde_json::json!("bruno_token")),
                    ("value".to_string(), serde_json::json!(REDACTED_SENTINEL)),
                    ("scope".to_string(), serde_json::json!("orders")),
                    ("secret".to_string(), serde_json::json!(true)),
                    (
                        "description".to_string(),
                        serde_json::json!("Remote upsert preserved"),
                    ),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(remote_upsert["version"], 2, "{remote_upsert:?}");
    assert_eq!(
        state
            .profiles
            .get_variable_decrypted("prod", "orders", "bruno_token")
            .unwrap()
            .spec
            .value
            .to_display_string(),
        "bruno_secret_999"
    );

    // Remote bulk_set_variables with batch items and invalid entry
    let remote_bulk: Value = serde_json::from_str(
        &remote
            .handle_tool(
                "bulk_set_variables",
                &[
                    ("env".to_string(), serde_json::json!("prod")),
                    (
                        "variables".to_string(),
                        serde_json::json!([
                            { "name": "httpie_base_url", "value": "https://api.prod.example.com" },
                            { "name": "httpie_retries", "value": 3, "scope": "orders" },
                            { "name": "invalid space name", "value": "x" }
                        ]),
                    ),
                ]
                .into_iter()
                .collect(),
            )
            .await,
    )
    .unwrap();
    assert_eq!(remote_bulk["total"], 3, "{remote_bulk:?}");
    assert_eq!(remote_bulk["succeeded"], 2, "{remote_bulk:?}");
    assert_eq!(remote_bulk["failed"], 1, "{remote_bulk:?}");

    let remote_list: Value = serde_json::from_str(
        &remote
            .handle_tool(
                "list_variables",
                &HashMap::from([
                    ("env".to_string(), serde_json::json!("prod")),
                    ("scope".to_string(), serde_json::json!("orders")),
                ]),
            )
            .await,
    )
    .unwrap();
    assert_eq!(remote_list["count"], 2, "{remote_list:?}");

    let remote_del: Value = serde_json::from_str(
        &remote
            .handle_tool(
                "delete_variable",
                &HashMap::from([
                    ("env".to_string(), serde_json::json!("prod")),
                    ("name".to_string(), serde_json::json!("httpie_retries")),
                    ("scope".to_string(), serde_json::json!("orders")),
                ]),
            )
            .await,
    )
    .unwrap();
    assert_eq!(remote_del["deleted"], true, "{remote_del:?}");
    assert!(
        state
            .profiles
            .get_variable_masked(Some("prod"), Some("orders"), "httpie_retries")
            .is_err()
    );

    srv_handle.stop(true).await;
}
