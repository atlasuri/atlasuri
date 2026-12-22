use actix_web::{App, HttpServer, web};
use atlasuri::admin::auth::ServerAuthConfig;
use atlasuri::admin::metrics::PrometheusMetrics;
use atlasuri::admin::server::{
    AppState, RunLimiter, SystemMetricSnapshot, SystemStatus, configure_admin_routes,
};
use atlasuri::dsl::dsl_parser::{Step, TestPlan};
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::context::VuContext;
use atlasuri::engine::ldap::LdapExecutor;
use atlasuri::engine::manager::{RunManager, multi_thread_runtime_handle};
use atlasuri::engine::protocol::ProtocolExecutor;
use atlasuri::engine::storage::SqlStore;
use atlasuri::profiles::SledProfileStore;
use atlasuri::testcases::store::SledTestCaseStore;
use serde_json::Value;
use std::collections::VecDeque;
use std::net::TcpListener;
use std::sync::Arc;
use tempfile::{TempDir, tempdir};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener as TokioTcpListener;
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::RwLock;
use tokio::time::{Duration, sleep};

fn ber_len(len: usize) -> Vec<u8> {
    if len < 128 {
        vec![len as u8]
    } else if len < 256 {
        vec![0x81, len as u8]
    } else {
        vec![0x82, (len >> 8) as u8, (len & 0xff) as u8]
    }
}

fn ber_tlv(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 3 + payload.len());
    out.push(tag);
    out.extend_from_slice(&ber_len(payload.len()));
    out.extend_from_slice(payload);
    out
}

fn ber_octet(s: &str) -> Vec<u8> {
    ber_tlv(0x04, s.as_bytes())
}

fn ber_enum(val: u8) -> Vec<u8> {
    ber_tlv(0x0A, &[val])
}

fn parse_tlv(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    if input.len() < 2 {
        return None;
    }
    let tag = input[0];
    let (len, hdr_len) = if input[1] & 0x80 == 0 {
        (input[1] as usize, 2)
    } else {
        let num_octets = (input[1] & 0x7f) as usize;
        if input.len() < 2 + num_octets {
            return None;
        }
        let mut l = 0usize;
        for &b in &input[2..2 + num_octets] {
            l = (l << 8) | (b as usize);
        }
        (l, 2 + num_octets)
    };
    if input.len() < hdr_len + len {
        return None;
    }
    Some((tag, &input[hdr_len..hdr_len + len], &input[hdr_len + len..]))
}

fn wrap_ldap_msg(msg_id_bytes: &[u8], op_tag: u8, op_payload: &[u8]) -> Vec<u8> {
    let mut inner = Vec::new();
    inner.extend_from_slice(&ber_tlv(0x02, msg_id_bytes));
    inner.extend_from_slice(&ber_tlv(op_tag, op_payload));
    ber_tlv(0x30, &inner)
}

fn ldap_result_payload(rc: u8, msg: &str) -> Vec<u8> {
    let mut p = Vec::new();
    p.extend_from_slice(&ber_enum(rc));
    p.extend_from_slice(&ber_octet(""));
    p.extend_from_slice(&ber_octet(msg));
    p
}

fn search_entry_payload(dn: &str, attrs: &[(&str, &[&str])]) -> Vec<u8> {
    let mut attr_seq = Vec::new();
    for (name, vals) in attrs {
        let mut val_set = Vec::new();
        for v in *vals {
            val_set.extend_from_slice(&ber_octet(v));
        }
        let mut partial = Vec::new();
        partial.extend_from_slice(&ber_octet(name));
        partial.extend_from_slice(&ber_tlv(0x31, &val_set));
        attr_seq.extend_from_slice(&ber_tlv(0x30, &partial));
    }
    let mut p = Vec::new();
    p.extend_from_slice(&ber_octet(dn));
    p.extend_from_slice(&ber_tlv(0x30, &attr_seq));
    p
}

/// Spawns an async local BER mock LDAP server supporting:
/// - `BindRequest` (`0x60`)
/// - `SearchRequest` (`0x63`):
///   - `ou=missing,dc=example,dc=com` -> `NoSuchObject` (`32`)
///   - filter containing `slow` -> sends 1 entry immediately, pauses 250ms, then `SearchResultDone(0)`
///     so callers with `<200ms` timeout drop `simple-ldap`'s `StreamDropWrapper` mid-stream
///   - filter containing `jdoe` -> sends 1 entry + `SearchResultDone(0)`
/// - `UnbindRequest` (`0x42`)
async fn spawn_mock_ldap_server() -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TokioTcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    while let Some((outer_tag, msg_body, rest)) = parse_tlv(&buf) {
                        let consumed = buf.len() - rest.len();
                        if outer_tag != 0x30 {
                            buf.drain(..consumed);
                            continue;
                        }
                        let Some((id_tag, id_bytes, after_id)) = parse_tlv(msg_body) else {
                            buf.drain(..consumed);
                            continue;
                        };
                        if id_tag != 0x02 {
                            buf.drain(..consumed);
                            continue;
                        }
                        let id_copy = id_bytes.to_vec();
                        let Some((op_tag, op_body, _)) = parse_tlv(after_id) else {
                            buf.drain(..consumed);
                            continue;
                        };

                        match op_tag {
                            // BindRequest
                            0x60 => {
                                let Some((_, _ver, after_ver)) = parse_tlv(op_body) else {
                                    return;
                                };
                                let Some((_, dn_bytes, after_dn)) = parse_tlv(after_ver) else {
                                    return;
                                };
                                let Some((_, pw_bytes, _)) = parse_tlv(after_dn) else {
                                    return;
                                };
                                let dn = String::from_utf8_lossy(dn_bytes);
                                let pw = String::from_utf8_lossy(pw_bytes);
                                let (rc, msg) = if (dn == "cn=admin,dc=example,dc=com"
                                    && pw == "admin-pass")
                                    || (dn == "uid=jdoe,ou=users,dc=example,dc=com"
                                        && pw == "jdoe-secret")
                                {
                                    (0u8, "")
                                } else {
                                    (49u8, "Invalid credentials")
                                };
                                let resp =
                                    wrap_ldap_msg(&id_copy, 0x61, &ldap_result_payload(rc, msg));
                                if sock.write_all(&resp).await.is_err() {
                                    return;
                                }
                            }
                            // SearchRequest
                            0x63 => {
                                let Some((_, base_bytes, _)) = parse_tlv(op_body) else {
                                    return;
                                };
                                let base_dn = String::from_utf8_lossy(base_bytes);
                                if base_dn == "ou=missing,dc=example,dc=com" {
                                    let done = wrap_ldap_msg(
                                        &id_copy,
                                        0x65,
                                        &ldap_result_payload(32, "No such object"),
                                    );
                                    let _ = sock.write_all(&done).await;
                                } else if op_body.windows(4).any(|w| w == b"slow") {
                                    let entry = wrap_ldap_msg(
                                        &id_copy,
                                        0x64,
                                        &search_entry_payload(
                                            "uid=slow,ou=users,dc=example,dc=com",
                                            &[("uid", &["slow"]), ("cn", &["Slow User"])],
                                        ),
                                    );
                                    if sock.write_all(&entry).await.is_err() {
                                        return;
                                    }
                                    sleep(Duration::from_millis(250)).await;
                                    let done =
                                        wrap_ldap_msg(&id_copy, 0x65, &ldap_result_payload(0, ""));
                                    let _ = sock.write_all(&done).await;
                                } else if op_body.windows(4).any(|w| w == b"jdoe") {
                                    let entry = wrap_ldap_msg(
                                        &id_copy,
                                        0x64,
                                        &search_entry_payload(
                                            "uid=jdoe,ou=users,dc=example,dc=com",
                                            &[
                                                ("uid", &["jdoe"]),
                                                ("cn", &["Jane Doe"]),
                                                ("mail", &["jane@example.com"]),
                                            ],
                                        ),
                                    );
                                    let done =
                                        wrap_ldap_msg(&id_copy, 0x65, &ldap_result_payload(0, ""));
                                    let _ = sock.write_all(&entry).await;
                                    let _ = sock.write_all(&done).await;
                                } else {
                                    let done =
                                        wrap_ldap_msg(&id_copy, 0x65, &ldap_result_payload(0, ""));
                                    let _ = sock.write_all(&done).await;
                                }
                            }
                            // UnbindRequest
                            0x42 => return,
                            _ => {}
                        }
                        buf.drain(..consumed);
                    }
                    match sock.read(&mut tmp).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                }
            });
        }
    });
    (port, handle)
}

fn spawn_actix_admin_server(
    max_concurrent_runs: usize,
    max_active_vus: u32,
) -> (String, actix_web::dev::ServerHandle, Arc<SqlStore>, TempDir) {
    let temp = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: temp.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let feed_store =
        Arc::new(atlasuri::engine::feed_store::FeedStore::from_env(store.data_dir()).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    let run_runtime = multi_thread_runtime_handle();

    let state = web::Data::new(AppState {
        status: Arc::new(RwLock::new(SystemStatus {
            atlasuri_core: "Active".to_string(),
            storage_backend: "sqlite".to_string(),
            storage_status: "Healthy".to_string(),
            cluster_mode: "standalone".to_string(),
            managers_online: 1,
            workers_online: 1,
            sled_store: "Green".to_string(),
            postgres_store: "Disabled (SQLite)".to_string(),
            mcp_server: "Disabled".to_string(),
            uptime_seconds: 1,
            version: env!("CARGO_PKG_VERSION").to_string(),
            live_stats_interval: "1m".to_string(),
        })),
        metrics_history: Arc::new(RwLock::new(VecDeque::<SystemMetricSnapshot>::new())),
        store: Arc::clone(&store),
        feed_store,
        profiles,
        testcases,
        limiter: Arc::new(RunLimiter::new(max_concurrent_runs, max_active_vus)),
        auth: Arc::new(ServerAuthConfig::disabled()),
        prometheus: Arc::new(PrometheusMetrics::new()),
        retention_ttl: None,
        retention_max_runs: None,
        distributed_dispatch: false,
        run_runtime,
        live_stats_interval: atlasuri::engine::config::LiveStatsInterval::OneMinute,
        live_registry: Arc::new(atlasuri::metrics::LiveRunRegistry::new()),
    });

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes)
    })
    .workers(4)
    .listen(listener)
    .unwrap()
    .run();
    let server_handle = server.handle();
    tokio::spawn(server);

    (
        format!("http://127.0.0.1:{port}"),
        server_handle,
        store,
        temp,
    )
}

async fn poll_run_until_terminal(client: &reqwest::Client, base_url: &str, run_id: &str) -> Value {
    let url = format!("{base_url}/api/v1/tests/runs/{run_id}");
    let mut last_status = 0u16;
    let mut last_body = Value::Null;
    for _ in 0..300 {
        let resp = client.get(&url).send().await.unwrap();
        last_status = resp.status().as_u16();
        if resp.status().is_success() {
            let body: Value = resp.json().await.unwrap();
            let state_val = &body["state"];
            let is_terminal = match state_val.as_str() {
                Some("Completed" | "Cancelled") => true,
                Some(s) if s.starts_with("Failed") => true,
                _ => state_val.get("Failed").is_some(),
            };
            if is_terminal {
                return body;
            }
            last_body = body;
        }
        sleep(Duration::from_millis(50)).await;
    }
    panic!("Timed out waiting for run {run_id} (last_status={last_status}, last_body={last_body})");
}

fn assert_no_runtime_panic(run_detail: &Value) {
    let rendered = serde_json::to_string(run_detail).unwrap();
    assert!(
        !rendered.contains("can call blocking only when running on the multi-threaded runtime"),
        "Unexpected Tokio runtime panic in run detail: {rendered}"
    );
    assert!(
        !rendered.contains("VU task panicked"),
        "Unexpected VU task panic in run detail: {rendered}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_actix_server_100_vu_ldap_stress_and_replay_and_testcase_no_panic() {
    let (ldap_port, ldap_handle) = spawn_mock_ldap_server().await;
    let (base_url, server_handle, _store, _temp) = spawn_actix_admin_server(10, 500);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Submit 100-VU LDAP Stress plan through real Actix-web workers (search + auth + expected 32)
    let stress_yaml = format!(
        r#"
test: ldap.stress_100_vu
config:
  mock_strategy: disabled
  virtual_users: 100
  timeout: "30s"
  ldap:
    endpoint: "ldap://127.0.0.1:{ldap_port}"
    bind_dn: "cn=admin,dc=example,dc=com"
    bind_password: "admin-pass"
    base_dn: "dc=example,dc=com"
    pool_size: 16
    timeout: "5s"
scenario:
  - name: ldap_search_user
    protocol: ldap
    ldap:
      operation: search
      scope: subtree
      filter: "(uid=jdoe)"
      attributes: ["uid", "cn", "mail"]
    validate:
      - response.status == 0
      - json.count == 1
      - json.entries[0].cn == "Jane Doe"
  - name: ldap_auth_user
    protocol: ldap
    ldap:
      operation: authenticate
      scope: subtree
      filter: "(uid=jdoe)"
      password: "jdoe-secret"
    validate:
      - response.status == 0
      - json.authenticated == true
  - name: ldap_missing_branch
    protocol: ldap
    expected_status: [32]
    ldap:
      operation: search
      base_dn: "ou=missing,dc=example,dc=com"
      filter: "(uid=nobody)"
    validate:
      - response.status == 32
"#
    );

    let submit_resp = client
        .post(format!("{base_url}/api/v1/tests/run"))
        .json(&serde_json::json!({ "yaml_content": stress_yaml }))
        .send()
        .await
        .unwrap();
    assert_eq!(submit_resp.status().as_u16(), 202);
    let submitted: Value = submit_resp.json().await.unwrap();
    let run_id = submitted["run_id"].as_str().unwrap().to_string();

    let detail = poll_run_until_terminal(&client, &base_url, &run_id).await;
    assert_no_runtime_panic(&detail);
    assert_eq!(
        detail["state"].as_str(),
        Some("Completed"),
        "detail={detail}"
    );
    let vu_stats = detail["vu_stats"].as_array().unwrap();
    assert_eq!(vu_stats.len(), 100, "Expected 100 VU stats entries");
    assert!(
        vu_stats.iter().all(|v| v["state"] == "Completed"),
        "All 100 VUs must complete cleanly: {detail}"
    );

    // 2. Submit LDAP run that intentionally triggers simple-ldap StreamDropWrapper::drop() timeout
    //    across 20 VUs under Actix server without panicking on block_in_place
    let slow_drop_yaml = format!(
        r#"
test: ldap.stream_drop_timeout_20_vu
config:
  mock_strategy: disabled
  virtual_users: 20
  timeout: "15s"
  ldap:
    endpoint: "ldap://127.0.0.1:{ldap_port}"
    bind_dn: "cn=admin,dc=example,dc=com"
    bind_password: "admin-pass"
    base_dn: "dc=example,dc=com"
    pool_size: 16
    timeout: "80ms"
scenario:
  - name: ldap_slow_stream_timeout
    protocol: ldap
    ldap:
      operation: search
      scope: subtree
      filter: "(uid=slow)"
"#
    );

    let slow_submit = client
        .post(format!("{base_url}/api/v1/tests/run"))
        .json(&serde_json::json!({ "yaml_content": slow_drop_yaml }))
        .send()
        .await
        .unwrap();
    assert_eq!(slow_submit.status().as_u16(), 202);
    let slow_id = slow_submit.json::<Value>().await.unwrap()["run_id"]
        .as_str()
        .unwrap()
        .to_string();

    let slow_detail = poll_run_until_terminal(&client, &base_url, &slow_id).await;
    assert_no_runtime_panic(&slow_detail);
    let failed_reason = slow_detail["state"]["Failed"].as_str().unwrap_or("");
    assert!(
        failed_reason.contains("timed out"),
        "Expected timeout failure in Failed state: {slow_detail}"
    );

    // 3. Replay the 100-VU run via Actix REST API (override virtual_users: 20)
    let replay_resp = client
        .post(format!("{base_url}/api/v1/tests/runs/{run_id}/replay"))
        .json(&serde_json::json!({ "config": { "virtual_users": 20 } }))
        .send()
        .await
        .unwrap();
    assert_eq!(replay_resp.status().as_u16(), 202);
    let replay_id = replay_resp.json::<Value>().await.unwrap()["run_id"]
        .as_str()
        .unwrap()
        .to_string();

    let replay_detail = poll_run_until_terminal(&client, &base_url, &replay_id).await;
    assert_no_runtime_panic(&replay_detail);
    assert_eq!(
        replay_detail["state"].as_str(),
        Some("Completed"),
        "replay_detail={replay_detail}"
    );
    assert_eq!(replay_detail["vu_stats"].as_array().unwrap().len(), 20);

    // 4. Create & run a managed TestCase via Actix REST API (override virtual_users: 20)
    let tc_resp = client
        .post(format!("{base_url}/api/v1/testcases"))
        .json(&serde_json::json!({ "yaml_content": stress_yaml }))
        .send()
        .await
        .unwrap();
    assert_eq!(tc_resp.status().as_u16(), 201);
    let tc_id = tc_resp.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    let tc_run_resp = client
        .post(format!("{base_url}/api/v1/testcases/{tc_id}/run"))
        .json(&serde_json::json!({ "overrides": { "virtual_users": 20 } }))
        .send()
        .await
        .unwrap();
    assert_eq!(tc_run_resp.status().as_u16(), 202);
    let tc_run_id = tc_run_resp.json::<Value>().await.unwrap()["run_id"]
        .as_str()
        .unwrap()
        .to_string();

    let tc_detail = poll_run_until_terminal(&client, &base_url, &tc_run_id).await;
    assert_no_runtime_panic(&tc_detail);
    assert_eq!(
        tc_detail["state"].as_str(),
        Some("Completed"),
        "tc_detail={tc_detail}"
    );
    assert_eq!(tc_detail["vu_stats"].as_array().unwrap().len(), 20);

    server_handle.stop(false).await;
    ldap_handle.abort();
}

#[tokio::test]
async fn test_current_thread_direct_ldap_executor_and_run_manager_no_panic_on_stream_drop() {
    assert_eq!(
        Handle::current().runtime_flavor(),
        RuntimeFlavor::CurrentThread,
        "Test must run on a single-threaded Tokio runtime to cover Actix worker behavior"
    );

    let (ldap_port, ldap_handle) = spawn_mock_ldap_server().await;

    // 1. Direct LdapExecutor call on current_thread forcing StreamDropWrapper::drop() on timeout
    let slow_step: Step = serde_yaml::from_str(&format!(
        r#"
name: slow_search
protocol: ldap
endpoint: "ldap://127.0.0.1:{ldap_port}"
ldap:
  operation: search
  base_dn: "dc=example,dc=com"
  filter: "(uid=slow)"
  bind_dn: "cn=admin,dc=example,dc=com"
  bind_password: "admin-pass"
"#
    ))
    .unwrap();

    let mut ctx = VuContext::new("ct-direct-ldap".to_string(), 0);
    ctx.ldap_defaults = Some(serde_yaml::from_str(r#"timeout: "80ms""#).unwrap());

    let err = LdapExecutor
        .execute(&slow_step, &mut ctx)
        .await
        .expect_err("slow search must return timeout error cleanly instead of panicking");
    assert!(
        err.to_string().contains("timed out"),
        "expected timeout error, got: {err}"
    );

    // 2. Direct RunManager::execute call from current_thread across 20 VUs hitting slow + fast LDAP
    let plan_yaml = format!(
        r#"
test: ldap.current_thread_run_manager
config:
  mock_strategy: disabled
  virtual_users: 20
  timeout: "15s"
  ldap:
    endpoint: "ldap://127.0.0.1:{ldap_port}"
    bind_dn: "cn=admin,dc=example,dc=com"
    bind_password: "admin-pass"
    base_dn: "dc=example,dc=com"
    pool_size: 8
    timeout: "80ms"
scenario:
  - name: fast_search
    protocol: ldap
    ldap:
      operation: search
      filter: "(uid=jdoe)"
    validate:
      - response.status == 0
      - json.count == 1
  - name: slow_search_timeout
    protocol: ldap
    ldap:
      operation: search
      filter: "(uid=slow)"
"#
    );

    let temp = tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: temp.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    );
    let plan = TestPlan::from_yaml_str(&plan_yaml).unwrap();
    let exec_plan = Compiler::compile(&plan).unwrap();
    let run_id = exec_plan.run_id.clone();

    RunManager::new(exec_plan, Arc::clone(&store))
        .execute()
        .await
        .unwrap();

    let state = store.get_run_state(&run_id).unwrap().unwrap();
    assert!(
        !state.contains("VU task panicked"),
        "RunManager must not panic on current_thread runtime: {state}"
    );
    assert!(
        !state.contains("can call blocking only when running on the multi-threaded runtime"),
        "Unexpected Tokio runtime panic in state: {state}"
    );
    assert!(
        state.contains("timed out"),
        "Expected timeout failure in state, got: {state}"
    );

    ldap_handle.abort();
}
