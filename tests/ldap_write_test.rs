//! Comprehensive 6-layer integration test suite for LDAP write/mutation operations (#67A),
//! uniform response aliases, guardrails, streaming `source: ldap` data sources, secret redaction,
//! circuit-breaker classification, and multi-VU isolation.

use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::circuit_breaker::{FailureClass, classify_failure};
use atlasuri::engine::compiler::{Compiler, prepare_execution_plan, scrub_plan_for_storage};
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::probe::validate_plan;
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::SqlStore;
use atlasuri::profiles::ProfileRegistry;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

fn ber_len(len: usize) -> Vec<u8> {
    if len < 128 {
        vec![len as u8]
    } else if len <= 0xff {
        vec![0x81, len as u8]
    } else {
        vec![0x82, (len >> 8) as u8, (len & 0xff) as u8]
    }
}

fn wrap_tlv(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(&ber_len(payload.len()));
    out.extend_from_slice(payload);
    out
}

fn wrap_ldap_msg(msg_id_bytes: &[u8], op_tag: u8, op_payload: &[u8]) -> Vec<u8> {
    let mut inner = Vec::new();
    inner.extend_from_slice(&wrap_tlv(0x02, msg_id_bytes));
    inner.extend_from_slice(&wrap_tlv(op_tag, op_payload));
    wrap_tlv(0x30, &inner)
}

fn ldap_result_payload(rc: u8, matched: &str, msg: &str) -> Vec<u8> {
    let mut p = vec![0x0a, 0x01, rc];
    p.extend_from_slice(&wrap_tlv(0x04, matched.as_bytes()));
    p.extend_from_slice(&wrap_tlv(0x04, msg.as_bytes()));
    p
}

fn encode_search_entry(dn: &str, attrs: &[(&str, &[&str])]) -> Vec<u8> {
    let mut attr_seq = Vec::new();
    for (name, vals) in attrs {
        let mut val_set = Vec::new();
        for v in *vals {
            val_set.extend_from_slice(&wrap_tlv(0x04, v.as_bytes()));
        }
        let mut partial = Vec::new();
        partial.extend_from_slice(&wrap_tlv(0x04, name.as_bytes()));
        partial.extend_from_slice(&wrap_tlv(0x31, &val_set));
        attr_seq.extend_from_slice(&wrap_tlv(0x30, &partial));
    }
    let mut payload = Vec::new();
    payload.extend_from_slice(&wrap_tlv(0x04, dn.as_bytes()));
    payload.extend_from_slice(&wrap_tlv(0x30, &attr_seq));
    payload
}

fn read_ber_len(buf: &[u8], idx: &mut usize) -> Option<usize> {
    let b = *buf.get(*idx)?;
    *idx += 1;
    if b & 0x80 == 0 {
        Some(b as usize)
    } else {
        let n = (b & 0x7f) as usize;
        let mut len = 0usize;
        for _ in 0..n {
            len = (len << 8) | (*buf.get(*idx)? as usize);
            *idx += 1;
        }
        Some(len)
    }
}

fn read_tlv<'a>(buf: &'a [u8], idx: &mut usize) -> Option<(u8, &'a [u8])> {
    let tag = *buf.get(*idx)?;
    *idx += 1;
    let len = read_ber_len(buf, idx)?;
    let end = idx.checked_add(len)?;
    let slice = buf.get(*idx..end)?;
    *idx = end;
    Some((tag, slice))
}

type MockSearchEntry = (String, Vec<(String, Vec<String>)>);

#[derive(Clone, Debug, Default)]
struct MockLdapBehavior {
    fixed_write_rc: Option<(u8, &'static str)>,
    search_entries: Vec<MockSearchEntry>,
}

async fn spawn_mock_ldap_crud_server(
    behavior: MockLdapBehavior,
) -> (
    String,
    tokio::task::JoinHandle<()>,
    Arc<AtomicUsize>,
    Arc<Mutex<Vec<String>>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let connections = Arc::new(AtomicUsize::new(0));
    let conn_counter = Arc::clone(&connections);
    let ops_log = Arc::new(Mutex::new(Vec::new()));
    let ops_ref = Arc::clone(&ops_log);
    let state = Arc::new(Mutex::new(behavior));

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            conn_counter.fetch_add(1, Ordering::SeqCst);
            let ops_ref = Arc::clone(&ops_ref);
            let state = Arc::clone(&state);

            tokio::spawn(async move {
                let mut buf = [0u8; 8192];
                while let Ok(n) = socket.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let mut pos = 0usize;
                    while pos < n {
                        let Some((outer_tag, msg_body)) = read_tlv(&buf[..n], &mut pos) else {
                            break;
                        };
                        if outer_tag != 0x30 {
                            break;
                        }
                        let mut inner = 0usize;
                        let Some((0x02, id_bytes)) = read_tlv(msg_body, &mut inner) else {
                            break;
                        };
                        let Some((op_tag, op_body)) = read_tlv(msg_body, &mut inner) else {
                            break;
                        };

                        match op_tag {
                            // BindRequest
                            0x60 => {
                                let mut b = 0usize;
                                let _ = read_tlv(op_body, &mut b); // version
                                let dn = read_tlv(op_body, &mut b)
                                    .map(|(_, s)| String::from_utf8_lossy(s).to_string())
                                    .unwrap_or_default();
                                let pass = read_tlv(op_body, &mut b)
                                    .map(|(_, s)| String::from_utf8_lossy(s).to_string())
                                    .unwrap_or_default();
                                let (rc, msg) = if pass == "wrong-password" {
                                    (49, "Invalid credentials")
                                } else {
                                    (0, "")
                                };
                                ops_ref.lock().await.push(format!("bind:{dn}:{rc}"));
                                let resp = wrap_ldap_msg(
                                    id_bytes,
                                    0x61,
                                    &ldap_result_payload(rc, "", msg),
                                );
                                let _ = socket.write_all(&resp).await;
                            }
                            // SearchRequest
                            0x63 => {
                                ops_ref.lock().await.push("search".to_string());
                                let guard = state.lock().await;
                                for (dn, attrs) in &guard.search_entries {
                                    let refs: Vec<(&str, Vec<&str>)> = attrs
                                        .iter()
                                        .map(|(k, vs)| {
                                            (k.as_str(), vs.iter().map(String::as_str).collect())
                                        })
                                        .collect();
                                    let slice_refs: Vec<(&str, &[&str])> =
                                        refs.iter().map(|(k, vs)| (*k, vs.as_slice())).collect();
                                    let entry = wrap_ldap_msg(
                                        id_bytes,
                                        0x64,
                                        &encode_search_entry(dn, &slice_refs),
                                    );
                                    let _ = socket.write_all(&entry).await;
                                }
                                let done =
                                    wrap_ldap_msg(id_bytes, 0x65, &ldap_result_payload(0, "", ""));
                                let _ = socket.write_all(&done).await;
                            }
                            // ModifyRequest
                            0x66 => {
                                let mut m = 0usize;
                                let dn = read_tlv(op_body, &mut m)
                                    .map(|(_, s)| String::from_utf8_lossy(s).to_string())
                                    .unwrap_or_default();
                                ops_ref.lock().await.push(format!("modify:{dn}"));
                                let (rc, msg) =
                                    state.lock().await.fixed_write_rc.unwrap_or((0, ""));
                                let resp = wrap_ldap_msg(
                                    id_bytes,
                                    0x67,
                                    &ldap_result_payload(rc, "", msg),
                                );
                                let _ = socket.write_all(&resp).await;
                            }
                            // AddRequest
                            0x68 => {
                                let mut a = 0usize;
                                let dn = read_tlv(op_body, &mut a)
                                    .map(|(_, s)| String::from_utf8_lossy(s).to_string())
                                    .unwrap_or_default();
                                ops_ref.lock().await.push(format!("add:{dn}"));
                                let (rc, msg) =
                                    state.lock().await.fixed_write_rc.unwrap_or((0, ""));
                                let resp = wrap_ldap_msg(
                                    id_bytes,
                                    0x69,
                                    &ldap_result_payload(rc, "", msg),
                                );
                                let _ = socket.write_all(&resp).await;
                            }
                            // DelRequest (tag 0x4a = application primitive 10)
                            0x4a => {
                                let dn = String::from_utf8_lossy(op_body).to_string();
                                ops_ref.lock().await.push(format!("delete:{dn}"));
                                let (rc, msg) =
                                    state.lock().await.fixed_write_rc.unwrap_or((0, ""));
                                let resp = wrap_ldap_msg(
                                    id_bytes,
                                    0x6b,
                                    &ldap_result_payload(rc, "", msg),
                                );
                                let _ = socket.write_all(&resp).await;
                            }
                            // UnbindRequest
                            0x42 => return,
                            _ => return,
                        }
                    }
                }
            });
        }
    });

    (
        format!("ldap://127.0.0.1:{port}"),
        handle,
        connections,
        ops_log,
    )
}

async fn run_plan(yaml: &str, registry: Arc<ProfileRegistry>) -> (RunState, Vec<StepResult>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    );
    let (_, plan, vars) = prepare_execution_plan(yaml, None, None, &registry)
        .await
        .expect("plan should compile");
    let run_id = plan.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    RunManager::new(plan, Arc::clone(&store))
        .with_profiles(registry)
        .with_resolved_variables(Arc::new(vars))
        .execute()
        .await
        .expect("run should execute");
    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    (state, results)
}

#[test]
fn layer1_ldap_parser_schema_and_secret_scrubbing() {
    let valid_yaml = r#"
test: ldap.write.schema
config:
  mock_strategy: disabled
  ldap:
    endpoint: ldap://noop
    max_entries: 50
    max_bytes: 1048576
data_sources:
  - name: directory_users
    source: ldap
    connection: ldap://noop
    base_dn: "dc=example,dc=com"
    scope: subtree
    filter: "(objectClass=inetOrgPerson)"
    attributes: ["uid", "cn", "mail"]
scenario:
  - name: create_user
    protocol: ldap
    ldap:
      operation: add
      dn: "uid=jdoe,ou=people,dc=example,dc=com"
      entry:
        objectClass: ["top", "inetOrgPerson"]
        uid: "00123"
        cn: "Café 日本語"
        userPassword: "plain-text-user-pw"
  - name: update_user
    protocol: ldap
    ldap:
      operation: modify
      dn: "uid=jdoe,ou=people,dc=example,dc=com"
      modifications:
        - op: replace
          attribute: mail
          value: "jdoe@example.com"
        - op: delete
          attribute: description
  - name: find_user
    protocol: ldap
    ldap:
      operation: search
      base_dn: "dc=example,dc=com"
      attributes: ["uid", "cn"]
      max_entries: 10
"#;
    let plan = TestPlan::from_yaml_str(valid_yaml).expect("valid ldap write yaml should parse");
    let compiled = Compiler::compile(&plan).expect("valid ldap write plan should compile");
    let scrubbed = scrub_plan_for_storage(&compiled, &[]);
    let serialized = serde_json::to_string(&scrubbed).unwrap();
    assert!(
        !serialized.contains("plain-text-user-pw"),
        "userPassword must be scrubbed from stored plan: {serialized}"
    );
    assert!(serialized.contains("[REDACTED]"));

    // Unknown keys in ldap and ldap.modifications[*] must fail loudly
    let bad_yaml = r#"
test: ldap.write.bad_key
scenario:
  - name: bad
    protocol: ldap
    ldap:
      operation: modify
      dn: "uid=a,dc=example,dc=com"
      bogus_ldap_key: true
      modifications:
        - op: replace
          attribute: mail
          value: "x@y.com"
          unknown_mod_field: 1
"#;
    let err = TestPlan::from_yaml_str(bad_yaml).unwrap_err().to_string();
    assert!(err.contains("bogus_ldap_key"), "{err}");
    assert!(err.contains("unknown_mod_field"), "{err}");

    // Circuit-breaker classification contract for LDAP
    assert_eq!(
        classify_failure(false, "ldap", Some(68), "LDAP Error 68"),
        FailureClass::Business
    );
    assert_eq!(
        classify_failure(false, "ldap", Some(32), "LDAP Error 32"),
        FailureClass::Business
    );
    assert_eq!(
        classify_failure(false, "ldap", Some(19), "LDAP Error 19"),
        FailureClass::Business
    );
    assert_eq!(
        classify_failure(false, "ldap", Some(65), "LDAP Error 65"),
        FailureClass::Business
    );
    assert_eq!(
        classify_failure(false, "ldap", Some(66), "LDAP Error 66"),
        FailureClass::Business
    );
    assert_eq!(
        classify_failure(false, "ldap", Some(51), "LDAP Error 51"),
        FailureClass::System
    );
    assert_eq!(
        classify_failure(true, "ldap", None, "connection refused"),
        FailureClass::System
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn layer2_3_4_ldap_crud_uniform_aliases_and_secret_redaction() {
    let (ep, handle, _conns, ops_log) = spawn_mock_ldap_crud_server(MockLdapBehavior {
        fixed_write_rc: None,
        search_entries: vec![(
            "uid=00123,ou=people,dc=example,dc=com".to_string(),
            vec![
                ("uid".to_string(), vec!["00123".to_string()]),
                ("cn".to_string(), vec!["Café 日本語".to_string()]),
                (
                    "mail".to_string(),
                    vec!["a@example.com".to_string(), "b@example.com".to_string()],
                ),
            ],
        )],
    })
    .await;

    let reg = Arc::new(ProfileRegistry::new(None, None));
    let yaml = format!(
        r#"
test: ldap.crud.e2e
config:
  mock_strategy: disabled
  trace_mode: full
  strict_variables: true
  ldap:
    endpoint: "{ep}"
    bind_dn: "cn=admin,dc=example,dc=com"
    bind_password: "secret-bind-password"
    base_dn: "dc=example,dc=com"
    pool_size: 2
scenario:
  - name: add_entry
    protocol: ldap
    ldap:
      operation: create
      dn: "uid=00123,ou=people,dc=example,dc=com"
      entry:
        objectClass: ["top", "inetOrgPerson"]
        uid: "00123"
        cn: "Café 日本語"
        userPassword: "secret-entry-password"
    validate:
      - response.status == 0
      - response.body.ok == true
      - response.body.rows_affected == 1

  - name: search_entry
    protocol: ldap
    ldap:
      operation: search
      filter: "(uid=00123)"
    extract:
      found_dn: response.body.rows[0].dn
      found_uid: response.body.rows[0].uid
    validate:
      - response.status == 0
      - response.body.count == 1
      - response.body.row_count == 1
      - response.body.entries[0].uid == "00123"
      - response.body.rows[0].cn == "Café 日本語"

  - name: modify_entry
    protocol: ldap
    ldap:
      operation: update
      dn: "${{found_dn}}"
      modifications:
        - op: replace
          attribute: mail
          value: "updated@example.com"
        - op: add
          attribute: description
          values: ["first", "second"]
        - op: delete
          attribute: telephoneNumber
        - op: replace
          attribute: unicodePwd
          value: "secret-new-unicode-pwd"
    validate:
      - response.status == 0
      - response.body.rows_affected == 1

  - name: delete_entry
    protocol: ldap
    ldap:
      operation: delete
      dn: "${{found_dn}}"
    validate:
      - response.status == 0
      - response.body.rows_affected == 1
"#
    );

    let (state, results) = run_plan(&yaml, reg).await;
    assert_eq!(state, RunState::Completed, "{results:?}");
    assert_eq!(results.len(), 4);
    for r in &results {
        assert_eq!(r.status, StepStatus::Success, "{r:?}");
        let serialized = serde_json::to_string(r).unwrap();
        assert!(!serialized.contains("secret-bind-password"), "{serialized}");
        assert!(
            !serialized.contains("secret-entry-password"),
            "{serialized}"
        );
        assert!(
            !serialized.contains("secret-new-unicode-pwd"),
            "{serialized}"
        );
    }

    let recorded = ops_log.lock().await.clone();
    assert!(recorded.contains(&"add:uid=00123,ou=people,dc=example,dc=com".to_string()));
    assert!(recorded.contains(&"modify:uid=00123,ou=people,dc=example,dc=com".to_string()));
    assert!(recorded.contains(&"delete:uid=00123,ou=people,dc=example,dc=com".to_string()));

    handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn layer2_5_6_negative_write_errors_cb_guardrails_and_streaming_source() {
    // 1. Business error (68 alreadyExists) does NOT trip circuit breaker
    let (ep_biz, h_biz, _, _) = spawn_mock_ldap_crud_server(MockLdapBehavior {
        fixed_write_rc: Some((68, "Entry already exists")),
        search_entries: Vec::new(),
    })
    .await;
    let reg = Arc::new(ProfileRegistry::new(None, None));
    let biz_yaml = format!(
        r#"
test: ldap.negative.business_no_trip
config:
  mock_strategy: disabled
  iterations: 4
  circuit_breaker:
    enabled: true
    consecutive_failures: 2
    min_samples: 2
  ldap:
    endpoint: "{ep_biz}"
    bind_dn: "cn=admin,dc=example,dc=com"
    bind_password: "pw"
scenario:
  - name: add_dup
    protocol: ldap
    ldap:
      operation: add
      dn: "uid=dup,dc=example,dc=com"
      entry:
        cn: "Dup"
"#
    );
    let (_s, biz_results) = run_plan(&biz_yaml, Arc::clone(&reg)).await;
    assert_eq!(biz_results.len(), 4, "rc=68 must not trip circuit breaker");
    for r in &biz_results {
        assert_eq!(r.failure_class.as_deref(), Some("business"));
        assert!(
            matches!(&r.status, StepStatus::Failed(m) if m.contains("LDAP Error 68")),
            "{r:?}"
        );
    }

    // expected_status: 68 lets negative test succeed cleanly
    let expected_yaml = format!(
        r#"
test: ldap.negative.expected_68
config:
  mock_strategy: disabled
  ldap:
    endpoint: "{ep_biz}"
    bind_dn: "cn=admin,dc=example,dc=com"
    bind_password: "pw"
scenario:
  - name: add_dup_expected
    protocol: ldap
    expected_status: 68
    ldap:
      operation: add
      dn: "uid=dup,dc=example,dc=com"
      entry:
        cn: "Dup"
    validate:
      - response.status == 68
      - response.body.rows_affected == 0
"#
    );
    let (exp_state, exp_res) = run_plan(&expected_yaml, Arc::clone(&reg)).await;
    assert_eq!(exp_state, RunState::Completed, "{exp_res:?}");
    h_biz.abort();

    // 2. System error (51 busy) trips circuit breaker
    let (ep_sys, h_sys, _, _) = spawn_mock_ldap_crud_server(MockLdapBehavior {
        fixed_write_rc: Some((51, "Server busy")),
        search_entries: Vec::new(),
    })
    .await;
    let sys_yaml = format!(
        r#"
test: ldap.negative.system_trips_cb
config:
  mock_strategy: disabled
  iterations: 6
  circuit_breaker:
    enabled: true
    consecutive_failures: 2
    min_samples: 2
  ldap:
    endpoint: "{ep_sys}"
    bind_dn: "cn=admin,dc=example,dc=com"
    bind_password: "pw"
scenario:
  - name: add_busy
    protocol: ldap
    ldap:
      operation: add
      dn: "uid=busy,dc=example,dc=com"
      entry:
        cn: "Busy"
"#
    );
    let (_s, sys_results) = run_plan(&sys_yaml, Arc::clone(&reg)).await;
    assert!(
        sys_results.len() < 6,
        "rc=51 must trip circuit breaker before 6 iterations, got {}",
        sys_results.len()
    );
    assert_eq!(sys_results[0].failure_class.as_deref(), Some("system"));
    h_sys.abort();

    // 3. Guardrails (max_entries & max_bytes) + streaming source: ldap (until_eof) + multi-VU pool reuse
    let (ep_stream, h_stream, conns, _) = spawn_mock_ldap_crud_server(MockLdapBehavior {
        fixed_write_rc: None,
        search_entries: vec![
            (
                "uid=001,dc=example,dc=com".to_string(),
                vec![("uid".to_string(), vec!["001".to_string()])],
            ),
            (
                "uid=002,dc=example,dc=com".to_string(),
                vec![("uid".to_string(), vec!["002".to_string()])],
            ),
            (
                "uid=003,dc=example,dc=com".to_string(),
                vec![("uid".to_string(), vec!["003".to_string()])],
            ),
        ],
    })
    .await;

    let cap_yaml = format!(
        r#"
test: ldap.guardrail.max_entries
config:
  mock_strategy: disabled
  ldap:
    endpoint: "{ep_stream}"
    bind_dn: "cn=admin,dc=example,dc=com"
    bind_password: "pw"
    base_dn: "dc=example,dc=com"
scenario:
  - name: too_many
    protocol: ldap
    ldap:
      operation: search
      max_entries: 2
"#
    );
    let (cap_state, cap_res) = run_plan(&cap_yaml, Arc::clone(&reg)).await;
    assert!(matches!(cap_state, RunState::Failed(_)));
    assert!(
        matches!(&cap_res[0].status, StepStatus::Failed(m) if m.contains("max_entries")),
        "{cap_res:?}"
    );

    let stream_yaml = format!(
        r#"
test: ldap.source_ldap.until_eof
config:
  mock_strategy: disabled
  trace_mode: full
  iterations: until_eof
  virtual_users: 2
  ldap:
    endpoint: "{ep_stream}"
    bind_dn: "cn=admin,dc=example,dc=com"
    bind_password: "pw"
    base_dn: "dc=example,dc=com"
    pool_size: 2
data_sources:
  - name: users
    source: ldap
    connection: "{ep_stream}"
    base_dn: "dc=example,dc=com"
    filter: "(objectClass=person)"
    sampling: sequential
scenario:
  - name: echo_user
    protocol: ldap
    endpoint: ldap://noop
    ldap:
      operation: add
      dn: "${{users.dn}}"
      entry:
        uid: "${{users.uid}}"
    validate:
      - response.status == 0
      - response.body.rows_affected == 1
"#
    );
    let probe = validate_plan(&stream_yaml, None, &reg, None, true, Some("5s")).await;
    assert_eq!(probe["valid"], true, "probe failed: {probe}");

    let (stream_state, stream_res) = run_plan(&stream_yaml, Arc::clone(&reg)).await;
    assert_eq!(stream_state, RunState::Completed, "{stream_res:?}");
    assert_eq!(stream_res.len(), 3, "expected 3 streamed LDAP entries");
    assert!(conns.load(Ordering::SeqCst) <= 4);

    h_stream.abort();
}
