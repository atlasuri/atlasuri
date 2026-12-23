//! Live Podman OpenLDAP + LDAPS / StartTLS / mTLS CRUD integration test suite (#67A).
//!
//! Gated behind environment variables so default offline `cargo test` stays green:
//! - `ATLASURI_LDAP_URL` (e.g. `ldap://localhost:10389`)
//! - `ATLASURI_LDAPS_URL` (e.g. `ldaps://localhost:10636`)
//! - `ATLASURI_LDAP_CA_CERT` (path to CA PEM; if unset, auto-generated certs in `target/tmp-ldap-certs/ca.pem` are checked)
//! - `ATLASURI_LDAP_CLIENT_CERT` & `ATLASURI_LDAP_CLIENT_KEY` (optional client mTLS certs)

use atlasuri::engine::compiler::prepare_execution_plan;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::probe::validate_plan;
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::SqlStore;
use atlasuri::profiles::{FileProfileLoader, ProfileRegistry};
use std::collections::HashSet;
use std::sync::Arc;
use tempfile::TempDir;

async fn run_live(yaml: &str, registry: Arc<ProfileRegistry>) -> (RunState, Vec<StepResult>) {
    let tmp = TempDir::new().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: tmp.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    );
    let (_, plan, vars) = prepare_execution_plan(yaml, None, None, &registry)
        .await
        .expect("live plan should compile");
    let run_id = plan.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&plan).unwrap())
        .unwrap();
    RunManager::new(plan, Arc::clone(&store))
        .with_profiles(registry)
        .with_resolved_variables(Arc::new(vars))
        .execute()
        .await
        .expect("live run should execute");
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ldap_live_openldap_tls_crud_negative_and_edge_cases() {
    let Ok(ldap_url) = std::env::var("ATLASURI_LDAP_URL") else {
        eprintln!(
            "skipping ldap_live_openldap_tls_crud_negative_and_edge_cases (ATLASURI_LDAP_URL not set)"
        );
        return;
    };
    let ldaps_url = std::env::var("ATLASURI_LDAPS_URL")
        .unwrap_or_else(|_| "ldaps://localhost:10636".to_string());
    let ca_cert = std::env::var("ATLASURI_LDAP_CA_CERT")
        .unwrap_or_else(|_| "target/tmp-ldap-certs/ca.pem".to_string());
    let client_cert = std::env::var("ATLASURI_LDAP_CLIENT_CERT")
        .unwrap_or_else(|_| "target/tmp-ldap-certs/client.crt".to_string());
    let client_key = std::env::var("ATLASURI_LDAP_CLIENT_KEY")
        .unwrap_or_else(|_| "target/tmp-ldap-certs/client.key".to_string());

    let bind_dn = "cn=admin,dc=planetexpress,dc=com";
    let bind_pw = "GoodNewsEveryone";
    let base_dn = "dc=planetexpress,dc=com";

    let profiles_yaml = format!(
        r#"
environments:
  default:
    tls_profiles:
      ldap_ca:
        ca_cert_path: "{ca_cert}"
        client_cert_path: "{client_cert}"
        client_key_path: "{client_key}"
        starttls: false
      ldap_starttls:
        ca_cert_path: "{ca_cert}"
        starttls: true
    connections:
      dir_ldaps:
        protocol: ldap
        endpoint: "{ldaps_url}"
        bind_dn: "{bind_dn}"
        base_dn: "{base_dn}"
        tls_profile: ldap_ca
      dir_starttls:
        protocol: ldap
        endpoint: "{ldap_url}"
        bind_dn: "{bind_dn}"
        base_dn: "{base_dn}"
        tls_profile: ldap_starttls
    auth_profiles:
      ldap_admin:
        type: credentials
        username: "{bind_dn}"
        password: "{bind_pw}"
"#
    );

    let registry = Arc::new(ProfileRegistry::new(
        None,
        Some(Arc::new(
            FileProfileLoader::from_yaml_str(&profiles_yaml).unwrap(),
        )),
    ));

    // 1. Live --probe on LDAPS (with mTLS) and StartTLS
    let probe_yaml = r#"
test: ldap.live.probe
config:
  mock_strategy: disabled
  auth_profile: ldap_admin
scenario:
  - name: ping_ldaps
    protocol: ldap
    connection: dir_ldaps
    ldap: { operation: ping }
  - name: ping_starttls
    protocol: ldap
    connection: dir_starttls
    ldap: { operation: ping }
"#;
    let probe = validate_plan(probe_yaml, None, &registry, None, true, Some("10s")).await;
    assert_eq!(probe["valid"], true, "live LDAP probe failed: {probe}");

    // 2. Negative TLS check: LDAPS without CA cert must fail
    let no_ca_yaml = format!(
        r#"
test: ldap.live.untrusted_ca
config:
  mock_strategy: disabled
scenario:
  - name: ping_untrusted
    protocol: ldap
    endpoint: "{ldaps_url}"
    ldap:
      operation: ping
      bind_dn: "{bind_dn}"
      bind_password: "{bind_pw}"
"#
    );
    let (untrusted_state, _) = run_live(&no_ca_yaml, Arc::clone(&registry)).await;
    assert!(
        matches!(untrusted_state, RunState::Failed(_)),
        "LDAPS without CA must fail"
    );

    // 3. Full CRUD over LDAPS with leading-zero, Unicode, authenticate, modify, delete
    let crud_yaml = r#"
test: ldap.live.ldaps_crud
config:
  mock_strategy: disabled
  trace_mode: full
  connection: dir_ldaps
  auth_profile: ldap_admin
scenario:
  - name: add_user
    protocol: ldap
    ldap:
      operation: add
      dn: "uid=00123,ou=people,dc=planetexpress,dc=com"
      entry:
        objectClass: ["top", "person", "organizationalPerson", "inetOrgPerson"]
        uid: "00123"
        cn: "Café 日本語"
        sn: "Tester"
        employeeNumber: "00123"
        mail: "00123@planetexpress.com"
        userPassword: "initial-secret-password"
    validate:
      - response.status == 0
      - response.body.ok == true
      - response.body.rows_affected == 1

  - name: search_created_user
    protocol: ldap
    ldap:
      operation: search
      filter: "(uid=00123)"
      attributes: ["uid", "cn", "employeeNumber", "mail"]
    validate:
      - response.status == 0
      - response.body.count == 1
      - response.body.row_count == 1
      - response.body.rows[0].uid == "00123"
      - response.body.rows[0].cn == "Café 日本語"
      - response.body.rows[0].employeeNumber == "00123"

  - name: auth_created_user
    protocol: ldap
    ldap:
      operation: authenticate
      user_dn: "uid=00123,ou=people,dc=planetexpress,dc=com"
      password: "initial-secret-password"
    validate:
      - response.status == 0
      - response.body.authenticated == true

  - name: modify_user
    protocol: ldap
    ldap:
      operation: modify
      dn: "uid=00123,ou=people,dc=planetexpress,dc=com"
      modifications:
        - op: replace
          attribute: mail
          value: "updated-00123@planetexpress.com"
        - op: add
          attribute: description
          values: ["line1", "line2"]
        - op: replace
          attribute: userPassword
          value: "rotated-secret-password"
    validate:
      - response.status == 0
      - response.body.rows_affected == 1

  - name: auth_old_password_fails_49
    protocol: ldap
    expected_status: 49
    ldap:
      operation: authenticate
      user_dn: "uid=00123,ou=people,dc=planetexpress,dc=com"
      password: "initial-secret-password"
    validate:
      - response.status == 49
      - response.body.authenticated == false

  - name: auth_rotated_password_succeeds
    protocol: ldap
    ldap:
      operation: authenticate
      user_dn: "uid=00123,ou=people,dc=planetexpress,dc=com"
      password: "rotated-secret-password"
    validate:
      - response.status == 0
      - response.body.authenticated == true

  - name: verify_modified_attributes
    protocol: ldap
    ldap:
      operation: search
      filter: "(uid=00123)"
      attributes: ["mail", "description"]
    validate:
      - response.status == 0
      - response.body.rows[0].mail == "updated-00123@planetexpress.com"
"#;
    let (crud_state, crud_res) = run_live(crud_yaml, Arc::clone(&registry)).await;
    assert_eq!(crud_state, RunState::Completed, "{crud_res:?}");
    for r in &crud_res {
        let s = serde_json::to_string(r).unwrap();
        assert!(!s.contains("initial-secret-password"));
        assert!(!s.contains("rotated-secret-password"));
        assert!(!s.contains(bind_pw));
    }

    // 4. Negative write cases on live OpenLDAP (68 alreadyExists, 65 objectClassViolation, 32 noSuchObject, 66 notAllowedOnNonLeaf)
    let negative_yaml = r#"
test: ldap.live.negative_writes
config:
  mock_strategy: disabled
  connection: dir_starttls
  auth_profile: ldap_admin
scenario:
  - name: duplicate_add_68
    protocol: ldap
    expected_status: 68
    ldap:
      operation: add
      dn: "uid=00123,ou=people,dc=planetexpress,dc=com"
      entry:
        objectClass: ["top", "person", "inetOrgPerson"]
        uid: "00123"
        cn: "Dup"
        sn: "Dup"
    validate:
      - response.status == 68
      - response.body.rows_affected == 0

  - name: missing_required_sn_65
    protocol: ldap
    expected_status: 65
    ldap:
      operation: add
      dn: "uid=invalid-oc,ou=people,dc=planetexpress,dc=com"
      entry:
        objectClass: ["top", "person", "inetOrgPerson"]
        uid: "invalid-oc"
        cn: "Missing SN"
    validate:
      - response.status == 65

  - name: modify_missing_dn_32
    protocol: ldap
    expected_status: 32
    ldap:
      operation: modify
      dn: "uid=does-not-exist-999,ou=people,dc=planetexpress,dc=com"
      modifications:
        - op: replace
          attribute: mail
          value: "x@planetexpress.com"
    validate:
      - response.status == 32

  - name: delete_missing_dn_32
    protocol: ldap
    expected_status: 32
    ldap:
      operation: delete
      dn: "uid=does-not-exist-999,ou=people,dc=planetexpress,dc=com"
    validate:
      - response.status == 32

  - name: delete_nonleaf_66
    protocol: ldap
    expected_status: 66
    ldap:
      operation: delete
      dn: "ou=people,dc=planetexpress,dc=com"
    validate:
      - response.status == 66

  - name: cleanup_user_starttls
    protocol: ldap
    ldap:
      operation: delete
      dn: "uid=00123,ou=people,dc=planetexpress,dc=com"
    validate:
      - response.status == 0
      - response.body.rows_affected == 1
"#;
    let (neg_state, neg_res) = run_live(negative_yaml, Arc::clone(&registry)).await;
    assert_eq!(neg_state, RunState::Completed, "{neg_res:?}");

    // 5. Unhandled 68 fails as Business without tripping circuit breaker
    let unhandled_68_yaml = r#"
test: ldap.live.unhandled_68
config:
  mock_strategy: disabled
  connection: dir_ldaps
  auth_profile: ldap_admin
scenario:
  - name: add_existing_fry
    protocol: ldap
    ldap:
      operation: add
      dn: "cn=Philip J. Fry,ou=people,dc=planetexpress,dc=com"
      entry:
        objectClass: ["top", "person", "inetOrgPerson"]
        uid: "fry"
        cn: "Philip J. Fry"
        sn: "Fry"
"#;
    let (u68_state, u68_res) = run_live(unhandled_68_yaml, Arc::clone(&registry)).await;
    assert!(matches!(u68_state, RunState::Failed(_)));
    assert_eq!(u68_res[0].failure_class.as_deref(), Some("business"));

    // 6. Edge case: max_entries guardrail + source: ldap streaming + multi-VU faker CRUD + cleanup
    let cap_yaml = r#"
test: ldap.live.max_entries
config:
  mock_strategy: disabled
  connection: dir_ldaps
  auth_profile: ldap_admin
scenario:
  - name: search_capped
    protocol: ldap
    ldap:
      operation: search
      filter: "(objectClass=inetOrgPerson)"
      max_entries: 1
"#;
    let (cap_state, cap_res) = run_live(cap_yaml, Arc::clone(&registry)).await;
    assert!(matches!(cap_state, RunState::Failed(_)));
    assert!(matches!(&cap_res[0].status, StepStatus::Failed(m) if m.contains("max_entries")));

    let faker_yaml = r#"
test: ldap.live.faker_multivu
config:
  mock_strategy: disabled
  connection: dir_ldaps
  auth_profile: ldap_admin
  virtual_users: 3
  iterations: 2
data_sources:
  - name: synth
    generator: faker
    fields:
      uid: "${$faker.uuid()}"
      cn: "${$faker.name()}"
      mail: "${$faker.email()}"
scenario:
  - name: create_faker_user
    protocol: ldap
    ldap:
      operation: create
      dn: "uid=${synth.uid},ou=people,dc=planetexpress,dc=com"
      entry:
        objectClass: ["top", "person", "organizationalPerson", "inetOrgPerson"]
        uid: "${synth.uid}"
        cn: "${synth.cn}"
        sn: "FakerUser"
        mail: "${synth.mail}"
        description: "atlasuri-faker-batch"
    validate:
      - response.status == 0
      - response.body.rows_affected == 1
"#;
    let (faker_state, faker_res) = run_live(faker_yaml, Arc::clone(&registry)).await;
    assert_eq!(faker_state, RunState::Completed, "{faker_res:?}");
    assert_eq!(faker_res.len(), 6);

    // Stream created faker users via source: ldap until_eof and delete them
    let cleanup_yaml = r#"
test: ldap.live.source_ldap_cleanup
config:
  mock_strategy: disabled
  connection: dir_ldaps
  auth_profile: ldap_admin
  iterations: until_eof
  trace_mode: full
data_sources:
  - name: faker_entries
    source: ldap
    connection: dir_ldaps
    auth_profile: ldap_admin
    tls_profile: ldap_ca
    base_dn: "ou=people,dc=planetexpress,dc=com"
    filter: "(description=atlasuri-faker-batch)"
    attributes: ["uid", "cn"]
scenario:
  - name: delete_streamed_user
    protocol: ldap
    ldap:
      operation: delete
      dn: "${faker_entries.dn}"
    validate:
      - response.status == 0
      - response.body.rows_affected == 1
"#;
    let (clean_state, clean_res) = run_live(cleanup_yaml, Arc::clone(&registry)).await;
    assert_eq!(clean_state, RunState::Completed, "{clean_res:?}");
    assert_eq!(clean_res.len(), 6);
    let dns: HashSet<&str> = clean_res
        .iter()
        .map(|r| {
            r.response.as_ref().unwrap().body.as_ref().unwrap()["dn"]
                .as_str()
                .unwrap()
        })
        .collect();
    assert_eq!(dns.len(), 6);
}
