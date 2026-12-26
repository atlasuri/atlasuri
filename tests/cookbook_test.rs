use actix_web::{App, HttpRequest, HttpResponse, HttpServer, web};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::StorageConfig;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::state::{RunState, StepResult, StepStatus};
use atlasuri::engine::storage::SqlStore;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::{TempDir, tempdir};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn make_temp_store() -> (Arc<SqlStore>, TempDir) {
    let temp = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: temp.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    (store, temp)
}

fn collect_yaml_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                files.extend(collect_yaml_files(&path));
            } else if path.extension().and_then(|s| s.to_str()) == Some("yaml") {
                files.push(path);
            }
        }
    }
    files.sort();
    files
}

fn parse_query_params(query: &str) -> Map<String, Value> {
    let mut args = Map::new();
    for pair in query.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let decoded_k = url_decode(k);
        let decoded_v = url_decode(v);
        args.insert(decoded_k, Value::String(decoded_v));
    }
    args
}

fn url_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(h), Some(l)) = (
                    (bytes[i + 1] as char).to_digit(16),
                    (bytes[i + 2] as char).to_digit(16),
                ) {
                    out.push(((h << 4) | l) as u8);
                    i += 3;
                    continue;
                }
                out.push(bytes[i]);
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

fn extract_headers_map(req: &HttpRequest) -> Map<String, Value> {
    let mut map = Map::new();
    for (k, v) in req.headers() {
        if let Ok(val_str) = v.to_str() {
            map.insert(k.as_str().to_string(), Value::String(val_str.to_string()));
        }
    }
    map
}

async fn httpbin_get(req: HttpRequest) -> HttpResponse {
    let args = parse_query_params(req.query_string());
    let headers = extract_headers_map(&req);
    let url = format!("http://localhost{}", req.uri());
    HttpResponse::Ok().json(json!({
        "args": args,
        "headers": headers,
        "url": url,
    }))
}

async fn httpbin_echo_with_body(req: HttpRequest, body: web::Bytes) -> HttpResponse {
    let args = parse_query_params(req.query_string());
    let headers = extract_headers_map(&req);
    let data = String::from_utf8_lossy(&body).to_string();
    let parsed_json: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let is_form = req
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| {
            ct.to_ascii_lowercase()
                .contains("application/x-www-form-urlencoded")
        });
    let form = if is_form {
        Value::Object(parse_query_params(&data))
    } else {
        Value::Object(Map::new())
    };
    let url = format!("http://localhost{}", req.uri());
    HttpResponse::Ok().json(json!({
        "args": args,
        "data": data,
        "form": form,
        "headers": headers,
        "json": parsed_json,
        "url": url,
    }))
}

async fn httpbin_response_headers(req: HttpRequest) -> HttpResponse {
    let args = parse_query_params(req.query_string());
    let mut builder = HttpResponse::Ok();
    let mut json_map = Map::new();
    for (k, v) in &args {
        if let Some(s) = v.as_str() {
            builder.insert_header((k.as_str(), s));
            json_map.insert(k.clone(), Value::String(s.to_string()));
        }
    }
    builder.json(Value::Object(json_map))
}

async fn httpbin_redirect(path: web::Path<u32>) -> HttpResponse {
    let hops = path.into_inner();
    let location = if hops > 1 {
        format!("/redirect/{}", hops - 1)
    } else {
        "/get".to_string()
    };
    HttpResponse::Found()
        .insert_header(("Location", location))
        .finish()
}

async fn httpbin_xml() -> HttpResponse {
    HttpResponse::Ok()
        .content_type("application/xml")
        .body("<?xml version='1.0' encoding='us-ascii'?><slideshow title=\"Sample Slide Show\"/>")
}

async fn httpbin_html() -> HttpResponse {
    HttpResponse::Ok()
        .content_type("text/html; charset=utf-8")
        .body("<!DOCTYPE html><html><body><h1>Herman Melville - Moby-Dick</h1></body></html>")
}

async fn httpbin_bytes(path: web::Path<usize>) -> HttpResponse {
    let n = path.into_inner();
    let payload: Vec<u8> = (0..n).map(|i| ((i * 37 + 0xFF) & 0xFF) as u8).collect();
    HttpResponse::Ok()
        .content_type("application/octet-stream")
        .insert_header(("Content-Length", n.to_string()))
        .body(payload)
}

async fn httpbin_delay(path: web::Path<u64>) -> HttpResponse {
    let secs = path.into_inner();
    tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
    HttpResponse::Ok().json(json!({ "delayed_secs": secs }))
}

async fn httpbin_cookies_set(path: web::Path<(String, String)>) -> HttpResponse {
    let (name, value) = path.into_inner();
    HttpResponse::Found()
        .insert_header(("Location", "/cookies"))
        .insert_header(("Set-Cookie", format!("{name}={value}; Path=/")))
        .finish()
}

async fn httpbin_cookies(req: HttpRequest) -> HttpResponse {
    let mut cookies = Map::new();
    if let Some(raw_cookie) = req.headers().get("cookie").and_then(|v| v.to_str().ok()) {
        for part in raw_cookie.split(';') {
            let trimmed = part.trim();
            if let Some((k, v)) = trimmed.split_once('=') {
                cookies.insert(k.trim().to_string(), Value::String(v.trim().to_string()));
            }
        }
    }
    HttpResponse::Ok().json(json!({ "cookies": cookies }))
}

async fn httpbin_status(path: web::Path<u16>) -> HttpResponse {
    let code = path.into_inner();
    let status =
        actix_web::http::StatusCode::from_u16(code).unwrap_or(actix_web::http::StatusCode::OK);
    HttpResponse::build(status).finish()
}

fn spawn_httpbin_test_server() -> (String, actix_web::dev::ServerHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(|| {
        App::new()
            .route("/get", web::get().to(httpbin_get))
            .route("/post", web::post().to(httpbin_echo_with_body))
            .route("/put", web::put().to(httpbin_echo_with_body))
            .route("/patch", web::patch().to(httpbin_echo_with_body))
            .route("/delete", web::delete().to(httpbin_echo_with_body))
            .route("/response-headers", web::get().to(httpbin_response_headers))
            .route("/redirect/{hops}", web::get().to(httpbin_redirect))
            .route("/xml", web::get().to(httpbin_xml))
            .route("/html", web::get().to(httpbin_html))
            .route("/bytes/{n}", web::get().to(httpbin_bytes))
            .route("/delay/{secs}", web::get().to(httpbin_delay))
            .route(
                "/cookies/set/{name}/{value}",
                web::get().to(httpbin_cookies_set),
            )
            .route("/cookies", web::get().to(httpbin_cookies))
            .route("/status/{code}", web::get().to(httpbin_status))
    })
    .workers(2)
    .listen(listener)
    .expect("listen httpbin mock")
    .run();

    let handle = server.handle();
    tokio::spawn(server);
    (format!("http://127.0.0.1:{port}"), handle)
}

async fn run_recipe(
    relative_path: &str,
    httpbin_base: Option<&str>,
) -> (RunState, Vec<StepResult>, HashMap<String, String>) {
    let mut rewrites: Vec<(&str, &str)> = Vec::new();
    if let Some(base) = httpbin_base {
        rewrites.push(("http://localhost:8082", base));
    }
    run_recipe_with_rewrites(relative_path, &rewrites).await
}

async fn run_recipe_with_summary(
    relative_path: &str,
    httpbin_base: Option<&str>,
) -> (RunState, Vec<StepResult>, atlasuri::metrics::RunSummary) {
    let mut rewrites: Vec<(&str, &str)> = Vec::new();
    if let Some(base) = httpbin_base {
        rewrites.push(("http://localhost:8082", base));
    }
    let (state, results, summary, _) = run_recipe_inner(relative_path, &rewrites).await;
    (state, results, summary)
}

async fn run_recipe_with_rewrites(
    relative_path: &str,
    rewrites: &[(&str, &str)],
) -> (RunState, Vec<StepResult>, HashMap<String, String>) {
    let (state, results, _summary, task_names) = run_recipe_inner(relative_path, rewrites).await;
    (state, results, task_names)
}

async fn run_recipe_inner(
    relative_path: &str,
    rewrites: &[(&str, &str)],
) -> (
    RunState,
    Vec<StepResult>,
    atlasuri::metrics::RunSummary,
    HashMap<String, String>,
) {
    let path = repo_root().join(relative_path);
    let mut yaml = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("Failed to read recipe {}: {e}", path.display()));
    for (from, to) in rewrites {
        yaml = yaml.replace(from, to);
    }

    let plan = TestPlan::from_yaml_str(&yaml)
        .unwrap_or_else(|e| panic!("Recipe {relative_path} failed YAML validation: {e}"));
    let exec = Compiler::compile(&plan)
        .unwrap_or_else(|e| panic!("Recipe {relative_path} failed compilation: {e}"));
    let run_id = exec.run_id.clone();

    let (store, _temp) = make_temp_store();
    store
        .store_run(&run_id, &serde_json::to_string(&exec).unwrap())
        .unwrap();

    let manager = RunManager::new(exec, store.clone());
    manager
        .execute()
        .await
        .unwrap_or_else(|e| panic!("Recipe {relative_path} RunManager failed: {e}"));

    let raw_state = store.get_run_state(&run_id).unwrap().unwrap();
    let state: RunState = serde_json::from_str(&raw_state).unwrap();

    let mut results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    results.sort_by_key(|r| (r.executed_at, r.vu_id, r.iteration, r.retry_attempt));

    let summary: atlasuri::metrics::RunSummary = store
        .get_run_summary(&run_id)
        .unwrap()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_else(|| {
            let meta = store
                .get_run_meta(&run_id)
                .unwrap()
                .and_then(|m| serde_json::from_str(&m).ok());
            atlasuri::metrics::summarize_results_with_meta(&results, meta.as_ref())
        });

    let task_names: HashMap<String, String> = plan
        .scenario
        .iter()
        .enumerate()
        .map(|(i, s)| (format!("task_{i}"), s.name.clone()))
        .collect();

    (state, results, summary, task_names)
}

fn assert_all_steps_succeeded(recipe: &str, state: &RunState, results: &[StepResult]) {
    assert_eq!(
        *state,
        RunState::Completed,
        "{recipe}: expected RunState::Completed, got {state:?} (results: {results:#?})"
    );
    assert!(
        !results.is_empty(),
        "{recipe}: expected at least one step result"
    );
    for r in results {
        assert!(
            matches!(r.status, StepStatus::Success),
            "{recipe}: expected all step results to succeed, found {:?} on step '{}'",
            r.status,
            r.step_name
        );
    }
}

#[test]
fn cookbook_all_recipes_validate_strictly() {
    use atlasuri::dsl::globals::inspect_yaml_header;
    use atlasuri::engine::compiler::validate_profile_references_with_vars;
    use atlasuri::profiles::{CompositeSecretResolver, FileProfileLoader, ProfileRegistry};

    let recipes_dir = repo_root().join("cookbook/recipes");
    let yaml_files = collect_yaml_files(&recipes_dir);
    assert!(
        yaml_files.len() >= 80,
        "Expected at least 80 cookbook recipes in {}, found {}",
        recipes_dir.display(),
        yaml_files.len()
    );

    let ch11_overlay = std::sync::Arc::new(
        FileProfileLoader::load_file(
            &repo_root().join("cookbook/data/global_variables.profiles.yml"),
        )
        .expect("Failed to load global_variables.profiles.yml"),
    );
    let ch11_registry = ProfileRegistry::new(None, Some(ch11_overlay));
    let resolver = CompositeSecretResolver::with_defaults();

    for path in yaml_files {
        let raw = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("Failed reading {}: {e}", path.display()));
        if path.to_string_lossy().contains("11_global_variables") {
            let header = inspect_yaml_header(&raw)
                .unwrap_or_else(|e| panic!("Header check failed for {}: {e}", path.display()));
            let env = header.env.as_deref().unwrap_or("default");
            let vars = ch11_registry
                .resolve_variables_sync(env, header.test_namespace.as_deref(), &resolver)
                .unwrap_or_else(|e| {
                    panic!("Globals resolution failed for {}: {e}", path.display())
                });
            let plan = TestPlan::from_yaml_str_with_globals(&raw, &vars, header.strict_variables)
                .unwrap_or_else(|e| {
                    panic!("Schema/YAML validation failed for {}: {e}", path.display())
                });
            let exec = Compiler::compile(&plan)
                .unwrap_or_else(|e| panic!("Compiler failed for {}: {e}", path.display()));
            validate_profile_references_with_vars(&exec, &ch11_registry, Some(&vars))
                .unwrap_or_else(|e| panic!("Profile ref check failed for {}: {e}", path.display()));
        } else {
            let plan = TestPlan::from_yaml_str(&raw).unwrap_or_else(|e| {
                panic!("Schema/YAML validation failed for {}: {e}", path.display())
            });
            Compiler::compile(&plan)
                .unwrap_or_else(|e| panic!("Compiler failed for {}: {e}", path.display()));
        }
    }
}

#[tokio::test]
async fn cookbook_chapter_01_recipes_execute_and_assert() {
    let (httpbin_base, server_handle) = spawn_httpbin_test_server();

    // Recipe 01: Basic HTTP GET + params + extract + compound validate
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/01_basic_http_get.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("01_basic_http_get", &state, &results);
    assert_eq!(results.len(), 1);
    assert_eq!(
        results[0]
            .context_after
            .get("http_status")
            .map(String::as_str),
        Some("200")
    );
    assert_eq!(
        results[0].context_after.get("echo_env").map(String::as_str),
        Some("staging")
    );
    assert_eq!(
        results[0]
            .context_after
            .get("echo_page")
            .map(String::as_str),
        Some("1")
    );

    // Recipe 02: POST + cookies across steps + Authorization redaction + strict $${literal}
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/02_http_post_extract_strict_cookies.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("02_http_post_extract_strict_cookies", &state, &results);
    assert_eq!(results.len(), 4);
    assert_eq!(
        results[1]
            .context_after
            .get("session_cookie")
            .map(String::as_str),
        Some("[REDACTED]")
    );
    let post_step = &results[2];
    assert_eq!(
        post_step
            .context_after
            .get("echoed_session")
            .map(String::as_str),
        Some("tok-9876")
    );
    assert_eq!(
        post_step
            .context_after
            .get("echoed_template")
            .map(String::as_str),
        Some("${literal_placeholder}")
    );
    let auth_header = post_step.request.as_ref().and_then(|req| {
        req.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
            .map(|(_, v)| v.as_str())
    });
    assert_eq!(
        auth_header,
        Some("[REDACTED]"),
        "Authorization header should be redacted in StepRequestTrace"
    );

    // Recipe 03: Expected 4xx error validation (live 404 + mocked 422)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/03_http_expected_4xx_error.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("03_http_expected_4xx_error", &state, &results);
    assert_eq!(results.len(), 2);
    assert_eq!(
        results[0]
            .context_after
            .get("not_found_status")
            .map(String::as_str),
        Some("404")
    );
    assert_eq!(
        results[1]
            .context_after
            .get("error_code")
            .map(String::as_str),
        Some("INVALID_QUANTITY")
    );

    // Recipe 04: Single VU sequential CSV feed across 600ms duration
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/04_http_csv_single_vu_sequential.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("04_http_csv_single_vu_sequential", &state, &results);
    let http_steps: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "submit_csv_user")
        .collect();
    assert!(
        http_steps.len() >= 2,
        "Expected multiple sequential iterations in 600ms duration, got {}",
        http_steps.len()
    );
    assert_eq!(
        http_steps[0]
            .context_after
            .get("processed_user_id")
            .map(String::as_str),
        Some("u-101")
    );
    assert_eq!(
        http_steps[1]
            .context_after
            .get("processed_user_id")
            .map(String::as_str),
        Some("u-102")
    );

    // Recipe 05: 5-VU batch CSV with sampling: shuffle (every row processed once)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/05_http_csv_batch_shuffle.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("05_http_csv_batch_shuffle", &state, &results);
    assert_eq!(results.len(), 5);
    let shuffled_ids: HashSet<&str> = results
        .iter()
        .filter_map(|r| r.context_after.get("echo_user_id").map(String::as_str))
        .collect();
    assert_eq!(
        shuffled_ids,
        HashSet::from(["u-101", "u-102", "u-103", "u-104", "u-105"]),
        "sampling: shuffle across 5 VUs must visit all 5 distinct CSV rows"
    );

    // Recipe 05b: 5-VU batch CSV with sampling: random
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/05b_http_csv_batch_random.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("05b_http_csv_batch_random", &state, &results);
    assert_eq!(results.len(), 5);

    // Recipe 05c: 4-VU sequential JSON array feed with native typed numbers
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/05c_http_json_feed_sequential.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("05c_http_json_feed_sequential", &state, &results);
    assert_eq!(results.len(), 4);
    let order_ids: HashSet<&str> = results
        .iter()
        .filter_map(|r| r.context_after.get("echo_order_id").map(String::as_str))
        .collect();
    assert_eq!(
        order_ids,
        HashSet::from(["ord-501", "ord-502", "ord-503", "ord-504"])
    );

    // Recipe 06: Single VU deterministic CSV-seeded Rhai array + loop over/from
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/06_http_script_array_loop_single_vu.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("06_http_script_array_loop_single_vu", &state, &results);
    let call_http_steps: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "call_http")
        .collect();
    assert_eq!(
        call_http_steps.len(),
        5,
        "Expected 5 HTTP calls for 5 CSV rows"
    );
    let looped_ids: Vec<&str> = call_http_steps
        .iter()
        .filter_map(|r| r.context_after.get("echo_user_id").map(String::as_str))
        .collect();
    assert_eq!(
        looped_ids,
        vec!["u-101", "u-102", "u-103", "u-104", "u-105"]
    );
    let verify_step = results
        .iter()
        .find(|r| r.step_name == "verify_batch_total")
        .expect("verify_batch_total step result");
    assert_eq!(
        verify_step
            .context_after
            .get("processed_count")
            .map(String::as_str),
        Some("5")
    );
    assert_eq!(
        verify_step
            .context_after
            .get("expected_total")
            .map(String::as_str),
        Some("5")
    );
    assert_eq!(
        verify_step
            .context_after
            .get("batch_verified")
            .map(String::as_str),
        Some("true")
    );
    assert_eq!(
        verify_step
            .context_after
            .get("last_user_id")
            .map(String::as_str),
        Some("u-105")
    );
    assert_eq!(
        verify_step
            .context_after
            .get("last_label")
            .map(String::as_str),
        Some("erin (enterprise)")
    );

    // Recipe 07: Completely offline step-level mocking (no httpbin rewrite needed)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/07_http_offline_mocking.yaml",
        None,
    )
    .await;
    assert_all_steps_succeeded("07_http_offline_mocking", &state, &results);
    let summary_step = results
        .iter()
        .find(|r| r.step_name == "summarize_offline_run")
        .expect("summarize_offline_run step result");
    assert_eq!(
        summary_step
            .context_after
            .get("offline_summary")
            .map(String::as_str),
        Some("alice:job-ok-42")
    );
    let poll_step = results
        .iter()
        .find(|r| r.step_name == "poll_job_mock")
        .expect("poll_job_mock step result");
    assert_eq!(
        poll_step.retry_attempt, 2,
        "Stateful mock 202->200 should resolve on attempt 2"
    );

    server_handle.stop(true).await;
}

#[tokio::test]
async fn cookbook_chapter_02_recipes_execute_and_assert() {
    let (httpbin_base, server_handle) = spawn_httpbin_test_server();

    // Recipe 01: typed vs context & all built-in type helpers + leading-zero preservation
    let (state, results, _) = run_recipe(
        "cookbook/recipes/02_rhai/01_typed_vs_context_and_helpers.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("02_rhai/01_typed_vs_context_and_helpers", &state, &results);
    let r01 = &results[1];
    assert_eq!(
        r01.context_after.get("echo_zip").map(String::as_str),
        Some("00123")
    );
    assert_eq!(
        r01.context_after.get("echo_qty").map(String::as_str),
        Some("3")
    );
    assert_eq!(
        r01.context_after.get("echo_active").map(String::as_str),
        Some("true")
    );
    assert_eq!(
        r01.context_after.get("echo_tag0").map(String::as_str),
        Some("vip")
    );

    // Recipe 02: Business pricing & tax engine + track_metric + business_rules
    let (state, results, _) = run_recipe(
        "cookbook/recipes/02_rhai/02_business_pricing_and_tax_engine.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "02_rhai/02_business_pricing_and_tax_engine",
        &state,
        &results,
    );
    let submit_invoice = results
        .iter()
        .find(|r| r.step_name == "submit_invoice")
        .unwrap();
    let tm = submit_invoice
        .tracked_metric
        .as_ref()
        .expect("invoice_total tracked_metric");
    assert_eq!(tm.name, "invoice_total");
    assert!(tm.value > 1180.0 && tm.value < 1200.0, "got {}", tm.value);

    // Recipe 03: Multi-source CSV + JSON join & aggregate in Rhai
    let (state, results, _) = run_recipe(
        "cookbook/recipes/02_rhai/03_csv_filter_join_aggregate.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("02_rhai/03_csv_filter_join_aggregate", &state, &results);
    let pub_rep = results
        .iter()
        .find(|r| r.step_name == "publish_analytics_report")
        .unwrap();
    assert_eq!(
        pub_rep
            .context_after
            .get("reported_paid_users")
            .map(String::as_str),
        Some("4")
    );
    assert_eq!(
        pub_rep
            .context_after
            .get("reported_orders")
            .map(String::as_str),
        Some("4")
    );
    assert_eq!(
        pub_rep
            .context_after
            .get("reported_high_value")
            .map(String::as_str),
        Some("3")
    );

    // Recipe 04: Canonical FNV-1a request signing & independent verification
    let (state, results, _) = run_recipe(
        "cookbook/recipes/02_rhai/04_dynamic_payload_and_checksum.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("02_rhai/04_dynamic_payload_and_checksum", &state, &results);
    let sig_step = results
        .iter()
        .find(|r| r.step_name == "verify_echoed_signature")
        .unwrap();
    assert_eq!(
        sig_step
            .context_after
            .get("signature_verified")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 05: Nested JSON response transform pipeline
    let (state, results, _) = run_recipe(
        "cookbook/recipes/02_rhai/05_json_response_transform_pipeline.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "02_rhai/05_json_response_transform_pipeline",
        &state,
        &results,
    );
    let manifest_step = results
        .iter()
        .find(|r| r.step_name == "publish_reshaped_manifest")
        .unwrap();
    assert_eq!(
        manifest_step
            .context_after
            .get("posted_count")
            .map(String::as_str),
        Some("3")
    );

    // Recipe 06: State machine underwriting rules routing to rejection branch
    let (state, results, _) = run_recipe(
        "cookbook/recipes/02_rhai/06_state_machine_dynamic_routing.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_eq!(state, RunState::Completed);
    assert!(results.iter().all(|r| r.step_name != "fast_track_approve"));
    let eval_step = results
        .iter()
        .find(|r| r.step_name == "evaluate_underwriting_rules")
        .unwrap();
    assert!(
        matches!(&eval_step.status, StepStatus::Failed(msg) if msg.contains("UNDERWRITING_REJECTED"))
    );
    let done_step = results
        .iter()
        .find(|r| r.step_name == "underwriting_audit_done")
        .unwrap();
    assert_eq!(done_step.status, StepStatus::Success);
    assert_eq!(
        done_step
            .context_after
            .get("state_machine_complete")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 07: Paginated ledger invariant auditor (offline mock_strategy: required)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/02_rhai/07_ledger_invariant_auditor.yaml",
        None,
    )
    .await;
    assert_all_steps_succeeded("02_rhai/07_ledger_invariant_auditor", &state, &results);
    let audit_step = results
        .iter()
        .find(|r| r.step_name == "audit_ledger_invariants")
        .unwrap();
    assert_eq!(
        audit_step.context_after.get("tx_count").map(String::as_str),
        Some("4")
    );
    assert_eq!(
        audit_step
            .context_after
            .get("reconciled_balance")
            .map(String::as_str),
        Some("1125.5")
    );
    assert_eq!(
        audit_step
            .context_after
            .get("audit_passed")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 08: Runtime script parse error recovery & atomic rollback verification
    let (state, results, _) = run_recipe(
        "cookbook/recipes/02_rhai/08_script_error_recovery_and_fallback.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_eq!(state, RunState::Completed);
    let parse_step = results
        .iter()
        .find(|r| r.step_name == "parse_strict_limit")
        .unwrap();
    assert!(matches!(parse_step.status, StepStatus::Failed(_)));
    let fallback_step = results
        .iter()
        .find(|r| r.step_name == "apply_fallback_limit")
        .unwrap();
    assert_eq!(fallback_step.status, StepStatus::Success);
    assert!(!fallback_step.context_after.contains_key("dirty_marker"));
    let send_step = results
        .iter()
        .find(|r| r.step_name == "send_with_limit")
        .unwrap();
    assert_eq!(send_step.status, StepStatus::Success);
    assert_eq!(
        send_step
            .context_after
            .get("posted_limit")
            .map(String::as_str),
        Some("50")
    );

    // Recipe 09: Multi-region aggregator + dimensional track_metric + business_rules SLA
    let (state, results, _) = run_recipe(
        "cookbook/recipes/02_rhai/09_multi_region_aggregator_and_sla.yaml",
        None,
    )
    .await;
    assert_all_steps_succeeded(
        "02_rhai/09_multi_region_aggregator_and_sla",
        &state,
        &results,
    );
    let sla_step = results
        .iter()
        .find(|r| r.step_name == "finalize_sla_report")
        .unwrap();
    assert_eq!(
        sla_step.context_after.get("avg_score").map(String::as_str),
        Some("93.5")
    );
    assert_eq!(
        sla_step
            .context_after
            .get("sla_report_ready")
            .map(String::as_str),
        Some("true")
    );
    let tracked_scores: Vec<f64> = results
        .iter()
        .filter_map(|r| r.tracked_metric.as_ref().map(|m| m.value))
        .collect();
    assert_eq!(tracked_scores, vec![98.0, 95.0, 82.0, 99.0]);

    // Recipe 10: Sandbox-bounded algorithms (chunking + backoff schedule)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/02_rhai/10_sandbox_bounded_algorithms.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("02_rhai/10_sandbox_bounded_algorithms", &state, &results);
    let batch_step = results
        .iter()
        .find(|r| r.step_name == "publish_batch_plan")
        .unwrap();
    assert_eq!(
        batch_step
            .context_after
            .get("echo_chunk_count")
            .map(String::as_str),
        Some("4")
    );

    server_handle.stop(true).await;
}

#[tokio::test]
async fn cookbook_chapter_02_sandbox_infinite_loop_guardrail() {
    let yaml = r#"
test: cookbook.rhai.sandbox_infinite_loop_guardrail
config:
  mode: realtime
  virtual_users: 1
  timeout: 10s
scenario:
  - name: runaway_loop
    protocol: script
    script: |
      let x = 0;
      loop {
        x += 1;
      }
    on_failure: sandbox_recovered

  - name: sandbox_recovered
    protocol: script
    script: |
      typed.guardrail_triggered = true;
"#;
    let plan = TestPlan::from_yaml_str(yaml).unwrap();
    let exec = Compiler::compile(&plan).unwrap();
    let run_id = exec.run_id.clone();
    let (store, _temp) = make_temp_store();
    store
        .store_run(&run_id, &serde_json::to_string(&exec).unwrap())
        .unwrap();
    RunManager::new(exec, store.clone())
        .execute()
        .await
        .unwrap();
    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    assert_eq!(state, RunState::Completed);

    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    let runaway = results
        .iter()
        .find(|r| r.step_name == "runaway_loop")
        .unwrap();
    assert!(matches!(runaway.status, StepStatus::Failed(_)));
    let recovered = results
        .iter()
        .find(|r| r.step_name == "sandbox_recovered")
        .unwrap();
    assert_eq!(recovered.status, StepStatus::Success);
    assert_eq!(
        recovered
            .context_after
            .get("guardrail_triggered")
            .map(String::as_str),
        Some("true")
    );
}

#[test]
fn cookbook_doc_index_consistency() {
    let root = repo_root();
    let cookbook_md = std::fs::read_to_string(root.join("COOKBOOK.md")).unwrap();
    let ch1_md =
        std::fs::read_to_string(root.join("docs/cookbook/01_http_fundamentals.md")).unwrap();
    let ch2_md = std::fs::read_to_string(root.join("docs/cookbook/02_rhai_scripting.md")).unwrap();
    let ch3_md =
        std::fs::read_to_string(root.join("docs/cookbook/03_control_flow_graph.md")).unwrap();
    let ch4_md =
        std::fs::read_to_string(root.join("docs/cookbook/04_mocking_and_chaos.md")).unwrap();
    let ch5_md = std::fs::read_to_string(root.join("docs/cookbook/05_data_sources.md")).unwrap();
    let ch6_md =
        std::fs::read_to_string(root.join("docs/cookbook/06_multi_protocol_orchestration.md"))
            .unwrap();
    let ch7_md =
        std::fs::read_to_string(root.join("docs/cookbook/07_load_metrics_and_sla.md")).unwrap();
    let ch8_md =
        std::fs::read_to_string(root.join("docs/cookbook/08_modularity_and_composition.md"))
            .unwrap();
    let ch9_md =
        std::fs::read_to_string(root.join("docs/cookbook/09_negative_and_guardrails.md")).unwrap();
    let ch10_md =
        std::fs::read_to_string(root.join("docs/cookbook/10_profiles_auth_and_tls.md")).unwrap();
    let ch11_md =
        std::fs::read_to_string(root.join("docs/cookbook/11_global_variables.md")).unwrap();

    // Every recipe YAML under cookbook/recipes/01_http must be linked in both COOKBOOK.md and ch1_md
    let ch1_recipes = collect_yaml_files(&root.join("cookbook/recipes/01_http"));
    assert_eq!(ch1_recipes.len(), 16, "Expected 16 Chapter 1 recipe files");

    for recipe_path in &ch1_recipes {
        let fname = recipe_path.file_name().unwrap().to_str().unwrap();
        assert!(
            ch1_md.contains(fname),
            "Chapter 1 doc is missing reference to recipe file '{fname}'"
        );
        assert!(
            cookbook_md.contains(fname),
            "COOKBOOK.md index is missing reference to recipe file '{fname}'"
        );
    }

    // Every recipe YAML under cookbook/recipes/02_rhai must be linked in both COOKBOOK.md and ch2_md
    let ch2_recipes = collect_yaml_files(&root.join("cookbook/recipes/02_rhai"));
    assert_eq!(ch2_recipes.len(), 10, "Expected 10 Chapter 2 recipe files");

    for recipe_path in &ch2_recipes {
        let fname = recipe_path.file_name().unwrap().to_str().unwrap();
        assert!(
            ch2_md.contains(fname),
            "Chapter 2 doc is missing reference to recipe file '{fname}'"
        );
        assert!(
            cookbook_md.contains(fname),
            "COOKBOOK.md index is missing reference to recipe file '{fname}'"
        );
    }

    // Every recipe YAML under cookbook/recipes/03_control_flow must be linked in both COOKBOOK.md and ch3_md
    let ch3_recipes = collect_yaml_files(&root.join("cookbook/recipes/03_control_flow"));
    assert_eq!(ch3_recipes.len(), 11, "Expected 11 Chapter 3 recipe files");

    for recipe_path in &ch3_recipes {
        let fname = recipe_path.file_name().unwrap().to_str().unwrap();
        assert!(
            ch3_md.contains(fname),
            "Chapter 3 doc is missing reference to recipe file '{fname}'"
        );
        assert!(
            cookbook_md.contains(fname),
            "COOKBOOK.md index is missing reference to recipe file '{fname}'"
        );
    }

    // Every recipe YAML under cookbook/recipes/04_mocking_chaos must be linked in both COOKBOOK.md and ch4_md
    let ch4_recipes = collect_yaml_files(&root.join("cookbook/recipes/04_mocking_chaos"));
    assert_eq!(ch4_recipes.len(), 10, "Expected 10 Chapter 4 recipe files");

    for recipe_path in &ch4_recipes {
        let fname = recipe_path.file_name().unwrap().to_str().unwrap();
        assert!(
            ch4_md.contains(fname),
            "Chapter 4 doc is missing reference to recipe file '{fname}'"
        );
        assert!(
            cookbook_md.contains(fname),
            "COOKBOOK.md index is missing reference to recipe file '{fname}'"
        );
    }

    // Every recipe YAML under cookbook/recipes/05_data_sources must be linked in both COOKBOOK.md and ch5_md
    let ch5_recipes = collect_yaml_files(&root.join("cookbook/recipes/05_data_sources"));
    assert_eq!(ch5_recipes.len(), 11, "Expected 11 Chapter 5 recipe files");

    for recipe_path in &ch5_recipes {
        let fname = recipe_path.file_name().unwrap().to_str().unwrap();
        assert!(
            ch5_md.contains(fname),
            "Chapter 5 doc is missing reference to recipe file '{fname}'"
        );
        assert!(
            cookbook_md.contains(fname),
            "COOKBOOK.md index is missing reference to recipe file '{fname}'"
        );
    }

    // Every recipe YAML under cookbook/recipes/06_multi_protocol must be linked in both COOKBOOK.md and ch6_md
    let ch6_recipes = collect_yaml_files(&root.join("cookbook/recipes/06_multi_protocol"));
    assert_eq!(ch6_recipes.len(), 16, "Expected 16 Chapter 6 recipe files");

    for recipe_path in &ch6_recipes {
        let fname = recipe_path.file_name().unwrap().to_str().unwrap();
        assert!(
            ch6_md.contains(fname),
            "Chapter 6 doc is missing reference to recipe file '{fname}'"
        );
        assert!(
            cookbook_md.contains(fname),
            "COOKBOOK.md index is missing reference to recipe file '{fname}'"
        );
    }

    // Every recipe YAML under cookbook/recipes/07_load_metrics_sla must be linked in both COOKBOOK.md and ch7_md
    let ch7_recipes = collect_yaml_files(&root.join("cookbook/recipes/07_load_metrics_sla"));
    assert_eq!(ch7_recipes.len(), 11, "Expected 11 Chapter 7 recipe files");

    for recipe_path in &ch7_recipes {
        let fname = recipe_path.file_name().unwrap().to_str().unwrap();
        assert!(
            ch7_md.contains(fname),
            "Chapter 7 doc is missing reference to recipe file '{fname}'"
        );
        assert!(
            cookbook_md.contains(fname),
            "COOKBOOK.md index is missing reference to recipe file '{fname}'"
        );
    }

    // Every recipe YAML under cookbook/recipes/08_modularity_composition must be linked in both COOKBOOK.md and ch8_md
    let ch8_recipes = collect_yaml_files(&root.join("cookbook/recipes/08_modularity_composition"));
    assert_eq!(ch8_recipes.len(), 5, "Expected 5 Chapter 8 recipe files");

    for recipe_path in &ch8_recipes {
        let fname = recipe_path.file_name().unwrap().to_str().unwrap();
        assert!(
            ch8_md.contains(fname),
            "Chapter 8 doc is missing reference to recipe file '{fname}'"
        );
        assert!(
            cookbook_md.contains(fname),
            "COOKBOOK.md index is missing reference to recipe file '{fname}'"
        );
    }

    // Every recipe YAML under cookbook/recipes/09_negative_guardrails must be linked in both COOKBOOK.md and ch9_md
    let ch9_recipes = collect_yaml_files(&root.join("cookbook/recipes/09_negative_guardrails"));
    assert_eq!(
        ch9_recipes.len(),
        6,
        "Expected 6 Chapter 9 runnable guardrail recipes"
    );

    for recipe_path in &ch9_recipes {
        let fname = recipe_path.file_name().unwrap().to_str().unwrap();
        assert!(
            ch9_md.contains(fname),
            "Chapter 9 doc is missing reference to recipe file '{fname}'"
        );
        assert!(
            cookbook_md.contains(fname),
            "COOKBOOK.md index is missing reference to recipe file '{fname}'"
        );
    }

    // Every negative compile/schema fixture under cookbook/negative_fixtures must be linked in COOKBOOK.md and its chapter doc
    let neg_fixtures = collect_yaml_files(&root.join("cookbook/negative_fixtures"));
    assert_eq!(
        neg_fixtures.len(),
        9,
        "Expected 9 negative fixtures (5 Chapter 9 + 4 Chapter 11)"
    );
    for neg_path in &neg_fixtures {
        let fname = neg_path.file_name().unwrap().to_str().unwrap();
        let in_ch9 = fname.starts_with("01_")
            || fname.starts_with("02_")
            || fname.starts_with("03_")
            || fname.starts_with("04_")
            || fname.starts_with("05_");
        if in_ch9 {
            assert!(
                ch9_md.contains(fname),
                "Chapter 9 doc is missing reference to negative fixture '{fname}'"
            );
        } else {
            assert!(
                ch11_md.contains(fname),
                "Chapter 11 doc is missing reference to negative fixture '{fname}'"
            );
        }
        assert!(
            cookbook_md.contains(fname),
            "COOKBOOK.md index is missing reference to negative fixture '{fname}'"
        );
    }

    // Every recipe YAML under cookbook/recipes/10_profiles must be linked in both COOKBOOK.md and ch10_md
    let ch10_recipes = collect_yaml_files(&root.join("cookbook/recipes/10_profiles"));
    assert_eq!(ch10_recipes.len(), 8, "Expected 8 Chapter 10 recipe files");
    for recipe_path in &ch10_recipes {
        let fname = recipe_path.file_name().unwrap().to_str().unwrap();
        assert!(
            ch10_md.contains(fname),
            "Chapter 10 doc is missing reference to recipe file '{fname}'"
        );
        assert!(
            cookbook_md.contains(fname),
            "COOKBOOK.md index is missing reference to recipe file '{fname}'"
        );
    }

    // Every recipe YAML under cookbook/recipes/11_global_variables + sample profiles must be linked in COOKBOOK.md and ch11_md
    let ch11_recipes = collect_yaml_files(&root.join("cookbook/recipes/11_global_variables"));
    assert_eq!(ch11_recipes.len(), 5, "Expected 5 Chapter 11 recipe files");
    for recipe_path in &ch11_recipes {
        let fname = recipe_path.file_name().unwrap().to_str().unwrap();
        assert!(
            ch11_md.contains(fname),
            "Chapter 11 doc is missing reference to recipe file '{fname}'"
        );
        assert!(
            cookbook_md.contains(fname),
            "COOKBOOK.md index is missing reference to recipe file '{fname}'"
        );
    }
    assert!(
        ch11_md.contains("global_variables.profiles.yml"),
        "Chapter 11 doc is missing reference to global_variables.profiles.yml"
    );
    assert!(
        cookbook_md.contains("global_variables.profiles.yml"),
        "COOKBOOK.md index is missing reference to global_variables.profiles.yml"
    );

    // Verify all local cookbook/ and docs/cookbook/ markdown links exist on disk
    for doc in [
        &cookbook_md,
        &ch1_md,
        &ch2_md,
        &ch3_md,
        &ch4_md,
        &ch5_md,
        &ch6_md,
        &ch7_md,
        &ch8_md,
        &ch9_md,
        &ch10_md,
        &ch11_md,
    ] {
        let mut rest = doc.as_str();
        while let Some(idx) = rest.find("](") {
            let after = &rest[idx + 2..];
            if let Some(end) = after.find(')') {
                let target = after[..end].split('#').next().unwrap_or("").trim();
                if target.contains("docs/cookbook/")
                    || target.contains("cookbook/recipes/")
                    || target.contains("cookbook/data/")
                    || target.contains("cookbook/proto/")
                    || target.contains("cookbook/modules/")
                    || target.contains("cookbook/negative_fixtures/")
                {
                    let clean = target
                        .trim_start_matches("./")
                        .trim_start_matches("../")
                        .trim_start_matches("../");
                    let candidate = root.join(clean);
                    assert!(
                        candidate.exists(),
                        "Broken cookbook link target '{target}' (resolved: {})",
                        candidate.display()
                    );
                }
                rest = &after[end + 1..];
            } else {
                break;
            }
        }
    }
}

#[tokio::test]
async fn cookbook_data_source_rhai_and_direct_loop_helpers() {
    let (httpbin_base, server_handle) = spawn_httpbin_test_server();

    // 1. Direct loop without Rhai script: loop.from: "${$data_sources.users}" under strict_variables: true
    let direct_yaml = format!(
        r#"
test: cookbook.http.direct_data_source_loop
config:
  mode: realtime
  virtual_users: 1
  timeout: 15s
  strict_variables: true
data_sources:
  - name: users
    source: csv
    path: cookbook/data/users.csv
    sampling: sequential
scenario:
  - name: loop_all_csv_rows
    loop:
      over: row
      from: "${{$data_sources.users}}"
    do:
      - name: post_row
        protocol: http
        endpoint: {httpbin_base}/post
        method: POST
        body:
          user_id: "${{row.user_id}}"
          username: "${{row.username}}"
        extract:
          echo_id: json.json.user_id
        validate:
          - response.status == 200
          - json.json.user_id == "${{row.user_id}}"
"#
    );
    let plan = TestPlan::from_yaml_str(&direct_yaml).unwrap();
    let exec = Compiler::compile(&plan).unwrap();
    let run_id = exec.run_id.clone();
    let (store, _temp) = make_temp_store();
    store
        .store_run(&run_id, &serde_json::to_string(&exec).unwrap())
        .unwrap();
    RunManager::new(exec, store.clone())
        .execute()
        .await
        .unwrap();
    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    let mut results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    results.sort_by_key(|r| (r.executed_at, r.iteration));
    assert_all_steps_succeeded("direct_data_source_loop", &state, &results);
    let direct_ids: Vec<&str> = results
        .iter()
        .filter_map(|r| r.context_after.get("echo_id").map(String::as_str))
        .collect();
    assert_eq!(
        direct_ids,
        vec!["u-101", "u-102", "u-103", "u-104", "u-105"]
    );

    // 2. Unknown data source in Rhai data_source_rows("nonexistent") fails cleanly and triggers on_failure
    let err_yaml = r#"
test: cookbook.http.unknown_data_source_recovery
config:
  mode: realtime
  virtual_users: 1
  timeout: 15s
data_sources:
  - name: users
    source: csv
    path: cookbook/data/users.csv
    sampling: sequential
scenario:
  - name: bad_lookup
    protocol: script
    script: |
      let rows = data_source_rows("nonexistent");
      typed.count = rows.len();
    on_failure: recover_step

  - name: should_not_run
    protocol: script
    script: |
      context.skipped = "false";

  - name: recover_step
    protocol: script
    script: |
      context.recovered = "true";
"#;
    let plan_err = TestPlan::from_yaml_str(err_yaml).unwrap();
    let exec_err = Compiler::compile(&plan_err).unwrap();
    let run_id_err = exec_err.run_id.clone();
    let (store_err, _temp_err) = make_temp_store();
    store_err
        .store_run(&run_id_err, &serde_json::to_string(&exec_err).unwrap())
        .unwrap();
    RunManager::new(exec_err, store_err.clone())
        .execute()
        .await
        .unwrap();
    let state_err: RunState =
        serde_json::from_str(&store_err.get_run_state(&run_id_err).unwrap().unwrap()).unwrap();
    assert_eq!(state_err, RunState::Completed);
    let err_results: Vec<StepResult> = store_err
        .get_run_results(&run_id_err)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    let bad = err_results
        .iter()
        .find(|r| r.step_name == "bad_lookup")
        .unwrap();
    assert!(
        matches!(&bad.status, StepStatus::Failed(msg) if msg.contains("Unknown data_source 'nonexistent'")),
        "Expected unknown data_source error, got {:?}",
        bad.status
    );
    let rec = err_results
        .iter()
        .find(|r| r.step_name == "recover_step")
        .unwrap();
    assert_eq!(
        rec.context_after.get("recovered").map(String::as_str),
        Some("true")
    );
    assert!(
        err_results.iter().all(|r| r.step_name != "should_not_run"),
        "on_failure should skip should_not_run"
    );

    server_handle.stop(true).await;
}

#[tokio::test]
async fn cookbook_chapter_01_enriched_recipes_execute_and_assert() {
    let (httpbin_base, server_handle) = spawn_httpbin_test_server();

    // Recipe 08: Full CRUD (GET, POST, PUT, PATCH, DELETE) + response header extraction
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/08_http_full_crud_and_response_headers.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("08_http_full_crud_and_response_headers", &state, &results);
    assert_eq!(results.len(), 5);
    assert_eq!(
        results[0].context_after.get("req_id").map(String::as_str),
        Some("req-42")
    );
    assert_eq!(
        results[0]
            .context_after
            .get("rate_remaining")
            .map(String::as_str),
        Some("99")
    );

    // Recipe 09: Multi-hop redirects + retry_on [502,503,504] vs non-retryable 400 fast-fail
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/09_http_redirects_and_retry_on_503.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_eq!(state, RunState::Completed);
    let retry_ok = results
        .iter()
        .rfind(|r| r.step_name == "retry_transient_503")
        .expect("retry_transient_503");
    assert_eq!(retry_ok.status, StepStatus::Success);
    assert_eq!(retry_ok.retry_attempt, 3);
    assert_eq!(
        retry_ok.context_after.get("settled").map(String::as_str),
        Some("true")
    );
    let fast_fail_attempts: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "non_retryable_400_fast_fail")
        .collect();
    assert_eq!(
        fast_fail_attempts.len(),
        1,
        "HTTP 400 must fail fast on attempt 1 without retrying when retry_on=[503]"
    );
    assert!(matches!(
        fast_fail_attempts[0].status,
        StepStatus::Failed(_)
    ));
    let handled = results
        .iter()
        .find(|r| r.step_name == "handle_bad_request")
        .unwrap();
    assert_eq!(handled.status, StepStatus::Success);
    assert_eq!(
        handled
            .context_after
            .get("bad_request_handled")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 10: XML, HTML, 204 No Content, and binary octet-stream
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/10_http_xml_html_204_binary.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("10_http_xml_html_204_binary", &state, &results);
    assert_eq!(
        results
            .last()
            .unwrap()
            .context_after
            .get("non_json_verified")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 11: Custom Content-Types (form-urlencoded, XML, plain text)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/11_http_custom_content_types_forms_xml.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded("11_http_custom_content_types_forms_xml", &state, &results);
    let form_step = results
        .iter()
        .find(|r| r.step_name == "post_form_urlencoded")
        .unwrap();
    assert_eq!(
        form_step
            .context_after
            .get("echo_grant")
            .map(String::as_str),
        Some("client_credentials")
    );
    assert_eq!(
        form_step
            .context_after
            .get("echo_client")
            .map(String::as_str),
        Some("svc-checkout")
    );

    // Recipe 12: strict_variables empty-string resolution + fail-fast unresolved guard
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/12_http_strict_mode_diagnostics_and_recovery.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_eq!(state, RunState::Completed);
    let empty_step = results
        .iter()
        .find(|r| r.step_name == "empty_var_is_resolved")
        .unwrap();
    assert_eq!(empty_step.status, StepStatus::Success);
    let guard_attempts: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "strict_unresolved_guard")
        .collect();
    assert_eq!(
        guard_attempts.len(),
        1,
        "Strict unresolved failure must fail fast without consuming retries"
    );
    assert!(
        guard_attempts[0].response.is_none(),
        "Strict unresolved failure must block wire HTTP request"
    );
    assert!(matches!(
        &guard_attempts[0].status,
        StepStatus::Failed(msg) if msg.contains("never_defined_token")
    ));
    let post_rec = results
        .iter()
        .find(|r| r.step_name == "post_recovery_call")
        .unwrap();
    assert_eq!(post_rec.status, StepStatus::Success);

    // Recipe 13: Multi-VU step ramp_up + duration load + per-VU cookie isolation + SLA
    let (state, results, summary) = run_recipe_with_summary(
        "cookbook/recipes/01_http/13_http_multi_vu_load_ramp_up_and_isolation.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_eq!(state, RunState::Completed);
    assert!(
        results.is_empty(),
        "failures_only should persist zero passing rows"
    );
    assert_eq!(summary.vu_stats.len(), 6, "Expected all 6 VUs to execute");
    let cookie_metric = summary
        .custom_metrics
        .iter()
        .find(|m| m.name == "cookie_isolation_ok")
        .expect("Expected cookie_isolation_ok metric in RunSummary");
    assert!(
        cookie_metric.count >= 6 && cookie_metric.rate == Some(1.0),
        "Expected >= 6 passing cookie_isolation_ok samples with rate 1.0, got {cookie_metric:?}"
    );

    // Recipe 14: Step-level timeout cancellation + fallback endpoint
    let (state, results, _) = run_recipe(
        "cookbook/recipes/01_http/14_http_step_timeout_and_recovery.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_eq!(state, RunState::Completed);
    let slow = results
        .iter()
        .find(|r| r.step_name == "slow_endpoint_times_out")
        .unwrap();
    assert!(
        matches!(&slow.status, StepStatus::Failed(msg) if msg.to_lowercase().contains("timeout")),
        "Expected timeout failure, got {:?}",
        slow.status
    );
    assert!(slow.latency_ms < 1000, "Timeout should abort fast (<1s)");
    let fb = results
        .iter()
        .find(|r| r.step_name == "fallback_fast_endpoint")
        .unwrap();
    assert_eq!(fb.status, StepStatus::Success);
    assert_eq!(
        fb.context_after.get("fallback_source").map(String::as_str),
        Some("timeout_fallback")
    );

    server_handle.stop(true).await;
}

#[tokio::test]
async fn cookbook_chapter_03_recipes_execute_and_assert() {
    let (httpbin_base, server_handle) = spawn_httpbin_test_server();

    // Recipe 01: Diamond failover decision tree (on_failure -> secondary -> on_success)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/03_control_flow/01_branching_decision_tree.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_eq!(state, RunState::Completed);
    assert!(results.iter().all(|r| r.step_name != "tertiary_fallback"));
    let rec = results
        .iter()
        .find(|r| r.step_name == "record_outcome")
        .unwrap();
    assert_eq!(rec.status, StepStatus::Success);
    assert_eq!(
        rec.context_after
            .get("decision_tree_ok")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 02: Fixed count, dynamic count, and bounded CSV slice (over/from + count)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/03_control_flow/02_loops_count_dynamic_and_bounded_slice.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "03_control_flow/02_loops_count_dynamic_and_bounded_slice",
        &state,
        &results,
    );
    let ver = results
        .iter()
        .find(|r| r.step_name == "verify_loop_modes")
        .unwrap();
    assert_eq!(
        ver.context_after.get("count_hits").map(String::as_str),
        Some("3")
    );
    assert_eq!(
        ver.context_after.get("dyn_hits").map(String::as_str),
        Some("2")
    );
    assert_eq!(
        ver.context_after.get("loop_modes_ok").map(String::as_str),
        Some("true")
    );

    // Recipe 03: Nested loops Cartesian product
    let (state, results, _) = run_recipe(
        "cookbook/recipes/03_control_flow/03_nested_loops_matrix_cartesian.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "03_control_flow/03_nested_loops_matrix_cartesian",
        &state,
        &results,
    );
    let pairs: Vec<&str> = results
        .iter()
        .filter(|r| r.step_name == "probe_pair")
        .filter_map(|r| r.context_after.get("echo_pair").map(String::as_str))
        .collect();
    assert_eq!(
        pairs,
        vec![
            "us-east:auth",
            "us-east:billing",
            "eu-central:auth",
            "eu-central:billing"
        ]
    );
    assert_eq!(
        results
            .last()
            .unwrap()
            .context_after
            .get("matrix_verified")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 04: 3-branch parallel fan-out & disjoint context merge
    let (state, results, _) = run_recipe(
        "cookbook/recipes/03_control_flow/04_parallel_fanout_and_context_merge.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "03_control_flow/04_parallel_fanout_and_context_merge",
        &state,
        &results,
    );
    let confirm = results
        .iter()
        .find(|r| r.step_name == "checkout_confirm")
        .unwrap();
    assert_eq!(
        confirm
            .context_after
            .get("confirmed_inv")
            .map(String::as_str),
        Some("ready")
    );
    assert_eq!(
        confirm
            .context_after
            .get("confirmed_fraud")
            .map(String::as_str),
        Some("clear")
    );

    // Recipe 05: Nested parallel inside loop & loop inside parallel (offline)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/03_control_flow/05_nested_parallel_and_loop_permutations.yaml",
        None,
    )
    .await;
    assert_all_steps_succeeded(
        "03_control_flow/05_nested_parallel_and_loop_permutations",
        &state,
        &results,
    );
    let nested_ver = results
        .iter()
        .find(|r| r.step_name == "verify_nested_cfg")
        .unwrap();
    assert_eq!(
        nested_ver
            .context_after
            .get("nested_cfg_ok")
            .map(String::as_str),
        Some("true")
    );
    assert_eq!(
        nested_ver
            .context_after
            .get("branch_a_last")
            .map(String::as_str),
        Some("a2")
    );
    assert_eq!(
        nested_ver
            .context_after
            .get("branch_b_last")
            .map(String::as_str),
        Some("b2")
    );

    // Recipe 06: Delay variants (fixed, interpolated, fixed+jitter, range+jitter)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/03_control_flow/06_delay_fixed_interpolated_and_jittered.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "03_control_flow/06_delay_fixed_interpolated_and_jittered",
        &state,
        &results,
    );
    let fixed_delay = results
        .iter()
        .find(|r| r.step_name == "delay_fixed")
        .unwrap();
    assert!(
        fixed_delay.latency_ms >= 25,
        "Expected >=25ms fixed delay, got {}",
        fixed_delay.latency_ms
    );

    for name in [
        "delay_zero_ms",
        "delay_zero_seconds",
        "delay_zero_interpolated",
        "delay_zero_with_jitter",
    ] {
        let result = results.iter().find(|r| r.step_name == name).unwrap();
        assert_eq!(result.latency_ms, 0, "{name}");
        let request = result.request.as_ref().unwrap();
        assert_eq!(request.protocol, "delay", "{name}");
        assert_eq!(request.target.as_deref(), Some("0ms"), "{name}");
        assert!(result.response.is_none(), "{name}");
    }

    // Recipe 07: Bounded poll/until with exponential backoff + transient 503 tolerance
    let (state, results, _) = run_recipe(
        "cookbook/recipes/03_control_flow/07_poll_until_exponential_backoff_and_jitter.yaml",
        None,
    )
    .await;
    assert_all_steps_succeeded(
        "03_control_flow/07_poll_until_exponential_backoff_and_jitter",
        &state,
        &results,
    );
    let poll_step = results
        .iter()
        .find(|r| r.step_name == "poll_build_artifact")
        .unwrap();
    assert_eq!(poll_step.retry_attempt, 3);
    assert_eq!(
        poll_step
            .context_after
            .get("artifact_url")
            .map(String::as_str),
        Some("https://cdn.example/build-99.tgz")
    );

    // Recipe 08: Poll exhaustion -> on_failure recovery
    let (state, results, _) = run_recipe(
        "cookbook/recipes/03_control_flow/08_poll_exhaustion_and_on_failure_recovery.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_eq!(state, RunState::Completed);
    assert!(results.iter().all(|r| r.step_name != "should_not_proceed"));
    let stalled = results
        .iter()
        .find(|r| r.step_name == "poll_stalled_job")
        .unwrap();
    assert_eq!(stalled.retry_attempt, 2);
    assert!(matches!(stalled.status, StepStatus::Failed(_)));
    let cancelled = results
        .iter()
        .find(|r| r.step_name == "cancel_stalled_job")
        .unwrap();
    assert_eq!(cancelled.status, StepStatus::Success);
    assert_eq!(
        cancelled
            .context_after
            .get("cancel_action")
            .map(String::as_str),
        Some("CANCEL")
    );

    // Recipe 09: Async fire-and-forget + wait_for barrier
    let (state, results, _) = run_recipe(
        "cookbook/recipes/03_control_flow/09_async_fire_and_forget_with_wait_for.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "03_control_flow/09_async_fire_and_forget_with_wait_for",
        &state,
        &results,
    );
    assert!(
        results
            .iter()
            .any(|r| r.step_name == "bg_audit_write" && r.status == StepStatus::Success)
    );
    assert!(
        results
            .iter()
            .any(|r| r.step_name == "bg_telemetry_ping" && r.status == StepStatus::Success)
    );
    let finalize = results
        .iter()
        .find(|r| r.step_name == "post_barrier_finalize")
        .unwrap();
    assert_eq!(
        finalize
            .context_after
            .get("barrier_state")
            .map(String::as_str),
        Some("cleared")
    );

    // Recipe 10: Structured within(since) temporal convergence + outer loop on_failure recovery
    let (state, results, _) = run_recipe(
        "cookbook/recipes/03_control_flow/10_within_temporal_and_loop_failure_recovery.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_eq!(state, RunState::Completed);
    let converge = results
        .iter()
        .rfind(|r| r.step_name == "converge_within_sla")
        .unwrap();
    assert_eq!(converge.status, StepStatus::Success);
    assert_eq!(converge.retry_attempt, 2);
    let loop_items: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "flaky_loop_item")
        .collect();
    assert_eq!(
        loop_items.len(),
        2,
        "Loop must abort on iter 2 and skip iter 3"
    );
    let rec_loop = results
        .iter()
        .find(|r| r.step_name == "recover_aborted_loop")
        .unwrap();
    assert_eq!(rec_loop.status, StepStatus::Success);
    assert_eq!(
        rec_loop
            .context_after
            .get("loop_abort_recovered")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 11: Inner do-block sibling on_failure recovery vs loop.continue_on_failure batch sweep + outer recovery
    let (state, results, _) = run_recipe(
        "cookbook/recipes/03_control_flow/11_loop_continue_on_failure_and_do_on_failure.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    let upserts: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "upsert_item")
        .collect();
    assert_eq!(upserts.len(), 3);
    assert_eq!(
        upserts
            .iter()
            .filter(|r| matches!(r.status, StepStatus::Success))
            .count(),
        2
    );
    assert_eq!(
        upserts
            .iter()
            .filter(|r| matches!(r.status, StepStatus::Failed(_)))
            .count(),
        1
    );
    let conflicts: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "resolve_conflict")
        .collect();
    assert_eq!(conflicts.len(), 1);
    assert_eq!(conflicts[0].status, StepStatus::Success);

    let mark_ok_count = results
        .iter()
        .filter(|r| r.step_name == "mark_item_ok" && matches!(r.status, StepStatus::Success))
        .count();
    assert_eq!(mark_ok_count, 2);

    let batch_items: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "dispatch_batch_item")
        .collect();
    assert_eq!(batch_items.len(), 4);
    assert_eq!(
        batch_items
            .iter()
            .filter(|r| matches!(r.status, StepStatus::Success))
            .count(),
        2
    );
    assert_eq!(
        batch_items
            .iter()
            .filter(|r| matches!(r.status, StepStatus::Failed(_)))
            .count(),
        2
    );
    let partial_handler = results
        .iter()
        .find(|r| r.step_name == "handle_partial_batch_failures")
        .expect("Expected handle_partial_batch_failures outer on_failure step");
    assert_eq!(partial_handler.status, StepStatus::Success);
    assert_eq!(
        partial_handler
            .context_after
            .get("batch_partial_handled")
            .map(String::as_str),
        Some("true")
    );

    server_handle.stop(true).await;
}

#[tokio::test]
async fn cookbook_chapter_04_recipes_execute_and_assert() {
    let (httpbin_base, server_handle) = spawn_httpbin_test_server();

    // Recipe 01: Hybrid mock_strategy: auto (mocked payment -> live httpbin)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/04_mocking_chaos/01_mock_strategy_hybrid_auto.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "04_mocking_chaos/01_mock_strategy_hybrid_auto",
        &state,
        &results,
    );
    assert_eq!(
        results[0]
            .context_after
            .get("mock_call")
            .map(String::as_str),
        Some("1")
    );
    assert_eq!(
        results[1].context_after.get("recorded_auth"),
        results[0].context_after.get("auth_code")
    );

    // Recipe 02: Dynamic request echo & incrementing $mock.call_count
    let (state, results, _) = run_recipe(
        "cookbook/recipes/04_mocking_chaos/02_dynamic_request_echo_and_call_count.yaml",
        None,
    )
    .await;
    assert_all_steps_succeeded(
        "04_mocking_chaos/02_dynamic_request_echo_and_call_count",
        &state,
        &results,
    );
    let dyn_ver = results
        .iter()
        .find(|r| r.step_name == "assert_call_progression")
        .unwrap();
    assert_eq!(
        dyn_ver
            .context_after
            .get("dynamic_mock_ok")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 03: Stateful sequences (repeat_last, cycle, error exhaustion)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/04_mocking_chaos/03_stateful_sequences_repeat_cycle_error.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    let exhausted = results
        .iter()
        .find(|r| r.step_name == "handle_exhausted_mock")
        .unwrap();
    assert_eq!(exhausted.status, StepStatus::Success);
    assert_eq!(
        exhausted
            .context_after
            .get("exhaustion_modes_verified")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 04: Chaos error_rate (100% circuit-breaker + 20% probabilistic retry recovery)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/04_mocking_chaos/04_chaos_error_rate_and_retry_resilience.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    let cb = results
        .iter()
        .find(|r| r.step_name == "circuit_breaker_fallback")
        .unwrap();
    assert_eq!(cb.status, StepStatus::Success);
    assert_eq!(
        cb.context_after.get("fallback_mode").map(String::as_str),
        Some("degraded_cache")
    );
    let chaos_ok_count = results
        .iter()
        .filter(|r| r.step_name == "flaky_gateway" && r.status == StepStatus::Success)
        .count();
    assert_eq!(chaos_ok_count, 6);

    // Recipe 05: Chaos timeout_rate fault injection & recovery
    let (state, results, _) = run_recipe(
        "cookbook/recipes/04_mocking_chaos/05_chaos_timeout_rate_and_recovery.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    let tf = results
        .iter()
        .find(|r| r.step_name == "timeout_fallback")
        .unwrap();
    assert_eq!(tf.status, StepStatus::Success);
    assert_eq!(
        tf.context_after
            .get("timeout_chaos_recovered")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 06: Latency distributions (fixed, interpolated, uniform, normal)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/04_mocking_chaos/06_latency_distributions_fixed_uniform_normal.yaml",
        None,
    )
    .await;
    assert_all_steps_succeeded(
        "04_mocking_chaos/06_latency_distributions_fixed_uniform_normal",
        &state,
        &results,
    );
    let fixed = results
        .iter()
        .find(|r| r.step_name == "fixed_latency_mock")
        .unwrap();
    assert!(
        fixed.latency_ms >= 20,
        "Expected >=20ms fixed latency, got {}",
        fixed.latency_ms
    );

    // Recipe 07: Multi-protocol offline CDC simulation (HTTP -> Postgres -> Kafka -> gRPC)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/04_mocking_chaos/07_multi_protocol_offline_cdc_simulation.yaml",
        None,
    )
    .await;
    assert_all_steps_succeeded(
        "04_mocking_chaos/07_multi_protocol_offline_cdc_simulation",
        &state,
        &results,
    );
    let cdc = results
        .iter()
        .find(|r| r.step_name == "verify_offline_cdc_chain")
        .unwrap();
    assert_eq!(
        cdc.context_after
            .get("cdc_simulation_ok")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 08: Contract schemas & Rhai runtime enforcement
    let (state, results, _) = run_recipe(
        "cookbook/recipes/04_mocking_chaos/08_contract_schemas_and_runtime_enforcement.yaml",
        None,
    )
    .await;
    assert_all_steps_succeeded(
        "04_mocking_chaos/08_contract_schemas_and_runtime_enforcement",
        &state,
        &results,
    );
    let contract = results
        .iter()
        .find(|r| r.step_name == "enforce_response_contract")
        .unwrap();
    assert_eq!(
        contract
            .context_after
            .get("contract_verified")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 09: Multi-VU chaos load SLA error budget (5 VUs, 500ms duration)
    let (state, results, summary) = run_recipe_with_summary(
        "cookbook/recipes/04_mocking_chaos/09_chaos_load_sla_error_budget.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(summary.vu_stats.len(), 5, "Expected all 5 VUs to execute");
    assert!(
        results
            .iter()
            .all(|r| matches!(r.status, StepStatus::Failed(_))),
        "failures_only should persist zero passing rows"
    );
    let sla_metric = summary
        .custom_metrics
        .iter()
        .find(|m| m.name == "checkout_sla_ok")
        .expect("Expected checkout_sla_ok metric in RunSummary");
    assert!(
        sla_metric.count >= 5 && sla_metric.rate == Some(1.0),
        "Expected >= 5 passing checkout_sla_ok samples with rate 1.0, got {sla_metric:?}"
    );

    // Recipe 10: Pre-implementation distributed Saga compensation
    let (state, results, _) = run_recipe(
        "cookbook/recipes/04_mocking_chaos/10_pre_implementation_saga_compensation.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    assert!(results.iter().all(|r| r.step_name != "confirm_order"));
    let saga = results
        .iter()
        .find(|r| r.step_name == "verify_saga_compensated")
        .unwrap();
    assert_eq!(saga.status, StepStatus::Success);
    assert_eq!(
        saga.context_after
            .get("saga_compensated")
            .map(String::as_str),
        Some("true")
    );

    server_handle.stop(true).await;
}

#[tokio::test]
async fn cookbook_chapter_04_mock_strategy_modes_guardrail() {
    let (httpbin_base, server_handle) = spawn_httpbin_test_server();

    // 1. mock_strategy: disabled ignores mock block (418) and calls live httpbin (200)
    let disabled_yaml = format!(
        r#"
test: cookbook.mock.disabled_calls_live
config:
  mode: realtime
  mock_strategy: disabled
  virtual_users: 1
  timeout: 10s
scenario:
  - name: live_overrides_mock
    protocol: http
    endpoint: {httpbin_base}/get
    method: GET
    mock:
      response:
        status: 418
    extract:
      live_status: response.status
    validate:
      - response.status == 200
"#
    );
    let plan = TestPlan::from_yaml_str(&disabled_yaml).unwrap();
    let exec = Compiler::compile(&plan).unwrap();
    let run_id = exec.run_id.clone();
    let (store, _temp) = make_temp_store();
    store
        .store_run(&run_id, &serde_json::to_string(&exec).unwrap())
        .unwrap();
    RunManager::new(exec, store.clone())
        .execute()
        .await
        .unwrap();
    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    assert_eq!(state, RunState::Completed);
    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert_eq!(
        results[0]
            .context_after
            .get("live_status")
            .map(String::as_str),
        Some("200")
    );
    assert!(!results[0].request.as_ref().unwrap().mocked);

    // 2. mock_strategy: required fails fast when an HTTP step omits mock:
    let required_missing_yaml = r#"
test: cookbook.mock.required_missing_fails
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 10s
scenario:
  - name: unmocked_http_step
    protocol: http
    endpoint: https://example.internal/ping
    method: GET
"#;
    let plan_req = TestPlan::from_yaml_str(required_missing_yaml).unwrap();
    let exec_req = Compiler::compile(&plan_req).unwrap();
    let run_id_req = exec_req.run_id.clone();
    let (store_req, _temp_req) = make_temp_store();
    store_req
        .store_run(&run_id_req, &serde_json::to_string(&exec_req).unwrap())
        .unwrap();
    RunManager::new(exec_req, store_req.clone())
        .execute()
        .await
        .unwrap();
    let state_req: RunState =
        serde_json::from_str(&store_req.get_run_state(&run_id_req).unwrap().unwrap()).unwrap();
    assert!(matches!(state_req, RunState::Failed(_)));

    server_handle.stop(true).await;
}

#[tokio::test]
async fn cookbook_chapter_05_recipes_execute_and_assert() {
    let (httpbin_base, server_handle) = spawn_httpbin_test_server();

    // Recipe 01: RFC-4180 CSV (BOM, leading zeros, quoted commas, escaped quotes, Unicode) + api_key redaction
    let (state, results, _) = run_recipe(
        "cookbook/recipes/05_data_sources/01_csv_rfc4180_quotes_unicode_redaction.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "05_data_sources/01_csv_rfc4180_quotes_unicode_redaction",
        &state,
        &results,
    );
    let post_rows: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "post_account_payload")
        .collect();
    assert_eq!(post_rows.len(), 4);
    let codes: HashSet<&str> = post_rows
        .iter()
        .filter_map(|r| r.context_after.get("echo_code").map(String::as_str))
        .collect();
    assert_eq!(
        codes,
        ["00042", "00108", "00777", "00999"]
            .into_iter()
            .collect::<HashSet<&str>>()
    );
    let companies: HashSet<&str> = post_rows
        .iter()
        .filter_map(|r| r.context_after.get("echo_company").map(String::as_str))
        .collect();
    assert!(companies.contains("Acme, Inc."));
    let tiers: HashSet<&str> = post_rows
        .iter()
        .filter_map(|r| r.context_after.get("echo_tier").map(String::as_str))
        .collect();
    assert!(tiers.contains("VIP \"Gold\""));
    let cities: HashSet<&str> = post_rows
        .iter()
        .filter_map(|r| r.context_after.get("echo_city").map(String::as_str))
        .collect();
    assert!(cities.contains("Café München"));
    for r in &results {
        assert_eq!(
            r.context_before.get("accounts.api_key").map(String::as_str),
            Some("[REDACTED]")
        );
        assert_eq!(
            r.context_after.get("accounts.api_key").map(String::as_str),
            Some("[REDACTED]")
        );
    }
    for r in &post_rows {
        let live_key = r.context_after.get("echo_key").map(String::as_str).unwrap();
        assert!(
            live_key.starts_with("sk-live-"),
            "Expected live wire api_key, got '{live_key}'"
        );
    }

    // Recipe 02: Single JSON object global config + NDJSON nested event stream
    let (state, results, _) = run_recipe(
        "cookbook/recipes/05_data_sources/02_json_single_object_and_ndjson.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "05_data_sources/02_json_single_object_and_ndjson",
        &state,
        &results,
    );
    let dispatch_rows: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "dispatch_event")
        .collect();
    assert_eq!(dispatch_rows.len(), 4);
    assert!(dispatch_rows.iter().all(|r| {
        r.context_after.get("echo_tenant").map(String::as_str) == Some("tenant-prod-01")
    }));
    let event_ids: HashSet<&str> = dispatch_rows
        .iter()
        .filter_map(|r| r.context_after.get("echo_event_id").map(String::as_str))
        .collect();
    assert_eq!(
        event_ids,
        ["evt-901", "evt-902", "evt-903", "evt-904"]
            .into_iter()
            .collect::<HashSet<&str>>()
    );
    let regions: HashSet<&str> = dispatch_rows
        .iter()
        .filter_map(|r| r.context_after.get("echo_region").map(String::as_str))
        .collect();
    assert_eq!(
        regions,
        ["us-east", "eu-west", "ap-south", "us-west"]
            .into_iter()
            .collect::<HashSet<&str>>()
    );

    // Recipe 03: Pure faker generator shorthands + templates
    let (state, results, _) = run_recipe(
        "cookbook/recipes/05_data_sources/03_faker_generator_and_shorthands.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "05_data_sources/03_faker_generator_and_shorthands",
        &state,
        &results,
    );
    let lead_steps: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "submit_lead")
        .collect();
    assert_eq!(lead_steps.len(), 3);
    let lead_ids: HashSet<&str> = lead_steps
        .iter()
        .filter_map(|r| r.context_after.get("echo_lead_id").map(String::as_str))
        .collect();
    assert_eq!(lead_ids.len(), 3);
    assert!(
        results
            .iter()
            .filter(|r| r.step_name == "validate_faker_types")
            .all(|r| r.context_after.get("faker_valid").map(String::as_str) == Some("true"))
    );

    // Recipe 04: Multi-source referential integrity (from_source CSV + NDJSON)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/05_data_sources/04_referential_integrity_from_source.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "05_data_sources/04_referential_integrity_from_source",
        &state,
        &results,
    );
    let ref_posts: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "post_correlated_envelope")
        .collect();
    assert_eq!(ref_posts.len(), 4);
    for r in &ref_posts {
        assert_eq!(
            r.context_after.get("ref_integrity_ok").map(String::as_str),
            Some("true")
        );
        assert_eq!(
            r.context_after.get("echo_buyer_email"),
            r.context_before.get("users.email")
        );
    }

    // Recipe 05: Multi-source wrap-around under duration (sequential CSV + shuffle JSON)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/05_data_sources/05_multi_source_wraparound_duration.yaml",
        None,
    )
    .await;
    assert_all_steps_succeeded(
        "05_data_sources/05_multi_source_wraparound_duration",
        &state,
        &results,
    );
    let wrap_metrics: Vec<f64> = results
        .iter()
        .filter(|r| r.step_name == "process_seeded_iteration")
        .filter_map(|r| r.tracked_metric.as_ref().map(|m| m.value))
        .collect();
    assert!(
        wrap_metrics.len() >= 6,
        "Expected >= 6 wrapped iterations, got {}",
        wrap_metrics.len()
    );

    // Recipe 06: Full dataset enumeration via Rhai + direct $data_sources.<name> loop
    let (state, results, _) = run_recipe(
        "cookbook/recipes/05_data_sources/06_data_source_full_dataset_rhai_and_direct.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "05_data_sources/06_data_source_full_dataset_rhai_and_direct",
        &state,
        &results,
    );
    let loop_posts: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "post_single_event")
        .collect();
    assert_eq!(loop_posts.len(), 4);
    let audit = results
        .iter()
        .find(|r| r.step_name == "confirm_dataset_audit")
        .unwrap();
    assert_eq!(
        audit.context_after.get("p1_count").map(String::as_str),
        Some("2")
    );
    assert_eq!(
        audit.context_after.get("p1_total").map(String::as_str),
        Some("360.25")
    );
    assert_eq!(
        audit
            .context_after
            .get("dataset_audit_ok")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 07: Multi-hop chained faker + whole-row JSON object binding
    let (state, results, _) = run_recipe(
        "cookbook/recipes/05_data_sources/07_full_row_object_and_chained_faker.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "05_data_sources/07_full_row_object_and_chained_faker",
        &state,
        &results,
    );
    let chain_posts: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "post_full_row_and_audit")
        .collect();
    assert_eq!(chain_posts.len(), 3);
    for r in &chain_posts {
        assert_eq!(
            r.context_after.get("chain_ok").map(String::as_str),
            Some("true")
        );
        assert_eq!(
            r.context_after.get("echo_linked_session"),
            r.context_before.get("session_meta.session_id")
        );
        assert_eq!(
            r.context_after.get("echo_raw_event_id"),
            r.context_before.get("events.event_id")
        );
    }

    // Recipe 08: Live Postgres database data_source seeding (runs when local Postgres :5442 is reachable)
    if std::net::TcpStream::connect_timeout(
        &"127.0.0.1:5442".parse().unwrap(),
        std::time::Duration::from_secs(1),
    )
    .is_ok()
    {
        let (state, results, _) = run_recipe(
            "cookbook/recipes/05_data_sources/08_postgres_database_data_source.yaml",
            Some(&httpbin_base),
        )
        .await;
        assert_all_steps_succeeded(
            "05_data_sources/08_postgres_database_data_source",
            &state,
            &results,
        );
        let pg_posts: Vec<&StepResult> = results
            .iter()
            .filter(|r| r.step_name == "post_pg_seeded_order")
            .collect();
        assert_eq!(pg_posts.len(), 4);
        let pg_codes: HashSet<&str> = pg_posts
            .iter()
            .filter_map(|r| {
                r.context_after
                    .get("echo_customer_code")
                    .map(String::as_str)
            })
            .collect();
        assert_eq!(
            pg_codes,
            ["C-0001", "C-0002", "C-0003", "C-0004"]
                .into_iter()
                .collect::<HashSet<&str>>()
        );
        for r in &results {
            assert_eq!(
                r.context_before
                    .get("pg_customers.api_secret")
                    .map(String::as_str),
                Some("[REDACTED]")
            );
            assert_eq!(
                r.context_after
                    .get("pg_customers.api_secret")
                    .map(String::as_str),
                Some("[REDACTED]")
            );
        }
        for r in &pg_posts {
            assert_eq!(
                r.context_after.get("pg_join_ok").map(String::as_str),
                Some("true")
            );
            assert_eq!(
                r.context_after.get("echo_email"),
                r.context_before.get("pg_customers.email")
            );
            let live_secret = r
                .context_after
                .get("echo_pg_val")
                .map(String::as_str)
                .unwrap();
            assert!(
                live_secret.starts_with("pg-sec-"),
                "Expected live Postgres secret on wire, got '{live_secret}'"
            );
        }
    }

    // Recipe 09: Memory-mapped CSV deterministic sample_size + max_uses + on_exhausted: stop_vu
    let (state, results, _) = run_recipe(
        "cookbook/recipes/05_data_sources/09_mmap_sampling_max_uses_and_dataset_uri.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "05_data_sources/09_mmap_sampling_max_uses_and_dataset_uri",
        &state,
        &results,
    );
    let sampled_posts: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "post_sampled_account")
        .collect();
    assert_eq!(
        sampled_posts.len(),
        4,
        "sample_size: 2 * max_uses: 2 must yield exactly 4 total dispatches before stop_vu"
    );
    let mut code_counts: HashMap<&str, usize> = HashMap::new();
    for r in &sampled_posts {
        let code = r
            .context_after
            .get("echo_code")
            .map(String::as_str)
            .unwrap();
        *code_counts.entry(code).or_insert(0) += 1;
    }
    assert_eq!(code_counts.len(), 2);
    assert!(
        code_counts.values().all(|&c| c == 2),
        "each sampled row must be dispatched exactly max_uses=2 times: {code_counts:?}"
    );

    // Recipe 10: Headerless CSV (has_header: false) with ordered columns, name->index map, and positional col_0.. keys
    let (state, results, _) = run_recipe(
        "cookbook/recipes/05_data_sources/10_headerless_csv_columns_and_positional_keys.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "05_data_sources/10_headerless_csv_columns_and_positional_keys",
        &state,
        &results,
    );
    let headerless_steps: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "submit_headerless_profile")
        .collect();
    assert_eq!(headerless_steps.len(), 6);
    let unique_headerless_ids: std::collections::HashSet<&str> = headerless_steps
        .iter()
        .map(|r| r.context_after.get("echo_id").map(String::as_str).unwrap())
        .collect();
    assert_eq!(unique_headerless_ids.len(), 6);
    assert!(
        headerless_steps.iter().all(|r| {
            r.context_after
                .get("users_ordered.api_secret")
                .map(String::as_str)
                == Some("[REDACTED]")
        }),
        "Sensitive headerless column 'users_ordered.api_secret' must be redacted in snapshots"
    );

    // Recipe 11: Multi-VU config.iterations: until_eof single-pass consumption + explicit repeat: forever lookup
    let (state, results, summary) = run_recipe_with_summary(
        "cookbook/recipes/05_data_sources/11_iterations_until_eof_and_repeat_once.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "05_data_sources/11_iterations_until_eof_and_repeat_once",
        &state,
        &results,
    );
    let unique_processed: std::collections::HashSet<&str> = results
        .iter()
        .filter(|r| r.step_name == "process_user_once")
        .map(|r| {
            r.context_after
                .get("processed_id")
                .map(String::as_str)
                .unwrap()
        })
        .collect();
    assert_eq!(
        unique_processed.len(),
        6,
        "Expected 6 unique rows processed once across 2 VUs"
    );
    let rows_metric = summary
        .custom_metrics
        .iter()
        .find(|m| m.name == "rows_consumed_ok")
        .expect("Expected rows_consumed_ok custom metric");
    assert_eq!(rows_metric.count, 6);
    assert_eq!(rows_metric.rate, Some(1.0));

    server_handle.stop(true).await;
}

#[tokio::test]
async fn cookbook_chapter_05_fail_loud_guardrails() {
    // 1. Forward reference from_source(later_source.col) fails at compile time
    let forward_ref_yaml = r#"
test: cookbook.data.forward_ref_compile_error
config:
  mode: realtime
  virtual_users: 1
  timeout: 10s
data_sources:
  - name: bad_faker
    generator: faker
    fields:
      email: from_source(later_users.email)
  - name: later_users
    source: csv
    path: cookbook/data/users.csv
scenario:
  - name: dummy
    protocol: script
    script: |
      context.ok = "true";
"#;
    let plan = TestPlan::from_yaml_str(forward_ref_yaml).unwrap();
    let err = Compiler::compile(&plan).unwrap_err().to_string();
    assert!(
        err.contains("unknown or undeclared prior source"),
        "Expected forward-ref compile error, got: {err}"
    );

    // 2. Missing CSV path fails loudly before spawning VUs (RunState::Failed, 0 results)
    let missing_file_yaml = r#"
test: cookbook.data.missing_csv_fails_loudly
config:
  mode: realtime
  virtual_users: 2
  timeout: 10s
data_sources:
  - name: missing_csv
    source: csv
    path: cookbook/data/does_not_exist_anywhere.csv
scenario:
  - name: should_not_start
    protocol: script
    script: |
      context.ran = "true";
"#;
    let plan_missing = TestPlan::from_yaml_str(missing_file_yaml).unwrap();
    let exec_missing = Compiler::compile(&plan_missing).unwrap();
    let run_id_missing = exec_missing.run_id.clone();
    let (store_missing, _tmp_missing) = make_temp_store();
    store_missing
        .store_run(
            &run_id_missing,
            &serde_json::to_string(&exec_missing).unwrap(),
        )
        .unwrap();
    RunManager::new(exec_missing, store_missing.clone())
        .execute()
        .await
        .unwrap();
    let state_missing: RunState = serde_json::from_str(
        &store_missing
            .get_run_state(&run_id_missing)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(
        matches!(&state_missing, RunState::Failed(msg) if msg.contains("Failed to read CSV data_source")),
        "Expected CSV load failure, got {state_missing:?}"
    );
    assert!(
        store_missing
            .get_run_results(&run_id_missing)
            .unwrap()
            .is_empty()
    );

    // 3. Unresolved env var in data_sources[].path under strict_variables fails loudly at startup
    let unresolved_path_yaml = r#"
test: cookbook.data.unresolved_path_strict
config:
  mode: realtime
  virtual_users: 1
  timeout: 10s
  strict_variables: true
data_sources:
  - name: env_csv
    source: csv
    path: "${MISSING_COOKBOOK_DATA_PATH}"
scenario:
  - name: never_runs
    protocol: script
    script: |
      context.ran = "true";
"#;
    let plan_env = TestPlan::from_yaml_str(unresolved_path_yaml).unwrap();
    let exec_env = Compiler::compile(&plan_env).unwrap();
    let run_id_env = exec_env.run_id.clone();
    let (store_env, _tmp_env) = make_temp_store();
    store_env
        .store_run(&run_id_env, &serde_json::to_string(&exec_env).unwrap())
        .unwrap();
    RunManager::new(exec_env, store_env.clone())
        .execute()
        .await
        .unwrap();
    let state_env: RunState =
        serde_json::from_str(&store_env.get_run_state(&run_id_env).unwrap().unwrap()).unwrap();
    assert!(
        matches!(&state_env, RunState::Failed(msg) if msg.contains("Unresolved variable(s) in strict mode")),
        "Expected strict env var failure, got {state_env:?}"
    );

    // 4. Calling data_source_rows() on a dynamic faker generator fails cleanly and routes to on_failure
    let faker_enum_yaml = r#"
test: cookbook.data.faker_rows_rejected
config:
  mode: realtime
  virtual_users: 1
  timeout: 10s
data_sources:
  - name: fake_users
    generator: faker
    fields:
      id: uuid
scenario:
  - name: bad_enum
    protocol: script
    script: |
      let rows = data_source_rows("fake_users");
      typed.count = rows.len();
    on_failure: handle_faker_error

  - name: handle_faker_error
    protocol: script
    script: |
      context.faker_enum_rejected = "true";
"#;
    let plan_faker = TestPlan::from_yaml_str(faker_enum_yaml).unwrap();
    let exec_faker = Compiler::compile(&plan_faker).unwrap();
    let run_id_faker = exec_faker.run_id.clone();
    let (store_faker, _tmp_faker) = make_temp_store();
    store_faker
        .store_run(&run_id_faker, &serde_json::to_string(&exec_faker).unwrap())
        .unwrap();
    RunManager::new(exec_faker, store_faker.clone())
        .execute()
        .await
        .unwrap();
    let state_faker: RunState =
        serde_json::from_str(&store_faker.get_run_state(&run_id_faker).unwrap().unwrap()).unwrap();
    assert_eq!(state_faker, RunState::Completed);
    let results_faker: Vec<StepResult> = store_faker
        .get_run_results(&run_id_faker)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    let bad = results_faker
        .iter()
        .find(|r| r.step_name == "bad_enum")
        .unwrap();
    assert!(
        matches!(&bad.status, StepStatus::Failed(msg) if msg.contains("dynamic faker generator")),
        "Expected dynamic faker generator error, got {:?}",
        bad.status
    );
    let handled = results_faker
        .iter()
        .find(|r| r.step_name == "handle_faker_error")
        .unwrap();
    assert_eq!(
        handled
            .context_after
            .get("faker_enum_rejected")
            .map(String::as_str),
        Some("true")
    );
}

async fn spawn_grpcbin_test_server() -> (String, tokio::task::JoinHandle<()>) {
    use prost::Message as _;
    use prost_reflect::{
        DescriptorPool, DynamicMessage, MapKey, MethodDescriptor, Value as ReflectValue,
    };
    use std::convert::Infallible;
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tonic::Status;
    use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};

    let proto_path = repo_root().join("cookbook/proto/grpcbin.proto");
    let proto_dir = proto_path.parent().unwrap();
    let fds = protox::compile([&proto_path], [proto_dir]).unwrap();
    let fds_bytes = fds.encode_to_vec();
    let pool = DescriptorPool::decode(fds_bytes.as_slice()).unwrap();
    let svc_desc = pool.get_service_by_name("grpcbin.GRPCBin").unwrap();

    let dummy_unary = svc_desc
        .methods()
        .find(|m| m.name() == "DummyUnary")
        .unwrap();
    let dummy_stream = svc_desc
        .methods()
        .find(|m| m.name() == "DummyServerStream")
        .unwrap();
    let headers_unary = svc_desc
        .methods()
        .find(|m| m.name() == "HeadersUnary")
        .unwrap();
    let specific_error = svc_desc
        .methods()
        .find(|m| m.name() == "SpecificError")
        .unwrap();

    #[derive(Clone)]
    struct DynCodec(MethodDescriptor);
    impl Codec for DynCodec {
        type Encode = DynamicMessage;
        type Decode = DynamicMessage;
        type Encoder = DynEnc;
        type Decoder = DynDec;
        fn encoder(&mut self) -> Self::Encoder {
            DynEnc
        }
        fn decoder(&mut self) -> Self::Decoder {
            DynDec(self.0.input())
        }
    }
    #[derive(Default)]
    struct DynEnc;
    impl Encoder for DynEnc {
        type Item = DynamicMessage;
        type Error = Status;
        fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
            item.encode(dst)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }
    struct DynDec(prost_reflect::MessageDescriptor);
    impl Decoder for DynDec {
        type Item = DynamicMessage;
        type Error = Status;
        fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
            DynamicMessage::decode(self.0.clone(), src)
                .map(Some)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }

    #[derive(Clone)]
    struct UnaryHandler {
        path: String,
        output_desc: prost_reflect::MessageDescriptor,
    }
    impl tonic::server::UnaryService<DynamicMessage> for UnaryHandler {
        type Response = DynamicMessage;
        type Future =
            Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;

        fn call(&mut self, req: tonic::Request<DynamicMessage>) -> Self::Future {
            let path = self.path.clone();
            let output_desc = self.output_desc.clone();
            Box::pin(async move {
                if path.ends_with("/SpecificError") {
                    let msg = req.into_inner();
                    let code_u32 = msg
                        .get_field_by_name("code")
                        .and_then(|v| v.as_u32())
                        .unwrap_or(5);
                    let reason = msg
                        .get_field_by_name("reason")
                        .and_then(|v| v.as_str().map(str::to_string))
                        .unwrap_or_else(|| "specific error".to_string());
                    let code = tonic::Code::from_i32(code_u32 as i32);
                    return Err(Status::new(code, reason));
                }

                if path.ends_with("/HeadersUnary") {
                    let mut reply = DynamicMessage::new(output_desc.clone());
                    let meta_field = output_desc.get_field_by_name("Metadata").unwrap();
                    let entry_kind = meta_field.kind();
                    let entry_msg = entry_kind.as_message().unwrap();
                    let val_field = entry_msg.get_field_by_name("value").unwrap();
                    let val_kind = val_field.kind();
                    let values_desc = val_kind.as_message().unwrap().clone();
                    let mut meta_map: HashMap<MapKey, ReflectValue> = HashMap::new();
                    for kv in req.metadata().iter() {
                        if let tonic::metadata::KeyAndValueRef::Ascii(k, v) = kv
                            && let Ok(vs) = v.to_str()
                        {
                            let mut vals_msg = DynamicMessage::new(values_desc.clone());
                            vals_msg.set_field_by_name(
                                "values",
                                ReflectValue::List(vec![ReflectValue::String(vs.to_string())]),
                            );
                            meta_map.insert(
                                MapKey::String(k.as_str().to_string()),
                                ReflectValue::Message(vals_msg),
                            );
                        }
                    }
                    reply.set_field_by_name("Metadata", ReflectValue::Map(meta_map));
                    return Ok(tonic::Response::new(reply));
                }

                // DummyUnary: echo the request message
                Ok(tonic::Response::new(req.into_inner()))
            })
        }
    }

    #[derive(Clone)]
    struct StreamHandler;
    type DynStream =
        Pin<Box<dyn tokio_stream::Stream<Item = Result<DynamicMessage, Status>> + Send>>;
    impl tonic::server::ServerStreamingService<DynamicMessage> for StreamHandler {
        type Response = DynamicMessage;
        type ResponseStream = DynStream;
        type Future = Pin<
            Box<dyn Future<Output = Result<tonic::Response<Self::ResponseStream>, Status>> + Send>,
        >;

        fn call(&mut self, req: tonic::Request<DynamicMessage>) -> Self::Future {
            Box::pin(async move {
                let msg = req.into_inner();
                #[allow(clippy::result_large_err)]
                let frames: Vec<Result<DynamicMessage, Status>> =
                    (0..3).map(|_| Ok(msg.clone())).collect();
                let stream: DynStream = Box::pin(tokio_stream::iter(frames));
                Ok(tonic::Response::new(stream))
            })
        }
    }

    #[derive(Clone)]
    struct GrpcBinSvc {
        dummy_unary: MethodDescriptor,
        dummy_stream: MethodDescriptor,
        headers_unary: MethodDescriptor,
        specific_error: MethodDescriptor,
    }
    impl tonic::server::NamedService for GrpcBinSvc {
        const NAME: &'static str = "grpcbin.GRPCBin";
    }
    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::BoxBody>> for GrpcBinSvc {
        type Response = tonic::codegen::http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(
            &mut self,
            req: tonic::codegen::http::Request<tonic::body::BoxBody>,
        ) -> Self::Future {
            let path = req.uri().path().to_string();
            if path.ends_with("/DummyServerStream") {
                let mut grpc = tonic::server::Grpc::new(DynCodec(self.dummy_stream.clone()));
                Box::pin(async move { Ok(grpc.server_streaming(StreamHandler, req).await) })
            } else if path.ends_with("/HeadersUnary") {
                let mut grpc = tonic::server::Grpc::new(DynCodec(self.headers_unary.clone()));
                let handler = UnaryHandler {
                    path,
                    output_desc: self.headers_unary.output(),
                };
                Box::pin(async move { Ok(grpc.unary(handler, req).await) })
            } else if path.ends_with("/SpecificError") {
                let mut grpc = tonic::server::Grpc::new(DynCodec(self.specific_error.clone()));
                let handler = UnaryHandler {
                    path,
                    output_desc: self.specific_error.output(),
                };
                Box::pin(async move { Ok(grpc.unary(handler, req).await) })
            } else {
                let mut grpc = tonic::server::Grpc::new(DynCodec(self.dummy_unary.clone()));
                let handler = UnaryHandler {
                    path,
                    output_desc: self.dummy_unary.output(),
                };
                Box::pin(async move { Ok(grpc.unary(handler, req).await) })
            }
        }
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let svc = GrpcBinSvc {
        dummy_unary,
        dummy_stream,
        headers_unary,
        specific_error,
    };
    let handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(incoming)
            .await;
    });
    (format!("http://127.0.0.1:{port}"), handle)
}

async fn spawn_ldap_test_server() -> (
    String,
    tokio::task::JoinHandle<()>,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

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

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ldap_sockets = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let accepted = ldap_sockets.clone();
    let port = listener.local_addr().unwrap().port();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            accepted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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
                        let id_copy = id_bytes.to_vec();
                        if id_tag != 0x02 {
                            buf.drain(..consumed);
                            continue;
                        }
                        let Some((op_tag, op_body, _)) = parse_tlv(after_id) else {
                            buf.drain(..consumed);
                            continue;
                        };

                        match op_tag {
                            0x60 => {
                                let (_, _ver, after_ver) = parse_tlv(op_body).unwrap();
                                let (_, dn_bytes, after_dn) = parse_tlv(after_ver).unwrap();
                                let (_, pw_bytes, _) = parse_tlv(after_dn).unwrap();
                                let dn = String::from_utf8_lossy(dn_bytes);
                                let pw = String::from_utf8_lossy(pw_bytes);
                                let (rc, msg) = if (dn == "cn=admin,dc=planetexpress,dc=com"
                                    && pw == "GoodNewsEveryone")
                                    || (dn == "cn=Philip J. Fry,ou=people,dc=planetexpress,dc=com"
                                        && pw == "fry")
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
                            0x63 => {
                                if op_body.windows(3).any(|w| w == b"fry")
                                    && !op_body.windows(11).any(|w| w == b"nonexistent")
                                {
                                    let entry = wrap_ldap_msg(
                                        &id_copy,
                                        0x64,
                                        &search_entry_payload(
                                            "cn=Philip J. Fry,ou=people,dc=planetexpress,dc=com",
                                            &[
                                                ("uid", &["fry"]),
                                                ("cn", &["Philip J. Fry"]),
                                                ("mail", &["fry@planetexpress.com"]),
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
    (format!("ldap://127.0.0.1:{port}"), handle, ldap_sockets)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cookbook_chapter_06_recipes_execute_and_assert() {
    let (httpbin_base, httpbin_handle) = spawn_httpbin_test_server();
    let (grpcbin_base, grpcbin_handle) = spawn_grpcbin_test_server().await;
    let (ldap_base, ldap_handle, ldap_sockets) = spawn_ldap_test_server().await;

    let rewrites = [
        ("http://localhost:8082", httpbin_base.as_str()),
        ("http://localhost:9000", grpcbin_base.as_str()),
        ("ldap://localhost:10389", ldap_base.as_str()),
    ];

    // Recipe 03: gRPC unary + metadata redaction + expected NotFound (5)
    let (state, results, _) = run_recipe_with_rewrites(
        "cookbook/recipes/06_multi_protocol/03_grpc_unary_metadata_and_expected_errors.yaml",
        &rewrites,
    )
    .await;
    assert_all_steps_succeeded(
        "06_multi_protocol/03_grpc_unary_metadata_and_expected_errors",
        &state,
        &results,
    );
    let empty_response = results
        .iter()
        .find(|r| r.step_name == "accept_empty_response")
        .unwrap();
    assert_eq!(empty_response.response.as_ref().unwrap().status_code, 204);
    assert!(empty_response.response.as_ref().unwrap().body.is_none());
    assert!(
        empty_response
            .validations
            .iter()
            .all(|result| result.passed)
    );
    let required_response = results
        .iter()
        .find(|r| r.step_name == "call_dummy_unary")
        .unwrap();
    assert!(required_response.response.as_ref().unwrap().body.is_some());

    let hdr_step = results
        .iter()
        .find(|r| r.step_name == "verify_merged_metadata")
        .unwrap();
    assert_eq!(
        hdr_step
            .request
            .as_ref()
            .unwrap()
            .headers
            .get("authorization")
            .map(String::as_str),
        Some("[REDACTED]")
    );
    let err_step = results
        .iter()
        .find(|r| r.step_name == "expect_grpc_not_found")
        .unwrap();
    assert_eq!(
        err_step
            .context_after
            .get("grpc_err_status")
            .map(String::as_str),
        Some("NotFound")
    );

    // Recipe 04: gRPC server-streaming + DescriptorPool cache reuse across loop
    let (state, results, _) = run_recipe_with_rewrites(
        "cookbook/recipes/06_multi_protocol/04_grpc_server_streaming_and_descriptor_cache.yaml",
        &rewrites,
    )
    .await;
    assert_all_steps_succeeded(
        "06_multi_protocol/04_grpc_server_streaming_and_descriptor_cache",
        &state,
        &results,
    );
    assert!(atlasuri::engine::grpc::descriptor_cache_len() >= 1);
    let stream_confirm = results
        .iter()
        .find(|r| r.step_name == "confirm_streaming_results")
        .unwrap();
    assert_eq!(
        stream_confirm
            .context_after
            .get("streaming_verified")
            .map(String::as_str),
        Some("true")
    );

    // Recipe 05: LDAP pooled search + authenticate + expected 49 + trace password redaction
    let (state, results, _) = run_recipe_with_rewrites(
        "cookbook/recipes/06_multi_protocol/05_ldap_search_authenticate_and_error_codes.yaml",
        &rewrites,
    )
    .await;
    assert_all_steps_succeeded(
        "06_multi_protocol/05_ldap_search_authenticate_and_error_codes",
        &state,
        &results,
    );
    // All searches share one service bind. Each of the three user binds is isolated.
    assert_eq!(ldap_sockets.load(std::sync::atomic::Ordering::Relaxed), 4);
    let auth_trace = results
        .iter()
        .find(|r| r.step_name == "auth_direct_dn_valid")
        .unwrap()
        .request
        .as_ref()
        .unwrap()
        .body
        .as_ref()
        .unwrap();
    assert_eq!(
        auth_trace.get("password").and_then(|v| v.as_str()),
        Some("[REDACTED]")
    );
    assert_eq!(
        auth_trace.get("bind_password").and_then(|v| v.as_str()),
        Some("[REDACTED]")
    );

    // Recipe 06: Deterministic offline ldap://noop + HTTP enrichment
    let (state, results, _) = run_recipe_with_rewrites(
        "cookbook/recipes/06_multi_protocol/06_ldap_noop_and_http_identity_enrichment.yaml",
        &rewrites,
    )
    .await;
    assert_all_steps_succeeded(
        "06_multi_protocol/06_ldap_noop_and_http_identity_enrichment",
        &state,
        &results,
    );
    let enrich = results
        .iter()
        .find(|r| r.step_name == "enrich_via_http")
        .unwrap();
    assert_eq!(
        enrich.context_after.get("echo_user_dn").map(String::as_str),
        Some("uid=offline-ci,dc=example,dc=com")
    );

    // Recipes 01, 02, 07, 08: Live Postgres / Kafka / Cassandra orchestration when local containers are reachable
    let pg_ok = std::net::TcpStream::connect_timeout(
        &"127.0.0.1:5442".parse().unwrap(),
        std::time::Duration::from_secs(1),
    )
    .is_ok();
    let kafka_ok = std::net::TcpStream::connect_timeout(
        &"127.0.0.1:9092".parse().unwrap(),
        std::time::Duration::from_secs(1),
    )
    .is_ok();
    let cassandra_ok = std::net::TcpStream::connect_timeout(
        &"127.0.0.1:9042".parse().unwrap(),
        std::time::Duration::from_secs(1),
    )
    .is_ok();

    if pg_ok {
        let (state, results, _) = run_recipe_with_rewrites(
            "cookbook/recipes/06_multi_protocol/01_http_to_postgres_crud_pipeline.yaml",
            &rewrites,
        )
        .await;
        assert_all_steps_succeeded(
            "06_multi_protocol/01_http_to_postgres_crud_pipeline",
            &state,
            &results,
        );
        let confirm = results
            .iter()
            .find(|r| r.step_name == "confirm_order_postgres")
            .unwrap();
        assert_eq!(
            confirm
                .context_after
                .get("final_status")
                .map(String::as_str),
            Some("CONFIRMED")
        );
    }

    if pg_ok && kafka_ok {
        let (state, results, _) = run_recipe_with_rewrites(
            "cookbook/recipes/06_multi_protocol/02_http_postgres_kafka_event_pipeline.yaml",
            &rewrites,
        )
        .await;
        assert_all_steps_succeeded(
            "06_multi_protocol/02_http_postgres_kafka_event_pipeline",
            &state,
            &results,
        );
        let pub_step = results
            .iter()
            .find(|r| r.step_name == "mark_order_published")
            .unwrap();
        assert_eq!(
            pub_step
                .context_after
                .get("final_status")
                .map(String::as_str),
            Some("PUBLISHED")
        );
    }

    if cassandra_ok {
        let (state, results, _) = run_recipe_with_rewrites(
            "cookbook/recipes/06_multi_protocol/07_http_to_cassandra_eventual_consistency.yaml",
            &rewrites,
        )
        .await;
        assert_all_steps_succeeded(
            "06_multi_protocol/07_http_to_cassandra_eventual_consistency",
            &state,
            &results,
        );
        let conv = results
            .iter()
            .find(|r| r.step_name == "poll_cassandra_convergence")
            .unwrap();
        assert_eq!(
            conv.context_after.get("audit_rows").map(String::as_str),
            Some("1")
        );
    }

    if pg_ok && kafka_ok && cassandra_ok {
        let (state, results, _) = run_recipe_with_rewrites(
            "cookbook/recipes/06_multi_protocol/08_five_protocol_enterprise_orchestration.yaml",
            &rewrites,
        )
        .await;
        assert_all_steps_succeeded(
            "06_multi_protocol/08_five_protocol_enterprise_orchestration",
            &state,
            &results,
        );
        let fin = results
            .iter()
            .find(|r| r.step_name == "finalize_orchestration")
            .unwrap();
        assert_eq!(
            fin.context_after
                .get("final_order_status")
                .map(String::as_str),
            Some("COMPLETED")
        );
        assert_eq!(fin.tracked_metric.as_ref().map(|m| m.value), Some(1.0));
    }

    grpcbin_handle.abort();
    ldap_handle.abort();
    httpbin_handle.stop(true).await;

    // 6.9 Apache Arrow Flight / FlightSQL noop & sql_info verification (#70)
    let (state, results, _) = run_recipe_with_rewrites(
        "cookbook/recipes/06_multi_protocol/09_arrow_flight_olap.yaml",
        &rewrites,
    )
    .await;
    assert_all_steps_succeeded("06_multi_protocol/09_arrow_flight_olap", &state, &results);
    assert_eq!(results.len(), 2, "expected 2 steps in recipe 6.9");

    // 6.10 Azure Cosmos DB NoSQL CRUD, patch_item, query_items, transactional_batch (noop) (#68)
    let (state, results, _) = run_recipe_with_rewrites(
        "cookbook/recipes/06_multi_protocol/10_cosmos_nosql_crud_and_query.yaml",
        &rewrites,
    )
    .await;
    assert_all_steps_succeeded(
        "06_multi_protocol/10_cosmos_nosql_crud_and_query",
        &state,
        &results,
    );
    assert_eq!(results.len(), 6, "expected 6 steps in recipe 6.10");

    // 6.11 Azure Cosmos DB NoSQL JSON file feed + faker synthetic generator (noop) (#68)
    let (state, results, _) = run_recipe_with_rewrites(
        "cookbook/recipes/06_multi_protocol/11_cosmos_nosql_file_feed_and_faker.yaml",
        &rewrites,
    )
    .await;
    assert_all_steps_succeeded(
        "06_multi_protocol/11_cosmos_nosql_file_feed_and_faker",
        &state,
        &results,
    );
    assert_eq!(results.len(), 3, "expected 3 iterations in recipe 6.11");

    // 6.12 Apache Solr /select queries, facets, cursorMark, ping (noop) (#69)
    let (state, results, _) = run_recipe_with_rewrites(
        "cookbook/recipes/06_multi_protocol/12_solr_search_and_facets.yaml",
        &rewrites,
    )
    .await;
    assert_all_steps_succeeded(
        "06_multi_protocol/12_solr_search_and_facets",
        &state,
        &results,
    );
    assert_eq!(results.len(), 3, "expected 3 steps in recipe 6.12");

    // 6.13 Apache Solr JSON file feed + faker + atomic_update + XML delete (noop) (#69)
    let (state, results, _) = run_recipe_with_rewrites(
        "cookbook/recipes/06_multi_protocol/13_solr_writes_atomic_and_feed.yaml",
        &rewrites,
    )
    .await;
    assert_all_steps_succeeded(
        "06_multi_protocol/13_solr_writes_atomic_and_feed",
        &state,
        &results,
    );
    assert_eq!(
        results.len(),
        9,
        "expected 3 iterations x 3 steps in recipe 6.13"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cookbook_chapter_06_protocol_guardrails() {
    let (grpcbin_base, grpcbin_handle) = spawn_grpcbin_test_server().await;
    let proto_path = repo_root().join("cookbook/proto/grpcbin.proto");
    let proto_str = proto_path.to_str().unwrap();

    // 1. LDAP write operation missing required DN fails loudly
    let ldap_write_yaml = r#"
test: cookbook.multi.ldap_write_missing_dn
config:
  mode: realtime
  virtual_users: 1
  ldap:
    endpoint: "ldap://localhost:10389"
scenario:
  - name: attempt_ldap_add
    protocol: ldap
    ldap:
      operation: add
      entry:
        cn: "Missing DN"
"#;
    let plan = TestPlan::from_yaml_str(ldap_write_yaml).unwrap();
    let exec = Compiler::compile(&plan).unwrap();
    let run_id = exec.run_id.clone();
    let (store, _tmp) = make_temp_store();
    store
        .store_run(&run_id, &serde_json::to_string(&exec).unwrap())
        .unwrap();
    RunManager::new(exec, store.clone())
        .execute()
        .await
        .unwrap();
    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    assert!(matches!(state, RunState::Failed(_)));
    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert!(matches!(
        &results[0].status,
        StepStatus::Failed(msg) if msg.contains("requires 'ldap.dn'")
    ));

    // 2. Unhandled gRPC NotFound (code 5) fails by default when expected_status is omitted
    let grpc_unhandled_yaml = format!(
        r#"
test: cookbook.multi.grpc_unhandled_not_found
config:
  mode: realtime
  virtual_users: 1
  grpc:
    endpoint: "{grpcbin_base}"
    proto: "{proto_str}"
scenario:
  - name: unhandled_err
    protocol: grpc
    service: grpcbin.GRPCBin/SpecificError
    message:
      code: 5
      reason: "missing"
"#
    );
    let plan2 = TestPlan::from_yaml_str(&grpc_unhandled_yaml).unwrap();
    let exec2 = Compiler::compile(&plan2).unwrap();
    let run_id2 = exec2.run_id.clone();
    let (store2, _tmp2) = make_temp_store();
    store2
        .store_run(&run_id2, &serde_json::to_string(&exec2).unwrap())
        .unwrap();
    RunManager::new(exec2, store2.clone())
        .execute()
        .await
        .unwrap();
    let results2: Vec<StepResult> = store2
        .get_run_results(&run_id2)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert!(matches!(
        &results2[0].status,
        StepStatus::Failed(msg) if msg.contains("gRPC Error 5")
    ));

    // 3. grpc.server_streaming targeting a unary RPC fails loudly
    let stream_mismatch_yaml = format!(
        r#"
test: cookbook.multi.grpc_streaming_mismatch
config:
  mode: realtime
  virtual_users: 1
  grpc:
    endpoint: "{grpcbin_base}"
    proto: "{proto_str}"
scenario:
  - name: unary_marked_as_stream
    protocol: grpc.server_streaming
    service: grpcbin.GRPCBin/DummyUnary
    message:
      f_string: "hi"
"#
    );
    let plan3 = TestPlan::from_yaml_str(&stream_mismatch_yaml).unwrap();
    let exec3 = Compiler::compile(&plan3).unwrap();
    let run_id3 = exec3.run_id.clone();
    let (store3, _tmp3) = make_temp_store();
    store3
        .store_run(&run_id3, &serde_json::to_string(&exec3).unwrap())
        .unwrap();
    RunManager::new(exec3, store3.clone())
        .execute()
        .await
        .unwrap();
    let results3: Vec<StepResult> = store3
        .get_run_results(&run_id3)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert!(matches!(
        &results3[0].status,
        StepStatus::Failed(msg) if msg.contains("is not a server-streaming RPC")
    ));

    // 4. Kafka step missing endpoint fails cleanly before any network call
    let kafka_missing_endpoint_yaml = r#"
test: cookbook.multi.kafka_missing_endpoint
config:
  mode: realtime
  virtual_users: 1
scenario:
  - name: missing_endpoint
    protocol: kafka
    topic: "cookbook.orders.events"
    body:
      hello: world
"#;
    let plan4 = TestPlan::from_yaml_str(kafka_missing_endpoint_yaml).unwrap();
    let exec4 = Compiler::compile(&plan4).unwrap();
    let run_id4 = exec4.run_id.clone();
    let (store4, _tmp4) = make_temp_store();
    store4
        .store_run(&run_id4, &serde_json::to_string(&exec4).unwrap())
        .unwrap();
    RunManager::new(exec4, store4.clone())
        .execute()
        .await
        .unwrap();
    let results4: Vec<StepResult> = store4
        .get_run_results(&run_id4)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert!(matches!(
        &results4[0].status,
        StepStatus::Failed(msg) if msg.contains("Kafka protocol requires an endpoint")
    ));

    grpcbin_handle.abort();
}

#[tokio::test]
async fn cookbook_chapter_07_recipes_execute_and_assert() {
    let (httpbin_base, server_handle) = spawn_httpbin_test_server();

    // Recipe 01: Linear ramp_up + steady-state duration + jittered delay + failures_only traces
    let (state, results, summary) = run_recipe_with_summary(
        "cookbook/recipes/07_load_metrics_sla/01_linear_ramp_up_and_duration_pacing.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_eq!(state, RunState::Completed);
    assert!(
        results.is_empty(),
        "failures_only should persist zero passing step rows"
    );
    assert_eq!(
        summary.vu_stats.len(),
        6,
        "Expected all 6 linear-ramped VUs"
    );
    assert!(summary.passed_steps >= 6);

    // Recipe 02: Step wave ramp_up (3 waves across 6 VUs) + uniform latency + wave metric
    let (state, results, summary) = run_recipe_with_summary(
        "cookbook/recipes/07_load_metrics_sla/02_step_wave_ramp_up_load.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    assert!(
        results.is_empty(),
        "failures_only should persist zero passing step rows"
    );
    assert_eq!(summary.vu_stats.len(), 6);
    assert!(summary.passed_steps >= 6);
    let wave_metric = summary
        .custom_metrics
        .iter()
        .find(|m| m.name == "wave_request_ok")
        .expect("Expected wave_request_ok metric in RunSummary");
    assert!(wave_metric.count >= 6);

    // Recipe 03: Normal distribution bell-curve ramp_up (8 VUs) + trace_mode: off
    let (state, results, summary) = run_recipe_with_summary(
        "cookbook/recipes/07_load_metrics_sla/03_normal_distribution_bell_curve_ramp_up.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    assert!(
        results.is_empty(),
        "trace_mode: off should persist zero step rows"
    );
    assert_eq!(summary.vu_stats.len(), 8);
    assert!(summary.passed_steps >= 8);
    let norm_metric = summary
        .custom_metrics
        .iter()
        .find(|m| m.name == "bell_curve_ok")
        .expect("Expected bell_curve_ok metric in RunSummary");
    assert!(norm_metric.count >= 8);

    // Recipe 04: Numeric vs boolean custom metrics + all suffixes verified by business_rules
    let (state, results, _) = run_recipe(
        "cookbook/recipes/07_load_metrics_sla/04_numeric_and_boolean_custom_metrics.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "07_load_metrics_sla/04_numeric_and_boolean_custom_metrics",
        &state,
        &results,
    );
    let rev_sum: f64 = results
        .iter()
        .filter_map(|r| r.tracked_metric.as_ref())
        .filter(|m| m.name == "order_revenue")
        .map(|m| m.value)
        .sum();
    assert!(
        (rev_sum - 2258.46).abs() < 0.01,
        "Expected 2258.46 revenue sum, got {rev_sum}"
    );
    let hv_vals: Vec<f64> = results
        .iter()
        .filter_map(|r| r.tracked_metric.as_ref())
        .filter(|m| m.name == "high_value_order")
        .map(|m| m.value)
        .collect();
    assert_eq!(hv_vals.len(), 4);
    assert_eq!(hv_vals.iter().filter(|&&v| v == 1.0).count(), 3);

    // Recipe 05: Multi-dimensional by_dimension metric breakdowns
    let (state, results, _) = run_recipe(
        "cookbook/recipes/07_load_metrics_sla/05_dimensional_metrics_multi_tag_breakdown.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "07_load_metrics_sla/05_dimensional_metrics_multi_tag_breakdown",
        &state,
        &results,
    );
    let dim_steps: Vec<_> = results
        .iter()
        .filter_map(|r| r.tracked_metric.as_ref())
        .filter(|m| m.name == "checkout_value")
        .collect();
    assert_eq!(dim_steps.len(), 5);
    assert!(dim_steps.iter().all(|m| {
        m.dimensions.contains_key("region")
            && m.dimensions.contains_key("tier")
            && m.dimensions.contains_key("sku")
    }));

    // Recipe 06: All 3 business rule expression styles
    let (state, results, _) = run_recipe(
        "cookbook/recipes/07_load_metrics_sla/06_computed_formula_and_boolean_sla_gates.yaml",
        None,
    )
    .await;
    assert_all_steps_succeeded(
        "07_load_metrics_sla/06_computed_formula_and_boolean_sla_gates",
        &state,
        &results,
    );
    assert_eq!(results.len(), 4);

    // Recipe 07: Recovered failures vs unrecovered_failures + failures_only trace retention
    let (state, results, summary) = run_recipe_with_summary(
        "cookbook/recipes/07_load_metrics_sla/07_recovered_failure_vs_unrecovered_sla_budget.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    let failed_attempts: Vec<&StepResult> = results
        .iter()
        .filter(|r| {
            r.step_name == "transient_checkout_retry" && matches!(r.status, StepStatus::Failed(_))
        })
        .collect();
    assert_eq!(failed_attempts.len(), 4);
    assert!(
        failed_attempts.iter().all(|r| r.request.is_some()),
        "failures_only should retain request traces for failed retry attempt 1"
    );
    assert!(
        results
            .iter()
            .all(|r| matches!(r.status, StepStatus::Failed(_))),
        "failures_only should persist zero passing retry attempt 2 rows"
    );
    assert_eq!(summary.failed_steps, 4);
    assert_eq!(summary.passed_steps, 8);
    assert_eq!(summary.unrecovered_failures, 0);

    // Recipe 08: Production stepped load + normal chaos + multi-gate SLA
    let (state, results, summary) = run_recipe_with_summary(
        "cookbook/recipes/07_load_metrics_sla/08_production_load_profile_with_multi_sla_gate.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(summary.vu_stats.len(), 6);
    assert!(
        results
            .iter()
            .all(|r| matches!(r.status, StepStatus::Failed(_))),
        "failures_only should persist zero passing step rows"
    );
    let order_sla = summary
        .custom_metrics
        .iter()
        .find(|m| m.name == "order_sla_ok")
        .expect("Expected order_sla_ok metric in RunSummary");
    assert!(order_sla.count >= 6 && order_sla.rate == Some(1.0));

    // Recipe 09: Fixed iterations per VU + moving-window system circuit_breaker + business 404 tolerance
    let (state, _results, summary) = run_recipe_with_summary(
        "cookbook/recipes/07_load_metrics_sla/09_fixed_iterations_and_system_circuit_breaker.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(summary.passed_steps, 6);
    assert_eq!(summary.unrecovered_failures, 0);
    assert_eq!(summary.vu_stats.len(), 2);
    let probe_sla = summary
        .custom_metrics
        .iter()
        .find(|m| m.name == "catalog_probe_ok")
        .expect("Expected catalog_probe_ok metric in RunSummary");
    assert_eq!(probe_sla.count, 6);
    assert_eq!(probe_sla.rate, Some(1.0));

    let (state, results, summary) = run_recipe_with_summary(
        "cookbook/recipes/07_load_metrics_sla/10_run_metadata_and_think_time.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(summary.total_steps, 8);
    for result in results.iter().filter(|r| r.step_name == "submit_order") {
        let body = result.request.as_ref().unwrap().body.as_ref().unwrap();
        assert_eq!(body["vu_id"], serde_json::json!(result.vu_id));
        assert_eq!(body["iteration"], serde_json::json!(result.iteration));
        assert_eq!(body["environment"], "staging");
    }

    // Recipe 11: Closed-loop adaptive load breakpoint finder (offline mock)
    let (state, _results, summary) = run_recipe_with_summary(
        "cookbook/recipes/07_load_metrics_sla/11_adaptive_load_breakpoint_finder.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    let adaptive = summary
        .adaptive_load
        .expect("Expected adaptive_load summary on Recipe 7.11");
    assert_eq!(adaptive.strategy, "breakpoint");
    assert!(
        !adaptive.timeline.is_empty(),
        "Expected at least one adaptive evaluation tick"
    );

    server_handle.stop(true).await;
}

#[tokio::test]
async fn cookbook_chapter_07_load_and_sla_guardrails() {
    // 1. Compile guardrail: timeout < ramp_up + duration rejected
    let bad_timeout_yaml = r#"
test: cookbook.load.bad_timeout_bounds
config:
  mode: realtime
  virtual_users: 4
  ramp_up: 3s
  duration: 5s
  timeout: 4s
scenario:
  - name: step1
    protocol: script
    script: |
      context.ok = "true";
"#;
    let plan1 = TestPlan::from_yaml_str(bad_timeout_yaml).unwrap();
    let err1 = Compiler::compile(&plan1).unwrap_err().to_string();
    assert!(
        err1.contains("must be >= ramp_up + duration"),
        "Expected timeout bounds error, got: {err1}"
    );

    // 2. Compile guardrail: unknown ramp_up.strategy rejected
    let bad_strategy_yaml = r#"
test: cookbook.load.bad_ramp_strategy
config:
  mode: realtime
  virtual_users: 4
  ramp_up:
    strategy: exponential
    duration: 2s
scenario:
  - name: step1
    protocol: script
    script: |
      context.ok = "true";
"#;
    let plan2 = TestPlan::from_yaml_str(bad_strategy_yaml).unwrap();
    let err2 = Compiler::compile(&plan2).unwrap_err().to_string();
    assert!(
        err2.contains("Invalid ramp_up.strategy"),
        "Expected ramp_up.strategy error, got: {err2}"
    );

    // 3. Compile guardrail: invalid business_rules operator & operator-without-threshold rejected
    let bad_op_yaml = r#"
test: cookbook.load.bad_rule_operator
config:
  mode: realtime
  virtual_users: 1
scenario:
  - name: step1
    protocol: script
    script: |
      context.ok = "true";
validation:
  business_rules:
    - name: bad_op
      operator: "~="
      threshold: 1.0
      actual: "metrics.passed_steps"
"#;
    let plan3 = TestPlan::from_yaml_str(bad_op_yaml).unwrap();
    assert!(Compiler::compile(&plan3).is_err());

    let op_no_thresh_yaml = r#"
test: cookbook.load.op_without_threshold
config:
  mode: realtime
  virtual_users: 1
scenario:
  - name: step1
    protocol: script
    script: |
      context.ok = "true";
validation:
  business_rules:
    - name: missing_thresh
      operator: ">="
      actual: "metrics.passed_steps"
"#;
    let plan4 = TestPlan::from_yaml_str(op_no_thresh_yaml).unwrap();
    assert!(Compiler::compile(&plan4).is_err());

    // 3b. Compile guardrails: adaptive mutual exclusion with ramp_up & missing SLO
    let adaptive_ramp_yaml = r#"
test: cookbook.load.adaptive_with_ramp
config:
  virtual_users: 10
  ramp_up: 2s
  adaptive:
    slo:
      max_p99_ms: 200.0
scenario:
  - name: step1
    protocol: script
    script: |
      context.ok = "true";
"#;
    let err_ar = Compiler::compile(&TestPlan::from_yaml_str(adaptive_ramp_yaml).unwrap())
        .unwrap_err()
        .to_string();
    assert!(err_ar.contains("mutually exclusive"), "{err_ar}");

    let adaptive_no_slo_yaml = r#"
test: cookbook.load.adaptive_no_slo
config:
  virtual_users: 10
  adaptive:
    slo:
      max_client_cpu: 0.85
scenario:
  - name: step1
    protocol: script
    script: |
      context.ok = "true";
"#;
    let err_ns = Compiler::compile(&TestPlan::from_yaml_str(adaptive_no_slo_yaml).unwrap())
        .unwrap_err()
        .to_string();
    assert!(err_ns.contains("max_p99_ms"), "{err_ns}");

    // 4. Runtime guardrail: SLA breach fails run even when every individual step passed
    let sla_breach_yaml = r#"
test: cookbook.load.runtime_sla_breach
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 2
  timeout: 10s
scenario:
  - name: ok_step
    protocol: http
    endpoint: https://example.internal/ping
    method: GET
    mock:
      response:
        status: 200
        body:
          amount: 50
    validate:
      - response.status == 200
    track_metric:
      name: revenue
      value: "json.amount"
validation:
  business_rules:
    - name: impossible_revenue_target
      operator: ">="
      threshold: 999999.0
      actual: "metrics.revenue_sum"
"#;
    let plan5 = TestPlan::from_yaml_str(sla_breach_yaml).unwrap();
    let exec5 = Compiler::compile(&plan5).unwrap();
    let run_id5 = exec5.run_id.clone();
    let (store5, _tmp5) = make_temp_store();
    store5
        .store_run(&run_id5, &serde_json::to_string(&exec5).unwrap())
        .unwrap();
    RunManager::new(exec5, store5.clone())
        .execute()
        .await
        .unwrap();
    let state5: RunState =
        serde_json::from_str(&store5.get_run_state(&run_id5).unwrap().unwrap()).unwrap();
    assert!(
        matches!(&state5, RunState::Failed(msg) if msg.contains("Business rule 'impossible_revenue_target' failed")),
        "Expected runtime SLA breach failure, got: {state5:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cookbook_chapter_08_recipes_and_module_contracts() {
    let (httpbin_base, httpbin_handle) = spawn_httpbin_test_server();
    let (grpcbin_base, grpcbin_handle) = spawn_grpcbin_test_server().await;

    // Recipe 01: YAML anchors & merge keys (headers + retry)
    let (state, results, _) = run_recipe(
        "cookbook/recipes/08_modularity_composition/01_yaml_anchors_and_merge_keys.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "08_modularity_composition/01_yaml_anchors_and_merge_keys",
        &state,
        &results,
    );
    assert_eq!(
        results[0]
            .request
            .as_ref()
            .unwrap()
            .headers
            .get("X-Tenant")
            .map(String::as_str),
        Some("acme-prod")
    );
    assert_eq!(
        results[0]
            .request
            .as_ref()
            .unwrap()
            .headers
            .get("X-Step")
            .map(String::as_str),
        Some("create")
    );
    assert_eq!(
        results[1]
            .request
            .as_ref()
            .unwrap()
            .headers
            .get("X-Step")
            .map(String::as_str),
        Some("confirm")
    );
    assert_eq!(
        results[1].context_after.get("confirmed_order_id"),
        results[0].context_after.get("created_order_id")
    );

    // Recipe 02: Reusable step templates stamped cleanly across 3 stages
    let (state, results, _) = run_recipe(
        "cookbook/recipes/08_modularity_composition/02_reusable_step_templates_and_overrides.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "08_modularity_composition/02_reusable_step_templates_and_overrides",
        &state,
        &results,
    );
    assert_eq!(results.len(), 3);
    assert_eq!(
        results[2]
            .context_after
            .get("final_stage")
            .map(String::as_str),
        Some("ARCHIVED")
    );

    // Recipe 03: Shared JSON config + metadata + x-governance extensions
    let (state, results, _) = run_recipe(
        "cookbook/recipes/08_modularity_composition/03_shared_config_data_source_and_metadata.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "08_modularity_composition/03_shared_config_data_source_and_metadata",
        &state,
        &results,
    );
    assert_eq!(
        results[0]
            .context_after
            .get("echo_tenant")
            .map(String::as_str),
        Some("tenant-prod-01")
    );

    // Recipe 04: Composable config.grpc + config.ldap defaults + x-profiles anchors
    let (state, results, _) = run_recipe_with_rewrites(
        "cookbook/recipes/08_modularity_composition/04_composable_protocol_defaults_and_profiles.yaml",
        &[("http://localhost:9000", grpcbin_base.as_str())],
    )
    .await;
    assert_all_steps_succeeded(
        "08_modularity_composition/04_composable_protocol_defaults_and_profiles",
        &state,
        &results,
    );
    assert_eq!(
        results[1]
            .context_after
            .get("grpc_echo_str")
            .map(String::as_str),
        Some("composed-grpc-ok")
    );
    assert_eq!(
        results[2].context_after.get("grpc_err").map(String::as_str),
        Some("NotFound")
    );

    // Recipe 05: Rhai helper library + data_sources + anchored loop template
    let (state, results, _) = run_recipe(
        "cookbook/recipes/08_modularity_composition/05_rhai_helper_library_and_data_driven_subflows.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_all_steps_succeeded(
        "08_modularity_composition/05_rhai_helper_library_and_data_driven_subflows",
        &state,
        &results,
    );
    let summary = results
        .iter()
        .find(|r| r.step_name == "summarize_subflow_batch")
        .unwrap();
    assert_eq!(
        summary
            .context_after
            .get("subflow_summary_ok")
            .map(String::as_str),
        Some("true")
    );

    // Verify standalone ModuleDefinition fixture parses cleanly under strict schema
    let mod_yaml =
        std::fs::read_to_string(repo_root().join("cookbook/modules/auth_flow.yaml")).unwrap();
    let mod_def = atlasuri::dsl::dsl_parser::ModuleDefinition::from_yaml_str(&mod_yaml).unwrap();
    assert_eq!(mod_def.module, "auth_flow");
    assert_eq!(mod_def.inputs.as_ref().unwrap().len(), 2);
    assert_eq!(mod_def.outputs.as_ref().unwrap().len(), 2);

    // Verify imports/use_module/extends/base parse cleanly as DSL schema contracts (planned runtime expansion)
    let schema_contract_yaml = r#"
test: cookbook.mod.schema_contract_future
imports:
  - cookbook/modules/auth_flow.yaml
extends: base
base: base_profile.yaml
scenario:
  - name: invoke_subflow
    use_module: auth_flow
    with:
      username: alice
      tenant_id: t-1
    outputs_to: auth_ctx
"#;
    let contract_plan = TestPlan::from_yaml_str(schema_contract_yaml).unwrap();
    assert_eq!(contract_plan.extends.as_deref(), Some("base"));
    assert_eq!(
        contract_plan.scenario[0].use_module.as_deref(),
        Some("auth_flow")
    );

    grpcbin_handle.abort();
    httpbin_handle.stop(true).await;
}

#[tokio::test]
async fn cookbook_chapter_09_guardrails_and_negative_fixtures() {
    let (httpbin_base, server_handle) = spawn_httpbin_test_server();

    // Part A: 5 intentional negative compile/schema fixtures under cookbook/negative_fixtures/
    let neg_dir = repo_root().join("cookbook/negative_fixtures");
    let raw1 =
        std::fs::read_to_string(neg_dir.join("01_unknown_key_typo_suggestion.yaml")).unwrap();
    let err1 = TestPlan::from_yaml_str(&raw1).unwrap_err().to_string();
    assert!(
        err1.contains("did you mean 'protocol'?"),
        "Unexpected 9.1 err: {err1}"
    );

    let raw2 =
        std::fs::read_to_string(neg_dir.join("02_timeout_less_than_ramp_plus_duration.yaml"))
            .unwrap();
    let p2 = TestPlan::from_yaml_str(&raw2).unwrap();
    let err2 = Compiler::compile(&p2).unwrap_err().to_string();
    assert!(
        err2.contains("must be >= ramp_up + duration"),
        "Unexpected 9.2 err: {err2}"
    );

    let raw3 =
        std::fs::read_to_string(neg_dir.join("03_poll_interval_below_100ms_floor.yaml")).unwrap();
    let p3 = TestPlan::from_yaml_str(&raw3).unwrap();
    let err3 = Compiler::compile(&p3).unwrap_err().to_string();
    assert!(err3.contains("100ms"), "Unexpected 9.3 err: {err3}");

    let raw4 = std::fs::read_to_string(neg_dir.join("04_invalid_validate_regex.yaml")).unwrap();
    let p4 = TestPlan::from_yaml_str(&raw4).unwrap();
    assert!(
        Compiler::compile(&p4).is_err(),
        "Expected regex syntax error for 9.4"
    );

    let raw5 = std::fs::read_to_string(neg_dir.join("05_dangling_on_failure_target.yaml")).unwrap();
    let p5 = TestPlan::from_yaml_str(&raw5).unwrap();
    let err5 = Compiler::compile(&p5).unwrap_err().to_string();
    assert!(
        err5.contains("references unknown on_failure target"),
        "Unexpected 9.5 err: {err5}"
    );

    let bad_mod_yaml = "module: bad_mod\nunknown_mod_field: true\nscenario: []\n";
    assert!(atlasuri::dsl::dsl_parser::ModuleDefinition::from_yaml_str(bad_mod_yaml).is_err());

    // Part B: 5 runnable runtime-guardrail recipes under cookbook/recipes/09_negative_guardrails/
    // 1. Strict unresolved variable aborts on attempt 1 (zero retries) -> on_failure
    let (state, results, _) = run_recipe(
        "cookbook/recipes/09_negative_guardrails/01_strict_unresolved_var_pre_dispatch_abort.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_eq!(state, RunState::Completed);
    let blocked: Vec<_> = results
        .iter()
        .filter(|r| r.step_name == "blocked_before_wire")
        .collect();
    assert_eq!(
        blocked.len(),
        1,
        "strict pre-dispatch abort must bypass retries"
    );
    assert!(
        matches!(blocked[0].status, StepStatus::Failed(ref m) if m.contains("Unresolved variable"))
    );
    assert_eq!(
        results
            .last()
            .unwrap()
            .context_after
            .get("strict_guard_ok")
            .map(String::as_str),
        Some("true")
    );

    // 2. Step timeout (150ms) cancels slow call cleanly and recovers via on_failure
    let (state, results, _) = run_recipe(
        "cookbook/recipes/09_negative_guardrails/02_step_timeout_vs_run_timeout_recovery.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_eq!(state, RunState::Completed);
    let slow = results
        .iter()
        .find(|r| r.step_name == "slow_endpoint_cancelled")
        .unwrap();
    assert!(matches!(slow.status, StepStatus::Failed(_)));
    let rec = results
        .iter()
        .find(|r| r.step_name == "handle_step_timeout")
        .unwrap();
    assert_eq!(
        rec.context_after
            .get("step_timeout_recovered")
            .map(String::as_str),
        Some("true")
    );

    // 3. Rhai sandbox 100k ops cap terminates runaway loop and recovers cleanly
    let (state, results, _) = run_recipe(
        "cookbook/recipes/09_negative_guardrails/03_rhai_sandbox_ops_cap_recovery.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    assert!(matches!(
        results
            .iter()
            .find(|r| r.step_name == "runaway_script")
            .unwrap()
            .status,
        StepStatus::Failed(_)
    ));
    assert_eq!(
        results
            .iter()
            .find(|r| r.step_name == "record_sandbox_guard")
            .unwrap()
            .context_after
            .get("sandbox_guard_ok")
            .map(String::as_str),
        Some("true")
    );

    // 4. Default non-2xx fails vs explicit expected_status: [422] passes
    let (state, results, _) = run_recipe(
        "cookbook/recipes/09_negative_guardrails/04_non_2xx_default_failure_vs_expected_status.yaml",
        Some(&httpbin_base),
    )
    .await;
    assert_eq!(state, RunState::Completed);
    assert!(matches!(
        results
            .iter()
            .find(|r| r.step_name == "unexpected_422_fails_by_default")
            .unwrap()
            .status,
        StepStatus::Failed(_)
    ));
    let ok422 = results
        .iter()
        .find(|r| r.step_name == "expected_422_succeeds")
        .unwrap();
    assert_eq!(ok422.status, StepStatus::Success);
    assert_eq!(
        ok422
            .context_after
            .get("recovered_422_status")
            .map(String::as_str),
        Some("422")
    );

    // 5. Mock sequence exhaustion (on_exhausted: error) aborts loop on call 3 and recovers
    let (state, results, _) = run_recipe(
        "cookbook/recipes/09_negative_guardrails/05_mock_exhausted_error_guardrail.yaml",
        None,
    )
    .await;
    assert_eq!(state, RunState::Completed);
    let exh = results
        .iter()
        .find(|r| r.step_name == "record_exhaustion_guard")
        .unwrap();
    assert_eq!(
        exh.context_after
            .get("exhaustion_guard_ok")
            .map(String::as_str),
        Some("true")
    );

    // 6. Non-retryable ConnectorError (config + business script) fails fast on attempt 1
    let ff_start = std::time::Instant::now();
    let (state, results, _) = run_recipe(
        "cookbook/recipes/09_negative_guardrails/06_non_retryable_config_and_script_fast_fail.yaml",
        None,
    )
    .await;
    assert!(
        ff_start.elapsed() < std::time::Duration::from_millis(450),
        "non-retryable config and script errors must fail fast without sleeping"
    );
    assert_eq!(state, RunState::Completed);
    let bad_method: Vec<_> = results
        .iter()
        .filter(|r| r.step_name == "invalid_http_method_fast_fail")
        .collect();
    assert_eq!(bad_method.len(), 1);
    assert_eq!(bad_method[0].retry_attempt, 1);
    assert_eq!(bad_method[0].failure_class.as_deref(), Some("business"));
    assert_eq!(bad_method[0].error_kind.as_deref(), Some("config"));

    let script_err: Vec<_> = results
        .iter()
        .filter(|r| r.step_name == "script_error_fast_fail")
        .collect();
    assert_eq!(script_err.len(), 1);
    assert_eq!(script_err[0].retry_attempt, 1);
    assert_eq!(script_err[0].failure_class.as_deref(), Some("business"));
    assert_eq!(script_err[0].error_kind.as_deref(), Some("business"));

    let ff_guard = results
        .iter()
        .find(|r| r.step_name == "record_fast_fail_guard")
        .unwrap();
    assert_eq!(
        ff_guard
            .context_after
            .get("fast_fail_guard_ok")
            .map(String::as_str),
        Some("true")
    );

    // Contrast: hard config.timeout (150ms) terminates the run with RunState::Failed
    let hard_timeout_yaml = format!(
        r#"
test: cookbook.guard.hard_run_timeout
config:
  mode: realtime
  virtual_users: 1
  timeout: 150ms
scenario:
  - name: hit_hard_ceiling
    protocol: http
    endpoint: {httpbin_base}/delay/2
    method: GET
    on_failure: never_runs
  - name: never_runs
    protocol: script
    script: |
      context.should_not = "run";
"#
    );
    let plan_ht = TestPlan::from_yaml_str(&hard_timeout_yaml).unwrap();
    let exec_ht = Compiler::compile(&plan_ht).unwrap();
    let run_id_ht = exec_ht.run_id.clone();
    let (store_ht, _tmp_ht) = make_temp_store();
    store_ht
        .store_run(&run_id_ht, &serde_json::to_string(&exec_ht).unwrap())
        .unwrap();
    RunManager::new(exec_ht, store_ht.clone())
        .execute()
        .await
        .unwrap();
    let state_ht: RunState =
        serde_json::from_str(&store_ht.get_run_state(&run_id_ht).unwrap().unwrap()).unwrap();
    assert!(
        matches!(state_ht, RunState::Failed(_)),
        "Expected RunState::Failed on hard config.timeout, got {state_ht:?}"
    );

    server_handle.stop(true).await;
}

#[tokio::test]
async fn cookbook_chapter_10_profiles_recipes_execute_and_assert() {
    use atlasuri::profiles::{
        AuthProfile, ConnectionProfile, ConnectionProtocol, HttpCookieMode, OAuth2AuthMethod,
        PoolConfig, ProfileRegistry, SledProfileStore,
    };
    use std::collections::HashSet;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let basic_hits = Arc::new(AtomicUsize::new(0));
    let post_hits = Arc::new(AtomicUsize::new(0));
    let custom_hits = Arc::new(AtomicUsize::new(0));
    let expired_seen = Arc::new(Mutex::new(HashSet::<String>::new()));
    let session_seq = Arc::new(AtomicUsize::new(0));
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak_in_flight = Arc::new(AtomicUsize::new(0));

    let basic_hits_srv = Arc::clone(&basic_hits);
    let post_hits_srv = Arc::clone(&post_hits);
    let custom_hits_srv = Arc::clone(&custom_hits);
    let expired_seen_srv = Arc::clone(&expired_seen);
    let session_seq_srv = Arc::clone(&session_seq);
    let in_flight_srv = Arc::clone(&in_flight);
    let peak_srv = Arc::clone(&peak_in_flight);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        let basic_c = Arc::clone(&basic_hits_srv);
        let post_c = Arc::clone(&post_hits_srv);
        let custom_c = Arc::clone(&custom_hits_srv);
        let exp_c = Arc::clone(&expired_seen_srv);
        let seq_c = Arc::clone(&session_seq_srv);
        let cur_c = Arc::clone(&in_flight_srv);
        let max_c = Arc::clone(&peak_srv);
        App::new()
            .route(
                "/oauth/token",
                web::post().to(move |req: HttpRequest| {
                    let b = Arc::clone(&basic_c);
                    let p = Arc::clone(&post_c);
                    async move {
                        let auth_hdr = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if auth_hdr.starts_with("Basic ") {
                            let n = b.fetch_add(1, Ordering::SeqCst) + 1;
                            HttpResponse::Ok().json(json!({
                                "access_token": format!("tok-basic-{n}"),
                                "expires_in": 3600
                            }))
                        } else {
                            let n = p.fetch_add(1, Ordering::SeqCst) + 1;
                            HttpResponse::Ok().json(json!({
                                "access_token": format!("tok-post-{n}"),
                                "expires_in": 3600
                            }))
                        }
                    }
                }),
            )
            .route(
                "/custom/login",
                web::post().to(move |body: web::Bytes| {
                    let c = Arc::clone(&custom_c);
                    async move {
                        let parsed: Value = serde_json::from_slice(&body).unwrap_or_default();
                        if parsed.get("apiKey").and_then(Value::as_str) == Some("custom-key-123") {
                            let n = c.fetch_add(1, Ordering::SeqCst) + 1;
                            HttpResponse::Ok().json(json!({
                                "data": { "jwt": format!("custom-jwt-{n}"), "ttl": 600 }
                            }))
                        } else {
                            HttpResponse::Unauthorized().finish()
                        }
                    }
                }),
            )
            .route(
                "/v1/orders",
                web::get().to(|req: HttpRequest| async move {
                    let headers = extract_headers_map(&req);
                    HttpResponse::Ok().json(json!({
                        "env": "dev",
                        "headers": headers
                    }))
                }),
            )
            .route(
                "/dev/v1/orders",
                web::route()
                    .guard(
                        actix_web::guard::Any(actix_web::guard::Get()).or(actix_web::guard::Head()),
                    )
                    .to(|req: HttpRequest| async move {
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if auth.starts_with("Bearer tok-basic-") {
                            HttpResponse::Ok().json(json!({ "env": "dev", "auth_mode": "basic" }))
                        } else {
                            HttpResponse::Unauthorized().finish()
                        }
                    }),
            )
            .route(
                "/stage/v1/orders",
                web::get().to(|req: HttpRequest| async move {
                    let auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if auth.starts_with("Bearer tok-post-") {
                        HttpResponse::Ok().json(json!({ "env": "stage", "auth_mode": "post" }))
                    } else {
                        HttpResponse::Unauthorized().finish()
                    }
                }),
            )
            .route(
                "/v1/audit",
                web::post().to(|req: HttpRequest| async move {
                    let api_key = req
                        .headers()
                        .get("x-api-key")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if api_key == "super-admin-key" {
                        HttpResponse::Ok().json(json!({ "recorded": true }))
                    } else {
                        HttpResponse::Unauthorized().finish()
                    }
                }),
            )
            .route(
                "/custom/v1/profile",
                web::get().to(|req: HttpRequest| async move {
                    let auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if auth == "Bearer custom-jwt-1" {
                        HttpResponse::Ok().json(json!({ "profile": "verified" }))
                    } else {
                        HttpResponse::Unauthorized().finish()
                    }
                }),
            )
            .route(
                "/dev/v1/expire-once",
                web::get().to(move |req: HttpRequest| {
                    let exp = Arc::clone(&exp_c);
                    async move {
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        if !auth.starts_with("Bearer ") {
                            return HttpResponse::Unauthorized().finish();
                        }
                        let mut guard = exp.lock().unwrap();
                        if guard.is_empty() {
                            guard.insert(auth);
                            return HttpResponse::Unauthorized().finish();
                        }
                        HttpResponse::Ok().json(json!({ "refreshed": true, "ok": true }))
                    }
                }),
            )
            .route(
                "/v1/admin",
                web::route()
                    .guard(
                        actix_web::guard::Any(actix_web::guard::Get()).or(actix_web::guard::Head()),
                    )
                    .to(|req: HttpRequest| async move {
                        let api_key = req
                            .headers()
                            .get("x-api-key")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if api_key == "super-admin-key" {
                            HttpResponse::Ok().json(json!({ "admin": true }))
                        } else {
                            HttpResponse::Unauthorized().finish()
                        }
                    }),
            )
            .route(
                "/session/login",
                web::post().to(move || {
                    let s = Arc::clone(&seq_c);
                    let cur = Arc::clone(&cur_c);
                    let peak = Arc::clone(&max_c);
                    async move {
                        let active = cur.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(active, Ordering::SeqCst);
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                        cur.fetch_sub(1, Ordering::SeqCst);
                        let id = s.fetch_add(1, Ordering::SeqCst) + 1;
                        let sid = format!("vu-cookie-{id}");
                        HttpResponse::Ok()
                            .insert_header(("Set-Cookie", format!("sid={sid}; Path=/")))
                            .json(json!({ "assigned_sid": sid }))
                    }
                }),
            )
            .route(
                "/session/whoami",
                web::get().to(|req: HttpRequest| async move {
                    let cookie_hdr = req
                        .headers()
                        .get("cookie")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    let sid = cookie_hdr
                        .split(';')
                        .find_map(|p| p.trim().strip_prefix("sid="))
                        .unwrap_or("")
                        .to_string();
                    HttpResponse::Ok().json(json!({ "echoed_sid": sid }))
                }),
            )
    })
    .workers(4)
    .listen(listener)
    .unwrap()
    .run();
    let server_handle = server.handle();
    tokio::spawn(server);

    let blank_conn = |protocol| ConnectionProfile {
        protocol,
        auth_profile: None,
        auth: None,
        tls_profile: None,
        tls: None,
        pool: None,
        base_url: None,
        headers: None,
        timeout: None,
        endpoint: None,
        proto: None,
        proto_includes: None,
        descriptor_set: None,
        metadata: None,
        url: None,
        host: None,
        port: None,
        database: None,
        bind_dn: None,
        base_dn: None,
        kafka: Default::default(),
        brokers: None,
        topic: None,
        nodes: None,
        keyspace: None,
        container: None,
        region: None,
        preferred_regions: None,
        endpoints: None,
        collection: None,
    };

    // Execute Recipe 10.1 (4 VUs, 1 OAuth2 token hit, path joined to base_url)
    let (store, _tmp) = make_temp_store();
    let profile_store = Arc::new(SledProfileStore::new(store.clone()).unwrap());
    profile_store
        .create_auth(
            Some("dev"),
            "orders_oauth",
            AuthProfile::Oauth2ClientCredentials {
                token_url: format!("http://127.0.0.1:{port}/oauth/token"),
                client_id: "cb-client".to_string(),
                client_secret: "cb-secret".to_string(),
                scope: None,
                audience: None,
                auth_method: Some(OAuth2AuthMethod::ClientSecretBasic),
                refresh_margin_secs: Some(30),
                tls_profile: None,
                retry_on_401: Some(true),
            },
        )
        .unwrap();
    let mut dev_orders_10_1 = blank_conn(ConnectionProtocol::Http);
    dev_orders_10_1.auth_profile = Some("orders_oauth".to_string());
    dev_orders_10_1.base_url = Some(format!("http://127.0.0.1:{port}"));
    dev_orders_10_1.pool = Some(PoolConfig {
        max_connections: Some(4),
        ..Default::default()
    });
    profile_store
        .create_connection(Some("dev"), "orders_api", dev_orders_10_1)
        .unwrap();

    let reg = Arc::new(ProfileRegistry::new(Some(Arc::clone(&profile_store)), None));
    let exec_yaml_with_env =
        |path: &str, env_override: Option<&str>, registry: Arc<ProfileRegistry>| {
            let store = store.clone();
            let path = path.to_string();
            let env_override = env_override.map(str::to_string);
            async move {
                let yaml = std::fs::read_to_string(repo_root().join(&path)).unwrap();
                let plan = TestPlan::from_yaml_str(&yaml).unwrap();
                let mut exec = Compiler::compile(&plan).unwrap();
                if let Some(e) = env_override {
                    exec.config.env = e;
                }
                let run_id = exec.run_id.clone();
                store
                    .store_run(&run_id, &serde_json::to_string(&exec).unwrap())
                    .unwrap();
                RunManager::new(exec, store.clone())
                    .with_profiles(registry)
                    .execute()
                    .await
                    .unwrap();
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
        };

    let (state1, res1) = exec_yaml_with_env(
        "cookbook/recipes/10_profiles/01_env_profile_http_oauth_and_path.yaml",
        None,
        Arc::clone(&reg),
    )
    .await;
    assert_all_steps_succeeded(
        "10_profiles/01_env_profile_http_oauth_and_path",
        &state1,
        &res1,
    );
    assert_eq!(res1.len(), 4);
    assert_eq!(basic_hits.load(Ordering::SeqCst), 1);

    // Execute Recipe 10.2 (default env + step auth_profile override + trace redaction)
    profile_store
        .create_auth(
            None,
            "default_bearer",
            AuthProfile::Bearer {
                token: "default-tok".to_string(),
            },
        )
        .unwrap();
    profile_store
        .create_auth(
            None,
            "admin_api_key",
            AuthProfile::ApiKey {
                key: "super-admin-key".to_string(),
                header: Some("X-API-Key".to_string()),
                query_param: None,
                prefix: None,
            },
        )
        .unwrap();
    let mut default_orders = blank_conn(ConnectionProtocol::Http);
    default_orders.auth_profile = Some("default_bearer".to_string());
    default_orders.base_url = Some(format!("http://127.0.0.1:{port}"));
    profile_store
        .create_connection(None, "orders_api", default_orders)
        .unwrap();

    let (state2, res2) = exec_yaml_with_env(
        "cookbook/recipes/10_profiles/02_profile_override_and_mtls.yaml",
        None,
        Arc::clone(&reg),
    )
    .await;
    assert_all_steps_succeeded("10_profiles/02_profile_override_and_mtls", &state2, &res2);
    assert!(
        res2.iter()
            .filter_map(|r| r.request.as_ref())
            .flat_map(|req| req.headers.iter())
            .filter(|(k, _)| {
                k.eq_ignore_ascii_case("authorization") || k.eq_ignore_ascii_case("x-api-key")
            })
            .all(|(_, v)| v == "[REDACTED]"),
        "expected injected Authorization and X-API-Key headers to be redacted in persisted traces"
    );

    // Execute Recipe 10.3 under dev AND stage (exact same YAML + default namespace shared_audit fallback)
    let mut dev_orders_prefixed = blank_conn(ConnectionProtocol::Http);
    dev_orders_prefixed.auth_profile = Some("orders_oauth".to_string());
    dev_orders_prefixed.base_url = Some(format!("http://127.0.0.1:{port}/dev"));
    profile_store
        .update_connection(Some("dev"), "orders_api", dev_orders_prefixed)
        .unwrap();

    profile_store
        .create_auth(
            Some("stage"),
            "orders_oauth",
            AuthProfile::Oauth2ClientCredentials {
                token_url: format!("http://127.0.0.1:{port}/oauth/token"),
                client_id: "cb-stage".to_string(),
                client_secret: "cb-stage-secret".to_string(),
                scope: None,
                audience: None,
                auth_method: Some(OAuth2AuthMethod::ClientSecretPost),
                refresh_margin_secs: Some(30),
                tls_profile: None,
                retry_on_401: Some(true),
            },
        )
        .unwrap();
    let mut stage_orders = blank_conn(ConnectionProtocol::Http);
    stage_orders.auth_profile = Some("orders_oauth".to_string());
    stage_orders.base_url = Some(format!("http://127.0.0.1:{port}/stage"));
    profile_store
        .create_connection(Some("stage"), "orders_api", stage_orders)
        .unwrap();

    let mut shared_audit = blank_conn(ConnectionProtocol::Http);
    shared_audit.auth_profile = Some("admin_api_key".to_string());
    shared_audit.base_url = Some(format!("http://127.0.0.1:{port}"));
    profile_store
        .create_connection(None, "shared_audit", shared_audit)
        .unwrap();

    let (state3_dev, res3_dev) = exec_yaml_with_env(
        "cookbook/recipes/10_profiles/03_multi_env_dev_stage_switching.yaml",
        Some("dev"),
        Arc::clone(&reg),
    )
    .await;
    assert_all_steps_succeeded(
        "10_profiles/03_multi_env_dev_stage_switching[dev]",
        &state3_dev,
        &res3_dev,
    );
    let dev_fetch = res3_dev
        .iter()
        .find(|r| r.step_name == "fetch_env_orders")
        .unwrap();
    assert_eq!(
        dev_fetch
            .context_after
            .get("active_env")
            .map(String::as_str),
        Some("dev")
    );
    assert_eq!(
        dev_fetch.context_after.get("auth_mode").map(String::as_str),
        Some("basic")
    );

    let (state3_stage, res3_stage) = exec_yaml_with_env(
        "cookbook/recipes/10_profiles/03_multi_env_dev_stage_switching.yaml",
        Some("stage"),
        Arc::clone(&reg),
    )
    .await;
    assert_all_steps_succeeded(
        "10_profiles/03_multi_env_dev_stage_switching[stage]",
        &state3_stage,
        &res3_stage,
    );
    let stage_fetch = res3_stage
        .iter()
        .find(|r| r.step_name == "fetch_env_orders")
        .unwrap();
    assert_eq!(
        stage_fetch
            .context_after
            .get("active_env")
            .map(String::as_str),
        Some("stage")
    );
    assert_eq!(
        stage_fetch
            .context_after
            .get("auth_mode")
            .map(String::as_str),
        Some("post")
    );
    assert_eq!(post_hits.load(Ordering::SeqCst), 1);

    // The probe authenticates with HEAD. The run still performs both GET operations.
    let fixture = "cookbook/recipes/10_profiles/08_probe_connections.yaml";
    let yaml = std::fs::read_to_string(repo_root().join(fixture)).unwrap();
    let report =
        atlasuri::engine::probe::validate_plan(&yaml, None, &reg, None, true, Some("3s")).await;
    assert_eq!(report["valid"], true, "{report}");
    let probes = report["probes"].as_array().unwrap();
    assert_eq!(probes.len(), 2);
    assert!(
        probes
            .iter()
            .all(|p| p["detail"] == "HTTP HEAD returned 200")
    );
    let (state8, res8) = exec_yaml_with_env(fixture, None, Arc::clone(&reg)).await;
    assert_all_steps_succeeded(fixture, &state8, &res8);

    // Execute Recipe 10.4 (custom token_endpoint + single-flight 401 refresh)
    profile_store
        .create_auth(
            None,
            "custom_idp_jwt",
            AuthProfile::TokenEndpoint {
                token_url: format!("http://127.0.0.1:{port}/custom/login"),
                method: Some("POST".to_string()),
                headers: None,
                body: Some(json!({ "apiKey": "custom-key-123" })),
                token_json_path: "data.jwt".to_string(),
                expires_in_json_path: Some("data.ttl".to_string()),
                default_ttl_secs: None,
                refresh_margin_secs: Some(30),
                tls_profile: None,
                retry_on_401: Some(true),
                token_prefix: None,
            },
        )
        .unwrap();
    let mut custom_api = blank_conn(ConnectionProtocol::Http);
    custom_api.auth_profile = Some("custom_idp_jwt".to_string());
    custom_api.base_url = Some(format!("http://127.0.0.1:{port}"));
    profile_store
        .create_connection(None, "custom_api", custom_api)
        .unwrap();

    let (state4, res4) = exec_yaml_with_env(
        "cookbook/recipes/10_profiles/04_custom_token_endpoint_and_401_refresh.yaml",
        None,
        Arc::clone(&reg),
    )
    .await;
    assert_all_steps_succeeded(
        "10_profiles/04_custom_token_endpoint_and_401_refresh",
        &state4,
        &res4,
    );
    assert_eq!(custom_hits.load(Ordering::SeqCst), 1);
    let refresh_step = res4
        .iter()
        .find(|r| r.step_name == "recover_from_401_with_token_refresh")
        .unwrap();
    assert_eq!(
        refresh_step
            .context_after
            .get("refreshed_flag")
            .map(String::as_str),
        Some("true")
    );

    // Execute Recipe 10.5 (6 VUs sharing max_connections=2 semaphore + per_vu cookie isolation)
    let mut pooled_api = blank_conn(ConnectionProtocol::Http);
    pooled_api.base_url = Some(format!("http://127.0.0.1:{port}"));
    pooled_api.pool = Some(PoolConfig {
        max_connections: Some(2),
        cookie_mode: Some(HttpCookieMode::PerVu),
        ..Default::default()
    });
    profile_store
        .create_connection(Some("dev"), "pooled_api", pooled_api)
        .unwrap();

    let (state5, res5) = exec_yaml_with_env(
        "cookbook/recipes/10_profiles/05_http_pool_cap_and_cookie_isolation.yaml",
        None,
        Arc::clone(&reg),
    )
    .await;
    assert_eq!(state5, RunState::Completed);
    assert!(
        res5.is_empty(),
        "failures_only should persist zero passing step rows"
    );
    assert!(
        peak_in_flight.load(Ordering::SeqCst) <= 2,
        "PoolManager must cap HTTP concurrency at <= 2 (observed peak {})",
        peak_in_flight.load(Ordering::SeqCst)
    );
    let summary5: atlasuri::metrics::RunSummary = store
        .list_runs()
        .unwrap()
        .into_iter()
        .filter_map(|id| store.get_run_summary(&id).ok().flatten())
        .filter_map(|raw| serde_json::from_str::<atlasuri::metrics::RunSummary>(&raw).ok())
        .find(|s| s.vu_stats.len() == 6 && s.passed_steps == 12)
        .expect("Expected persisted RunSummary with 6 VUs and 12 passed steps for recipe 10.5");
    assert_eq!(summary5.passed_steps, 12);
    assert_eq!(summary5.vu_stats.len(), 6);

    // Execute Recipe 10.6 (Postgres profile step with deterministic mock fallback)
    profile_store
        .create_auth(
            None,
            "db_directory_creds",
            AuthProfile::Credentials {
                username: "appuser".to_string(),
                password: "appsecret123".to_string(),
            },
        )
        .unwrap();
    let mut analytics_pg = blank_conn(ConnectionProtocol::Postgres);
    analytics_pg.auth_profile = Some("db_directory_creds".to_string());
    analytics_pg.url = Some("postgres://127.0.0.1:5442/appdb".to_string());
    analytics_pg.pool = Some(PoolConfig {
        max_connections: Some(3),
        ..Default::default()
    });
    profile_store
        .create_connection(None, "analytics_pg", analytics_pg)
        .unwrap();

    let (state6, res6) = exec_yaml_with_env(
        "cookbook/recipes/10_profiles/06_profile_driven_postgres_and_data_source.yaml",
        None,
        Arc::clone(&reg),
    )
    .await;
    assert_all_steps_succeeded(
        "10_profiles/06_profile_driven_postgres_and_data_source",
        &state6,
        &res6,
    );
    assert_eq!(res6.len(), 2);

    // Execute Recipe 10.7 (Centralized URL, header, form, and XML secret redaction)
    let (state7, res7) = exec_yaml_with_env(
        "cookbook/recipes/10_profiles/07_secret_redaction_urls_forms_and_validations.yaml",
        None,
        reg,
    )
    .await;
    assert_all_steps_succeeded(
        "10_profiles/07_secret_redaction_urls_forms_and_validations",
        &state7,
        &res7,
    );
    let raw7 = serde_json::to_string(&res7).unwrap();
    for secret in [
        "COOKBOOK_QUERY_SECRET",
        "COOKBOOK_BEARER_SECRET",
        "COOKBOOK_FORM_SECRET",
        "COOKBOOK_XML_SECRET",
    ] {
        assert!(!raw7.contains(secret), "leaked '{secret}' in recipe 10.7");
    }
    assert!(raw7.contains("page=2"));
    assert!(raw7.contains("grant_type=client_credentials"));
    assert!(raw7.contains("<password>[REDACTED]</password>"));

    server_handle.stop(true).await;
}

#[tokio::test]
async fn cookbook_chapter_10_profile_guardrails() {
    use atlasuri::engine::compiler::validate_profile_references;
    use atlasuri::profiles::{
        AuthProfile, ConnectionProfile, ConnectionProtocol, ProfileError, ProfileKind,
        ProfileRegistry, SledProfileStore, TlsProfile,
    };

    let (store, _tmp) = make_temp_store();
    let profile_store = Arc::new(SledProfileStore::new(store.clone()).unwrap());

    // 1. Unknown connection reference fails loudly before launching VUs
    let bad_plan_yaml = r#"
test: cookbook.profiles.unknown_guardrail
config:
  env: dev
  connection: missing_conn_profile
scenario:
  - name: step1
    protocol: https
    path: /v1/orders
    method: GET
"#;
    let bad_plan = TestPlan::from_yaml_str(bad_plan_yaml).unwrap();
    let bad_exec = Compiler::compile(&bad_plan).unwrap();
    let reg = Arc::new(ProfileRegistry::new(Some(Arc::clone(&profile_store)), None));
    let err = validate_profile_references(&bad_exec, &reg).unwrap_err();
    assert!(
        err.to_string().contains("missing_conn_profile"),
        "expected missing_conn_profile error, got: {err}"
    );

    // 2. Partial mTLS and invalid PEM are rejected loudly
    let partial_tls = TlsProfile {
        client_cert_pem: Some(
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----".to_string(),
        ),
        ..Default::default()
    };
    assert!(matches!(
        partial_tls.validate(),
        Err(ProfileError::Validation(_))
    ));

    let bad_pem = TlsProfile {
        ca_cert_pem: Some("not-a-pem".to_string()),
        ..Default::default()
    };
    assert!(matches!(
        bad_pem.validate(),
        Err(ProfileError::Validation(_))
    ));

    // 3. Ciphertext stored at rest (enc:v1:, zero plaintext secret) & 409 referential delete guard
    let secret_literal = "ultra-secret-cookbook-token-999";
    profile_store
        .create_auth(
            Some("dev"),
            "guarded_auth",
            AuthProfile::Bearer {
                token: secret_literal.to_string(),
            },
        )
        .unwrap();

    let raw_pairs = store.scan_prefix_raw("profile:").unwrap();
    assert!(!raw_pairs.is_empty());
    let joined_raw = raw_pairs
        .iter()
        .map(|(_, v)| String::from_utf8_lossy(v).into_owned())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        joined_raw.contains("enc:v1:"),
        "expected enc:v1 ciphertext in Sled"
    );
    assert!(
        !joined_raw.contains(secret_literal),
        "plaintext secret must never exist in Sled"
    );

    profile_store
        .create_connection(
            Some("dev"),
            "dependent_conn",
            ConnectionProfile {
                protocol: ConnectionProtocol::Http,
                auth_profile: Some("guarded_auth".to_string()),
                auth: None,
                tls_profile: None,
                tls: None,
                pool: None,
                base_url: Some("https://api.dev.local".to_string()),
                headers: None,
                timeout: None,
                endpoint: None,
                proto: None,
                proto_includes: None,
                descriptor_set: None,
                metadata: None,
                url: None,
                host: None,
                port: None,
                database: None,
                bind_dn: None,
                base_dn: None,
                kafka: Default::default(),
                brokers: None,
                topic: None,
                nodes: None,
                keyspace: None,
                container: None,
                region: None,
                preferred_regions: None,
                endpoints: None,
                collection: None,
            },
        )
        .unwrap();

    assert!(matches!(
        profile_store.delete(Some("dev"), ProfileKind::Auth, "guarded_auth", false),
        Err(ProfileError::Conflict { .. })
    ));
    profile_store
        .delete(Some("dev"), ProfileKind::Auth, "guarded_auth", true)
        .expect("force delete should bypass conflict guard");
}

#[tokio::test]
async fn cookbook_chapter_11_global_variables_execute_and_assert() {
    use actix_web::{App, HttpRequest, HttpResponse, HttpServer, web};
    use atlasuri::engine::compiler::{prepare_execution_plan, scrub_plan_for_storage};
    use atlasuri::engine::state::RunOperationalStats;
    use atlasuri::profiles::{
        FileProfileLoader, ProfileRegistry, SledProfileStore, VariableProfile, VariableValue,
    };
    use std::collections::HashMap;
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    type WireLog = Arc<Mutex<Vec<(String, HashMap<String, String>)>>>;
    let wire_log: WireLog = Arc::new(Mutex::new(Vec::new()));
    let wire_log_srv = Arc::clone(&wire_log);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        let wire_log = Arc::clone(&wire_log_srv);
        App::new().default_service(web::to(move |req: HttpRequest, body: web::Bytes| {
            let wire_log = Arc::clone(&wire_log);
            async move {
                let mut hdrs = HashMap::new();
                for (k, v) in req.headers() {
                    if let Ok(s) = v.to_str() {
                        hdrs.insert(k.as_str().to_ascii_lowercase(), s.to_string());
                    }
                }
                wire_log
                    .lock()
                    .unwrap()
                    .push((req.path().to_string(), hdrs.clone()));
                let json_body: serde_json::Value =
                    serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
                let mut args = HashMap::new();
                if let Some(q) = req.uri().query() {
                    for pair in q.split('&').filter(|s| !s.is_empty()) {
                        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
                        args.insert(k.to_string(), v.to_string());
                    }
                }
                HttpResponse::Ok().json(serde_json::json!({
                    "path": req.path(),
                    "headers": hdrs,
                    "args": args,
                    "json": json_body,
                }))
            }
        }))
    })
    .listen(listener)
    .unwrap()
    .run();
    let server_handle = server.handle();
    tokio::spawn(server);

    let temp = tempdir().unwrap();
    let store = Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: temp.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    );
    let profile_store = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let overlay = FileProfileLoader::load_file(
        &repo_root().join("cookbook/data/global_variables.profiles.yml"),
    )
    .unwrap();
    let seeded = overlay.seed_into_store(&profile_store).unwrap();
    assert!(
        seeded >= 10,
        "expected profiles seeded from chapter 11 file, got {seeded}"
    );

    // Point gateway_api host variable in Sled to our ephemeral local HTTP server.
    profile_store
        .update_variable(
            Some("default"),
            Some("*"),
            "api_host",
            VariableProfile {
                value: VariableValue::String(format!("127.0.0.1:{port}")),
                scope: "*".to_string(),
                secret: false,
                description: Some("Test ephemeral server address".to_string()),
            },
        )
        .unwrap();

    let registry = Arc::new(ProfileRegistry::new(Some(Arc::clone(&profile_store)), None));

    let exec_ch11 = |rel_path: &str| {
        let store = Arc::clone(&store);
        let registry = Arc::clone(&registry);
        let rel_path = rel_path.to_string();
        async move {
            let yaml = std::fs::read_to_string(repo_root().join(&rel_path)).unwrap();
            let (_tp, exec_plan, resolved_vars) =
                prepare_execution_plan(&yaml, None, None, &registry)
                    .await
                    .unwrap_or_else(|e| panic!("prepare failed for {rel_path}: {e}"));
            let run_id = exec_plan.run_id.clone();
            let scrubbed_plan = scrub_plan_for_storage(&exec_plan, &resolved_vars.secret_values);
            store
                .store_run(&run_id, &serde_json::to_string(&scrubbed_plan).unwrap())
                .unwrap();
            let resolved_arc = Arc::new(resolved_vars);
            RunManager::new(exec_plan.clone(), Arc::clone(&store))
                .with_profiles(Arc::clone(&registry))
                .with_resolved_variables(Arc::clone(&resolved_arc))
                .execute()
                .await
                .unwrap_or_else(|e| panic!("run failed for {rel_path}: {e}"));

            let state: RunState =
                serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
            let results: Vec<StepResult> = store
                .get_run_results(&run_id)
                .unwrap()
                .into_iter()
                .map(|s| serde_json::from_str(&s).unwrap())
                .collect();
            let meta: Option<RunOperationalStats> = store
                .get_run_meta(&run_id)
                .unwrap()
                .map(|s| serde_json::from_str(&s).unwrap());
            (run_id, exec_plan, state, results, meta)
        }
    };

    // 11.1: 2D scope & env fallback
    let (_, _, st1, res1, _) =
        exec_ch11("cookbook/recipes/11_global_variables/01_2d_scope_and_env_fallback.yaml").await;
    assert_all_steps_succeeded(
        "11_global_variables/01_2d_scope_and_env_fallback",
        &st1,
        &res1,
    );
    assert_eq!(res1.len(), 1);

    // 11.2: Typed AST parameterization (virtual_users: 3 from Integer global + CSV data_source path)
    let (_, exec2, st2, res2, _) =
        exec_ch11("cookbook/recipes/11_global_variables/02_typed_config_and_data_source_parameterization.yaml").await;
    assert_eq!(exec2.config.virtual_users, 3);
    assert!(exec2.config.strict_variables);
    assert_all_steps_succeeded(
        "11_global_variables/02_typed_config_and_data_source_parameterization",
        &st2,
        &res2,
    );
    assert_eq!(res2.len(), 3);

    // 11.3: Cross-profile connection & auth interpolation
    let (_, _, st3, res3, _) =
        exec_ch11("cookbook/recipes/11_global_variables/03_cross_profile_connection_and_auth_interpolation.yaml").await;
    assert_all_steps_succeeded(
        "11_global_variables/03_cross_profile_connection_and_auth_interpolation",
        &st3,
        &res3,
    );
    {
        let log = wire_log.lock().unwrap();
        let summary_req = log
            .iter()
            .rev()
            .find(|(p, _)| p == "/v3/orders/summary")
            .expect("expected wire request to /v3/orders/summary");
        assert_eq!(
            summary_req.1.get("x-us-west-2-api-key").map(String::as_str),
            Some("global-demo-api-key")
        );
        assert_eq!(
            summary_req.1.get("x-tenant").map(String::as_str),
            Some("payments-org-tenant")
        );
    }

    // 11.4: Precedence shadowing (config.variables + Rhai context) vs unshadowed {{global.var}}
    let (_, _, st4, res4, _) = exec_ch11(
        "cookbook/recipes/11_global_variables/04_precedence_shadowing_and_explicit_global.yaml",
    )
    .await;
    assert_all_steps_succeeded(
        "11_global_variables/04_precedence_shadowing_and_explicit_global",
        &st4,
        &res4,
    );
    assert_eq!(res4.len(), 3);

    // 11.5: Secret transmission on wire + telemetry scrubbing + non-secret audit snapshot
    let (run_id5, _, st5, res5, meta5) =
        exec_ch11("cookbook/recipes/11_global_variables/05_secret_variables_redaction_and_audit_snapshot.yaml").await;
    assert_all_steps_succeeded(
        "11_global_variables/05_secret_variables_redaction_and_audit_snapshot",
        &st5,
        &res5,
    );

    const SECRET_VAL: &str = "whsec_default_signing_secret_987";
    {
        let log = wire_log.lock().unwrap();
        let secret_req = log
            .iter()
            .rev()
            .find(|(p, h)| p == "/v2/post" && h.contains_key("x-signing-token"))
            .expect("expected wire request with X-Signing-Token header");
        assert_eq!(
            secret_req.1.get("x-signing-token").map(String::as_str),
            Some(SECRET_VAL),
            "wire request must receive decrypted secret value"
        );
    }

    // Persisted StepResults and Sled records must scrub all occurrences of the secret
    let results_json = serde_json::to_string(&res5).unwrap();
    assert!(
        !results_json.contains(SECRET_VAL),
        "secret plaintext leaked into persisted StepResults: {results_json}"
    );
    assert!(
        results_json.contains("[REDACTED]"),
        "expected [REDACTED] marker in scrubbed StepResults"
    );
    let stored_run_json = store.get_run(&run_id5).unwrap().unwrap();
    assert!(!stored_run_json.contains(SECRET_VAL));
    let stored_meta = meta5.expect("expected RunOperationalStats metadata for run5");
    assert_eq!(
        stored_meta
            .resolved_global_variables
            .get("region")
            .and_then(|v| v.as_str()),
        Some("us-dev-1")
    );
    assert!(
        !stored_meta
            .resolved_global_variables
            .contains_key("webhook_signing_key"),
        "secret key must not appear in resolved_global_variables audit snapshot"
    );
    assert!(
        stored_meta
            .secret_variable_names
            .contains(&"webhook_signing_key".to_string()),
        "expected webhook_signing_key listed in secret_variable_names"
    );

    server_handle.stop(true).await;
}

#[tokio::test]
async fn cookbook_chapter_11_global_variables_guardrails() {
    use atlasuri::dsl::dsl_parser::TestPlan;
    use atlasuri::dsl::globals::{inspect_yaml_header, resolve_yaml_globals};
    use atlasuri::engine::compiler::prepare_execution_plan;
    use atlasuri::profiles::{
        CompositeSecretResolver, FileProfileLoader, MAX_VARIABLE_DEPTH, ProfileRegistry,
        ResolvedVariable, ResolvedVariables, VariableValue,
    };

    let overlay = std::sync::Arc::new(
        FileProfileLoader::load_file(
            &repo_root().join("cookbook/data/global_variables.profiles.yml"),
        )
        .unwrap(),
    );
    let registry = std::sync::Arc::new(ProfileRegistry::new(None, Some(overlay)));
    let resolver = CompositeSecretResolver::with_defaults();

    // Fixture 06: config.env self-reference fails header/AST check
    let f06 = std::fs::read_to_string(
        repo_root().join("cookbook/negative_fixtures/06_global_var_env_self_reference.yaml"),
    )
    .unwrap();
    assert!(
        inspect_yaml_header(&f06)
            .unwrap_err()
            .to_string()
            .contains("config.env")
    );

    // Fixture 07: circular variable reference across profiles fails cycle detection at load/resolve
    let f07_raw = std::fs::read_to_string(
        repo_root().join("cookbook/negative_fixtures/07_global_var_cycle_profiles.yaml"),
    )
    .unwrap();
    let f07_res = FileProfileLoader::from_yaml_str(&f07_raw).map(|ov| {
        ProfileRegistry::new(None, Some(std::sync::Arc::new(ov)))
            .resolve_variables_sync("default", None, &resolver)
    });
    let cycle_err = match f07_res {
        Err(e) => e,
        Ok(Err(e)) => e,
        Ok(Ok(_)) => panic!("expected cycle detection failure for Fixture 07"),
    };
    assert!(
        cycle_err
            .to_string()
            .contains("circular global variable reference"),
        "unexpected cycle error: {cycle_err}"
    );

    // Fixture 08: string variable supplied to numeric config.virtual_users fails pre-run deserialization
    let f08 = std::fs::read_to_string(
        repo_root().join("cookbook/negative_fixtures/08_global_var_type_mismatch.yaml"),
    )
    .unwrap();
    let type_err = prepare_execution_plan(&f08, None, None, &registry)
        .await
        .unwrap_err();
    assert!(
        format!("{type_err:#}").contains("invalid type"),
        "unexpected type mismatch error: {type_err:#}"
    );

    // Fixture 09: strict_variables: true rejects unresolved {{nonexistent_global}} in scenario pre-dispatch
    let f09 = std::fs::read_to_string(
        repo_root().join("cookbook/negative_fixtures/09_global_var_strict_missing.yaml"),
    )
    .unwrap();
    let (_tp09, exec09, vars09) = prepare_execution_plan(&f09, None, None, &registry)
        .await
        .unwrap();
    let temp09 = tempdir().unwrap();
    let store09 = std::sync::Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: temp09.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    );
    let run_id09 = exec09.run_id.clone();
    store09
        .store_run(&run_id09, &serde_json::to_string(&exec09).unwrap())
        .unwrap();
    RunManager::new(exec09, std::sync::Arc::clone(&store09))
        .with_profiles(std::sync::Arc::clone(&registry))
        .with_resolved_variables(std::sync::Arc::new(vars09))
        .execute()
        .await
        .unwrap();
    let res09: Vec<StepResult> = store09
        .get_run_results(&run_id09)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert!(
        matches!(
            res09.first().map(|r| &r.status),
            Some(StepStatus::Failed(_))
        ),
        "expected Failed on Fixture 09, got: {res09:?}"
    );
    let err09_msg = match &res09[0].status {
        StepStatus::Failed(msg) => msg.clone(),
        _ => unreachable!(),
    };
    assert!(
        err09_msg.contains("nonexistent_global"),
        "expected missing global variable name in step failure, got: {err09_msg}"
    );

    // Guardrail: nesting depth > MAX_VARIABLE_DEPTH fails at load/graph resolution
    let mut deep_yaml =
        String::from("environments:\n  default:\n    variables:\n      d0: \"ok\"\n");
    for i in 1..=MAX_VARIABLE_DEPTH {
        deep_yaml.push_str(&format!("      d{i}: \"{{{{d{}}}}}\"\n", i - 1));
    }
    let deep_res = FileProfileLoader::from_yaml_str(&deep_yaml).map(|ov| {
        ProfileRegistry::new(None, Some(std::sync::Arc::new(ov)))
            .resolve_variables_sync("default", None, &resolver)
    });
    let deep_err = match deep_res {
        Err(e) => e,
        Ok(Err(e)) => e,
        Ok(Ok(_)) => panic!("expected depth limit error"),
    };
    assert!(
        deep_err.to_string().contains("exceeds maximum depth"),
        "expected depth guardrail error, got: {deep_err}"
    );

    // Guardrail: YAML injection safety via AST resolution
    let inj_yaml = r#"
test: yaml.injection.guardrail
config:
  env: default
  timeout: "{{inj_val}}"
scenario:
  - name: noop
    protocol: http
    endpoint: http://127.0.0.1:8080/get
    method: GET
"#;
    let mut vars = ResolvedVariables::default();
    let injected = "10s\n  mock_strategy: disabled\n  injected_key: evil";
    vars.vars.insert(
        "inj_val".to_string(),
        ResolvedVariable {
            name: "inj_val".to_string(),
            value: VariableValue::String(injected.to_string()),
            env: "default".to_string(),
            scope: "*".to_string(),
            secret: false,
        },
    );
    let ast = resolve_yaml_globals(inj_yaml, &vars, None).unwrap();
    assert_eq!(ast["config"]["timeout"].as_str(), Some(injected));
    assert!(ast["config"].get("injected_key").is_none());
    let plan = TestPlan::from_yaml_str_with_globals(inj_yaml, &vars, None).unwrap();
    assert_eq!(plan.config.unwrap().timeout.as_deref(), Some(injected));
}

#[tokio::test]
async fn cookbook_chapter_12_verify_order_event() {
    let path = "cookbook/recipes/12_kafka_observe/01_order_created.yaml";
    let (state, results, _) = run_recipe(path, None).await;
    assert_all_steps_succeeded(path, &state, &results);
    assert_eq!(results.len(), 4);
    let event = results
        .iter()
        .find(|r| r.step_name == "order_created")
        .unwrap();
    assert_eq!(event.context_after["matches"], "1");
    assert_eq!(event.context_after["eventId"], "evt-123");
    assert_eq!(event.context_after["eventOffset"], "0");
    for doc in [
        include_str!("../COOKBOOK.md"),
        include_str!("../docs/cookbook/12_kafka_observe.md"),
    ] {
        assert!(doc.contains("01_order_created.yaml"));
    }
}
