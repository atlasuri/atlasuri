use crate::admin::api::ReplayConfigOverrides;
use crate::admin::server::AppState;
use crate::engine::storage::RunListFilter;
use crate::profiles::ProfileRegistry;
use crate::testcases::models::{
    CreateScheduleRequest, CreateSuiteRequest, CreateTestCaseRequest, TestCaseError,
    TestCaseFilter, TestCaseStatus, UpdateScheduleRequest, UpdateSuiteRequest,
    UpdateTestCaseRequest,
};
use crate::testcases::suite_runner::{
    LaunchError, RunTestCaseOptions, TestExecutionContext, launch_suite_run, launch_test_case_run,
};
use actix_web::{HttpResponse, Responder, delete, get, post, put, web};
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::Arc;

fn testcase_error_response(err: TestCaseError) -> HttpResponse {
    match err {
        TestCaseError::NotFound(msg) => HttpResponse::NotFound().json(serde_json::json!({
            "error": msg,
            "code": "not_found"
        })),
        TestCaseError::AlreadyExists(msg) => HttpResponse::Conflict().json(serde_json::json!({
            "error": msg,
            "code": "already_exists"
        })),
        TestCaseError::Validation(msg) => {
            HttpResponse::UnprocessableEntity().json(serde_json::json!({
                "error": msg,
                "code": "validation_error"
            }))
        }
        TestCaseError::Conflict {
            message,
            references,
        } => HttpResponse::Conflict().json(serde_json::json!({
            "error": message,
            "code": "referential_conflict",
            "references": references
        })),
        TestCaseError::Storage(msg) => {
            HttpResponse::InternalServerError().json(serde_json::json!({
                "error": msg,
                "code": "storage_error"
            }))
        }
    }
}

fn launch_error_response(err: LaunchError) -> HttpResponse {
    match err {
        LaunchError::NotFound(msg) => HttpResponse::NotFound().json(serde_json::json!({
            "error": msg,
            "code": "not_found"
        })),
        LaunchError::Validation(msg) => {
            HttpResponse::UnprocessableEntity().json(serde_json::json!({
                "error": msg,
                "code": "validation_error"
            }))
        }
        LaunchError::LimiterExceeded(limit_err) => {
            HttpResponse::TooManyRequests().json(serde_json::json!({
                "error": "Concurrency limit exceeded",
                "details": limit_err.to_string(),
                "active_runs": limit_err.active_runs,
                "max_concurrent_runs": limit_err.max_concurrent_runs,
                "active_vus": limit_err.active_vus,
                "max_active_vus": limit_err.max_active_vus,
            }))
        }
        LaunchError::Storage(msg) => HttpResponse::InternalServerError().json(serde_json::json!({
            "error": msg,
            "code": "storage_error"
        })),
    }
}

fn exec_ctx(data: &AppState) -> TestExecutionContext {
    TestExecutionContext {
        store: Arc::clone(&data.store),
        profiles: Arc::clone(&data.profiles),
        testcases: Arc::clone(&data.testcases),
        limiter: Arc::clone(&data.limiter),
        prometheus: Some(Arc::clone(&data.prometheus)),
        run_runtime: Some(data.run_runtime_handle()),
    }
}

fn refresh_inventory_metrics(data: &AppState) {
    if let Ok(summary) = data.testcases.counts_summary() {
        data.prometheus.set_testcase_inventory(&summary);
    }
}

#[derive(Debug, Deserialize, Default)]
struct ListTestCasesQuery {
    #[serde(default)]
    namespace_prefix: Option<String>,
    #[serde(default)]
    tag: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    story_ref: Option<String>,
    #[serde(default)]
    owner: Option<String>,
    #[serde(default)]
    env: Option<String>,
    #[serde(default)]
    search: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
struct ForceQuery {
    #[serde(default)]
    force: Option<bool>,
}

#[derive(Debug, Deserialize, Default)]
struct VerifyStoryQuery {
    #[serde(default)]
    story_ref: Option<String>,
    #[serde(default)]
    tag: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
struct RunTestCaseHttpBody {
    #[serde(default)]
    version: Option<u32>,
    #[serde(default)]
    env: Option<String>,
    #[serde(default)]
    strict_variables: Option<bool>,
    #[serde(default)]
    variables: Option<HashMap<String, String>>,
    #[serde(default)]
    overrides: Option<ReplayConfigOverrides>,
}

#[derive(Debug, Deserialize, Default)]
struct RunSuiteHttpBody {
    #[serde(default)]
    env: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
struct ToggleScheduleBody {
    #[serde(default)]
    enabled: Option<bool>,
}

#[derive(Debug, Deserialize, Default)]
struct ListSuiteRunsQuery {
    #[serde(default)]
    suite_id: Option<String>,
}

#[get("/api/v1/testcases")]
async fn list_testcases(
    data: web::Data<AppState>,
    query: web::Query<ListTestCasesQuery>,
) -> impl Responder {
    let q = query.into_inner();
    let status = match q.status.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => match raw.parse::<TestCaseStatus>() {
            Ok(s) => Some(s),
            Err(e) => return testcase_error_response(e),
        },
        None => None,
    };

    let filter = TestCaseFilter {
        namespace_prefix: q.namespace_prefix,
        tag: q.tag,
        status,
        story_ref: q.story_ref,
        owner: q.owner,
        env: q.env,
        search: q.search,
    };
    match data.testcases.list_test_cases(&filter) {
        Ok(list) => HttpResponse::Ok().json(list),
        Err(e) => testcase_error_response(e),
    }
}

#[post("/api/v1/testcases")]
async fn create_testcase(
    data: web::Data<AppState>,
    body: web::Json<CreateTestCaseRequest>,
) -> impl Responder {
    let reg = ProfileRegistry::new(Some(Arc::clone(&data.profiles)), None);
    match data
        .testcases
        .create_test_case(body.into_inner(), Some(&reg))
    {
        Ok(rec) => {
            refresh_inventory_metrics(&data);
            HttpResponse::Created().json(rec)
        }
        Err(e) => testcase_error_response(e),
    }
}

// Registered BEFORE `/api/v1/testcases/{id}` so `{id}` never captures `verify`.
#[get("/api/v1/testcases/verify")]
async fn verify_story_testcases(
    data: web::Data<AppState>,
    query: web::Query<VerifyStoryQuery>,
) -> impl Responder {
    let q = query.into_inner();
    match data
        .testcases
        .verify_story_tests(q.story_ref.as_deref(), q.tag.as_deref())
    {
        Ok(report) => HttpResponse::Ok().json(report),
        Err(e) => testcase_error_response(e),
    }
}

#[get("/api/v1/testcases/{id}")]
async fn get_testcase(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    match data.testcases.get_test_case(&path.into_inner()) {
        Ok(rec) => HttpResponse::Ok().json(rec),
        Err(e) => testcase_error_response(e),
    }
}

#[put("/api/v1/testcases/{id}")]
async fn update_testcase(
    data: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Json<UpdateTestCaseRequest>,
) -> impl Responder {
    let reg = ProfileRegistry::new(Some(Arc::clone(&data.profiles)), None);
    match data
        .testcases
        .update_test_case(&path.into_inner(), body.into_inner(), Some(&reg))
    {
        Ok(rec) => {
            refresh_inventory_metrics(&data);
            HttpResponse::Ok().json(rec)
        }
        Err(e) => testcase_error_response(e),
    }
}

#[delete("/api/v1/testcases/{id}")]
async fn delete_testcase(
    data: web::Data<AppState>,
    path: web::Path<String>,
    query: web::Query<ForceQuery>,
) -> impl Responder {
    let id = path.into_inner();
    let force = query.force.unwrap_or(false);
    match data.testcases.delete_test_case(&id, force) {
        Ok(()) => {
            refresh_inventory_metrics(&data);
            HttpResponse::Ok().json(serde_json::json!({ "deleted": true, "id": id }))
        }
        Err(e) => testcase_error_response(e),
    }
}

#[get("/api/v1/testcases/{id}/versions")]
async fn list_testcase_versions(
    data: web::Data<AppState>,
    path: web::Path<String>,
) -> impl Responder {
    match data.testcases.list_test_case_versions(&path.into_inner()) {
        Ok(vers) => HttpResponse::Ok().json(vers),
        Err(e) => testcase_error_response(e),
    }
}

#[get("/api/v1/testcases/{id}/versions/{version}")]
async fn get_testcase_version(
    data: web::Data<AppState>,
    path: web::Path<(String, u32)>,
) -> impl Responder {
    let (id, ver) = path.into_inner();
    match data.testcases.get_test_case_version(&id, ver) {
        Ok(v) => HttpResponse::Ok().json(v),
        Err(e) => testcase_error_response(e),
    }
}

#[post("/api/v1/testcases/{id}/run")]
async fn run_testcase_endpoint(
    data: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Bytes,
) -> impl Responder {
    let req: RunTestCaseHttpBody = if body.is_empty() {
        RunTestCaseHttpBody::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(e) => {
                return HttpResponse::BadRequest().json(serde_json::json!({
                    "error": format!("Invalid JSON body: {e}"),
                    "code": "invalid_request"
                }));
            }
        }
    };

    let ctx = exec_ctx(&data);
    let opts = RunTestCaseOptions {
        version: req.version,
        env: req.env,
        strict_variables: req.strict_variables,
        variables: req.variables,
        overrides: req.overrides,
        suite_run_id: None,
        schedule_id: None,
    };

    match launch_test_case_run(&ctx, &path.into_inner(), opts).await {
        Ok(launched) => HttpResponse::Accepted().json(serde_json::json!({
            "run_id": launched.run_id,
            "namespace": launched.namespace,
            "test_case_id": launched.test_case_id,
            "test_case_version": launched.test_case_version,
            "status": "Submitted"
        })),
        Err(e) => launch_error_response(e),
    }
}

#[get("/api/v1/testcases/{id}/runs")]
async fn list_testcase_runs(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let id = path.into_inner();
    if let Err(e) = data.testcases.get_test_case(&id) {
        return testcase_error_response(e);
    }
    let filter = RunListFilter {
        test_case_id: Some(id),
        limit: Some(100),
        ..Default::default()
    };
    match data.store.list_runs_paginated(&filter) {
        Ok(page) => HttpResponse::Ok().json(page),
        Err(e) => HttpResponse::InternalServerError().body(format!("Error listing runs: {e}")),
    }
}

// ---- Suites & Suite Runs ----

#[get("/api/v1/suites")]
async fn list_suites(data: web::Data<AppState>) -> impl Responder {
    match data.testcases.list_suites() {
        Ok(suites) => HttpResponse::Ok().json(suites),
        Err(e) => testcase_error_response(e),
    }
}

#[post("/api/v1/suites")]
async fn create_suite(
    data: web::Data<AppState>,
    body: web::Json<CreateSuiteRequest>,
) -> impl Responder {
    match data.testcases.create_suite(body.into_inner()) {
        Ok(s) => {
            refresh_inventory_metrics(&data);
            HttpResponse::Created().json(s)
        }
        Err(e) => testcase_error_response(e),
    }
}

#[get("/api/v1/suites/{id}")]
async fn get_suite(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    match data.testcases.get_suite(&path.into_inner()) {
        Ok(s) => HttpResponse::Ok().json(s),
        Err(e) => testcase_error_response(e),
    }
}

#[put("/api/v1/suites/{id}")]
async fn update_suite(
    data: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Json<UpdateSuiteRequest>,
) -> impl Responder {
    match data
        .testcases
        .update_suite(&path.into_inner(), body.into_inner())
    {
        Ok(s) => HttpResponse::Ok().json(s),
        Err(e) => testcase_error_response(e),
    }
}

#[delete("/api/v1/suites/{id}")]
async fn delete_suite(
    data: web::Data<AppState>,
    path: web::Path<String>,
    query: web::Query<ForceQuery>,
) -> impl Responder {
    let id = path.into_inner();
    let force = query.force.unwrap_or(false);
    match data.testcases.delete_suite(&id, force) {
        Ok(()) => {
            refresh_inventory_metrics(&data);
            HttpResponse::Ok().json(serde_json::json!({ "deleted": true, "id": id }))
        }
        Err(e) => testcase_error_response(e),
    }
}

#[post("/api/v1/suites/{id}/run")]
async fn run_suite_endpoint(
    data: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Bytes,
) -> impl Responder {
    let req: RunSuiteHttpBody = if body.is_empty() {
        RunSuiteHttpBody::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(e) => {
                return HttpResponse::BadRequest().json(serde_json::json!({
                    "error": format!("Invalid JSON body: {e}"),
                    "code": "invalid_request"
                }));
            }
        }
    };

    let suite = match data.testcases.get_suite(&path.into_inner()) {
        Ok(s) => s,
        Err(e) => return testcase_error_response(e),
    };
    let ctx = exec_ctx(&data);
    match launch_suite_run(&ctx, &suite, req.env, None).await {
        Ok((suite_run, _handle)) => HttpResponse::Accepted().json(suite_run),
        Err(e) => launch_error_response(e),
    }
}

#[get("/api/v1/suite-runs")]
async fn list_suite_runs(
    data: web::Data<AppState>,
    query: web::Query<ListSuiteRunsQuery>,
) -> impl Responder {
    match data.testcases.list_suite_runs(query.suite_id.as_deref()) {
        Ok(runs) => HttpResponse::Ok().json(runs),
        Err(e) => testcase_error_response(e),
    }
}

#[get("/api/v1/suite-runs/{suite_run_id}")]
async fn get_suite_run(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    match data.testcases.get_suite_run(&path.into_inner()) {
        Ok(run) => HttpResponse::Ok().json(run),
        Err(e) => testcase_error_response(e),
    }
}

// ---- Schedules ----

#[get("/api/v1/schedules")]
async fn list_schedules(data: web::Data<AppState>) -> impl Responder {
    match data.testcases.list_schedules() {
        Ok(list) => HttpResponse::Ok().json(list),
        Err(e) => testcase_error_response(e),
    }
}

#[post("/api/v1/schedules")]
async fn create_schedule(
    data: web::Data<AppState>,
    body: web::Json<CreateScheduleRequest>,
) -> impl Responder {
    match data.testcases.create_schedule(body.into_inner()) {
        Ok(rec) => {
            refresh_inventory_metrics(&data);
            HttpResponse::Created().json(rec)
        }
        Err(e) => testcase_error_response(e),
    }
}

#[get("/api/v1/schedules/{id}")]
async fn get_schedule(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    match data.testcases.get_schedule(&path.into_inner()) {
        Ok(rec) => HttpResponse::Ok().json(rec),
        Err(e) => testcase_error_response(e),
    }
}

#[put("/api/v1/schedules/{id}")]
async fn update_schedule(
    data: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Json<UpdateScheduleRequest>,
) -> impl Responder {
    match data
        .testcases
        .update_schedule(&path.into_inner(), body.into_inner())
    {
        Ok(rec) => {
            refresh_inventory_metrics(&data);
            HttpResponse::Ok().json(rec)
        }
        Err(e) => testcase_error_response(e),
    }
}

#[delete("/api/v1/schedules/{id}")]
async fn delete_schedule(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let id = path.into_inner();
    match data.testcases.delete_schedule(&id) {
        Ok(()) => {
            refresh_inventory_metrics(&data);
            HttpResponse::Ok().json(serde_json::json!({ "deleted": true, "id": id }))
        }
        Err(e) => testcase_error_response(e),
    }
}

#[post("/api/v1/schedules/{id}/toggle")]
async fn toggle_schedule(
    data: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Bytes,
) -> impl Responder {
    let req: ToggleScheduleBody = if body.is_empty() {
        ToggleScheduleBody::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(e) => {
                return HttpResponse::BadRequest().json(serde_json::json!({
                    "error": format!("Invalid JSON body: {e}"),
                    "code": "invalid_request"
                }));
            }
        }
    };

    match data
        .testcases
        .toggle_schedule(&path.into_inner(), req.enabled)
    {
        Ok(rec) => {
            refresh_inventory_metrics(&data);
            HttpResponse::Ok().json(rec)
        }
        Err(e) => testcase_error_response(e),
    }
}

#[get("/api/v1/schedules/{id}/history")]
async fn get_schedule_history(
    data: web::Data<AppState>,
    path: web::Path<String>,
) -> impl Responder {
    match data.testcases.list_schedule_history(&path.into_inner()) {
        Ok(list) => HttpResponse::Ok().json(list),
        Err(e) => testcase_error_response(e),
    }
}

pub fn configure_testcase_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(list_testcases)
        .service(create_testcase)
        .service(verify_story_testcases)
        .service(get_testcase)
        .service(update_testcase)
        .service(delete_testcase)
        .service(list_testcase_versions)
        .service(get_testcase_version)
        .service(run_testcase_endpoint)
        .service(list_testcase_runs)
        .service(list_suites)
        .service(create_suite)
        .service(get_suite)
        .service(update_suite)
        .service(delete_suite)
        .service(run_suite_endpoint)
        .service(list_suite_runs)
        .service(get_suite_run)
        .service(list_schedules)
        .service(create_schedule)
        .service(get_schedule)
        .service(update_schedule)
        .service(delete_schedule)
        .service(toggle_schedule)
        .service(get_schedule_history);
}
