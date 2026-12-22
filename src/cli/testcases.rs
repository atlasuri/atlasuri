use crate::admin::auth::build_http_client_with_bearer;
use crate::admin::server::RunLimiter;
use crate::cli::parser::{ScheduleCommands, SuiteCommands, TestcaseCommands};
use crate::engine::config::StorageConfig;
use crate::engine::storage::{RunListFilter, SqlStore};
use crate::profiles::{ProfileRegistry, SledProfileStore};
use crate::testcases::models::{
    CreateScheduleRequest, CreateSuiteRequest, CreateTestCaseRequest, ScheduleKind, ScheduleTarget,
    TestCaseFilter, TestCaseStatus, UpdateScheduleRequest, UpdateTestCaseRequest,
};
use crate::testcases::store::SledTestCaseStore;
use crate::testcases::suite_runner::{
    RunTestCaseOptions, TestExecutionContext, launch_suite_run, launch_test_case_run,
};
use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::time::{Duration, sleep};

fn resolve_token(auth_token: Option<&str>) -> Option<String> {
    auth_token
        .map(str::to_string)
        .or_else(|| std::env::var("ATLASURI_AUTH_TOKEN").ok())
}

fn open_local_stores(
    data_dir: Option<PathBuf>,
) -> Result<(Arc<SqlStore>, Arc<SledProfileStore>, Arc<SledTestCaseStore>)> {
    let mut cfg = StorageConfig::default();
    if let Some(dir) = data_dir {
        cfg.data_dir = dir;
    }
    let store = Arc::new(SqlStore::new(&cfg)?);
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store))?);
    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    Ok((store, profiles, testcases))
}

fn collect_yaml_files_recursive(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)
        .with_context(|| format!("Failed to read directory '{}'", dir.display()))?
    {
        let path = entry?.path();
        if path.is_dir() {
            files.extend(collect_yaml_files_recursive(&path)?);
        } else if matches!(
            path.extension().and_then(|s| s.to_str()),
            Some("yaml" | "yml")
        ) {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}

async fn print_resp(resp: reqwest::Response) -> Result<()> {
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        bail!("HTTP {}: {}", status.as_u16(), text);
    }
    if let Ok(val) = serde_json::from_str::<Value>(&text) {
        println!("{}", serde_json::to_string_pretty(&val)?);
    } else {
        println!("{text}");
    }
    Ok(())
}

async fn parse_resp_json(resp: reqwest::Response) -> Result<Value> {
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        bail!("HTTP {}: {}", status.as_u16(), text);
    }
    Ok(serde_json::from_str(&text)?)
}

pub async fn handle_testcases_cli(
    server_url: Option<&str>,
    data_dir: Option<PathBuf>,
    auth_token: Option<&str>,
    action: TestcaseCommands,
) -> Result<()> {
    let token = resolve_token(auth_token);

    if let TestcaseCommands::Export { dir, tag } = action {
        let records: Vec<crate::testcases::models::TestCaseRecord> = if let Some(base) = server_url
        {
            let client = build_http_client_with_bearer(token.as_deref())?;
            let mut req = client.get(format!("{}/api/v1/testcases", base.trim_end_matches('/')));
            if let Some(t) = &tag {
                req = req.query(&[("tag", t)]);
            }
            let val = parse_resp_json(req.send().await?).await?;
            serde_json::from_value(val)?
        } else {
            let (_, _, tc_store) = open_local_stores(data_dir)?;
            tc_store.list_test_cases(&TestCaseFilter {
                tag,
                ..Default::default()
            })?
        };
        fs::create_dir_all(&dir)?;
        for rec in &records {
            let rel = rec.namespace.trim_start_matches('/');
            let out_path = dir.join(format!("{rel}.yaml"));
            if let Some(parent) = out_path.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(&out_path, &rec.yaml_content)?;
        }
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "exported": records.len(),
                "dir": dir.display().to_string()
            }))?
        );
        return Ok(());
    }

    if let TestcaseCommands::Import {
        dir,
        tags,
        env,
        status,
        owner,
        story_ref,
        upsert,
    } = action
    {
        let files = collect_yaml_files_recursive(&dir)?;
        let parsed_status = status
            .as_deref()
            .map(str::parse::<TestCaseStatus>)
            .transpose()?;
        let mut created = 0usize;
        let mut updated = 0usize;
        let mut skipped = 0usize;
        let mut errors = Vec::new();

        if let Some(base) = server_url {
            let base = base.trim_end_matches('/');
            let client = build_http_client_with_bearer(token.as_deref())?;
            let existing: Vec<Value> = client
                .get(format!("{base}/api/v1/testcases"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let mut by_ns = std::collections::HashMap::new();
            for item in existing {
                if let (Some(ns), Some(id)) = (
                    item.get("namespace").and_then(|v| v.as_str()),
                    item.get("id").and_then(|v| v.as_str()),
                ) {
                    by_ns.insert(ns.to_string(), id.to_string());
                }
            }
            for f in files {
                let yaml_content = fs::read_to_string(&f)?;
                let req = CreateTestCaseRequest {
                    yaml_content: yaml_content.clone(),
                    name: None,
                    description: None,
                    status: parsed_status,
                    env: env.clone(),
                    tags: tags.clone(),
                    owner: owner.clone(),
                    story_ref: story_ref.clone(),
                    change_note: Some(format!("Imported from {}", f.display())),
                };
                let resp = client
                    .post(format!("{base}/api/v1/testcases"))
                    .json(&req)
                    .send()
                    .await?;
                if resp.status().is_success() {
                    created += 1;
                } else if resp.status() == reqwest::StatusCode::CONFLICT && upsert {
                    if let Ok(plan) = crate::dsl::dsl_parser::TestPlan::from_yaml_str(&yaml_content)
                    {
                        let ns = crate::testcases::models::normalize_test_namespace(&plan.test);
                        if let Some(existing_id) = by_ns.get(&ns) {
                            let up_req = UpdateTestCaseRequest {
                                yaml_content: Some(yaml_content),
                                status: parsed_status,
                                env: env.clone(),
                                tags: (!tags.is_empty()).then(|| tags.clone()),
                                owner: owner.clone(),
                                story_ref: story_ref.clone(),
                                change_note: Some(format!("Re-imported from {}", f.display())),
                                ..Default::default()
                            };
                            let up_resp = client
                                .put(format!("{base}/api/v1/testcases/{existing_id}"))
                                .json(&up_req)
                                .send()
                                .await?;
                            if up_resp.status().is_success() {
                                updated += 1;
                            } else {
                                errors.push(format!(
                                    "{}: {}",
                                    f.display(),
                                    up_resp.text().await.unwrap_or_default()
                                ));
                            }
                            continue;
                        }
                    }
                    skipped += 1;
                } else if resp.status() == reqwest::StatusCode::CONFLICT {
                    skipped += 1;
                } else {
                    errors.push(format!(
                        "{}: {}",
                        f.display(),
                        resp.text().await.unwrap_or_default()
                    ));
                }
            }
        } else {
            let (_, profiles, tc_store) = open_local_stores(data_dir)?;
            let reg = ProfileRegistry::new(Some(profiles), None);
            for f in files {
                let yaml_content = fs::read_to_string(&f)?;
                let req = CreateTestCaseRequest {
                    yaml_content: yaml_content.clone(),
                    name: None,
                    description: None,
                    status: parsed_status,
                    env: env.clone(),
                    tags: tags.clone(),
                    owner: owner.clone(),
                    story_ref: story_ref.clone(),
                    change_note: Some(format!("Imported from {}", f.display())),
                };
                match tc_store.create_test_case(req, Some(&reg)) {
                    Ok(_) => created += 1,
                    Err(crate::testcases::models::TestCaseError::AlreadyExists(_)) if upsert => {
                        let plan = crate::dsl::dsl_parser::TestPlan::from_yaml_str(&yaml_content)?;
                        let existing = tc_store.get_test_case_by_namespace(&plan.test)?;
                        tc_store.update_test_case(
                            &existing.id,
                            UpdateTestCaseRequest {
                                yaml_content: Some(yaml_content),
                                status: parsed_status,
                                env: env.clone(),
                                tags: (!tags.is_empty()).then(|| tags.clone()),
                                owner: owner.clone(),
                                story_ref: story_ref.clone(),
                                change_note: Some(format!("Re-imported from {}", f.display())),
                                ..Default::default()
                            },
                            Some(&reg),
                        )?;
                        updated += 1;
                    }
                    Err(crate::testcases::models::TestCaseError::AlreadyExists(_)) => skipped += 1,
                    Err(e) => errors.push(format!("{}: {e}", f.display())),
                }
            }
        }

        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "created": created,
                "updated": updated,
                "skipped": skipped,
                "errors": errors
            }))?
        );
        if !errors.is_empty() {
            bail!("One or more files failed to import");
        }
        return Ok(());
    }

    if let Some(base) = server_url {
        let base = base.trim_end_matches('/');
        let client = build_http_client_with_bearer(token.as_deref())?;
        match action {
            TestcaseCommands::List {
                namespace_prefix,
                tag,
                status,
                story_ref,
                owner,
                env,
                search,
            } => {
                let mut q = Vec::new();
                for (k, v) in [
                    ("namespace_prefix", namespace_prefix),
                    ("tag", tag),
                    ("status", status),
                    ("story_ref", story_ref),
                    ("owner", owner),
                    ("env", env),
                    ("search", search),
                ] {
                    if let Some(val) = v {
                        q.push((k, val));
                    }
                }
                return print_resp(
                    client
                        .get(format!("{base}/api/v1/testcases"))
                        .query(&q)
                        .send()
                        .await?,
                )
                .await;
            }
            TestcaseCommands::Get { id } => {
                return print_resp(
                    client
                        .get(format!("{base}/api/v1/testcases/{id}"))
                        .send()
                        .await?,
                )
                .await;
            }
            TestcaseCommands::Create {
                file,
                name,
                description,
                status,
                env,
                tags,
                owner,
                story_ref,
            } => {
                let yaml_content = fs::read_to_string(&file)?;
                let parsed_status = status
                    .as_deref()
                    .map(str::parse::<TestCaseStatus>)
                    .transpose()?;
                let req = CreateTestCaseRequest {
                    yaml_content,
                    name,
                    description,
                    status: parsed_status,
                    env,
                    tags,
                    owner,
                    story_ref,
                    change_note: None,
                };
                return print_resp(
                    client
                        .post(format!("{base}/api/v1/testcases"))
                        .json(&req)
                        .send()
                        .await?,
                )
                .await;
            }
            TestcaseCommands::Update {
                id,
                file,
                name,
                status,
                env,
                tags,
                story_ref,
                change_note,
            } => {
                let yaml_content = file.map(|p| fs::read_to_string(&p)).transpose()?;
                let parsed_status = status
                    .as_deref()
                    .map(str::parse::<TestCaseStatus>)
                    .transpose()?;
                let req = UpdateTestCaseRequest {
                    yaml_content,
                    name,
                    status: parsed_status,
                    env,
                    tags: (!tags.is_empty()).then_some(tags),
                    story_ref,
                    change_note,
                    ..Default::default()
                };
                return print_resp(
                    client
                        .put(format!("{base}/api/v1/testcases/{id}"))
                        .json(&req)
                        .send()
                        .await?,
                )
                .await;
            }
            TestcaseCommands::Delete { id, force } => {
                return print_resp(
                    client
                        .delete(format!("{base}/api/v1/testcases/{id}?force={force}"))
                        .send()
                        .await?,
                )
                .await;
            }
            TestcaseCommands::Versions { id } => {
                return print_resp(
                    client
                        .get(format!("{base}/api/v1/testcases/{id}/versions"))
                        .send()
                        .await?,
                )
                .await;
            }
            TestcaseCommands::Run {
                id,
                version,
                env,
                wait,
            } => {
                let submitted = parse_resp_json(
                    client
                        .post(format!("{base}/api/v1/testcases/{id}/run"))
                        .json(&json!({ "version": version, "env": env }))
                        .send()
                        .await?,
                )
                .await?;
                if !wait {
                    println!("{}", serde_json::to_string_pretty(&submitted)?);
                    return Ok(());
                }
                let run_id = submitted["run_id"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("Missing run_id"))?;
                loop {
                    let info = parse_resp_json(
                        client
                            .get(format!("{base}/api/v1/tests/runs/{run_id}"))
                            .send()
                            .await?,
                    )
                    .await?;
                    let st = info["state"].to_string();
                    if st.contains("Completed") || st.contains("Failed") || st.contains("Cancelled")
                    {
                        println!("{}", serde_json::to_string_pretty(&info)?);
                        return Ok(());
                    }
                    sleep(Duration::from_millis(200)).await;
                }
            }
            TestcaseCommands::History { id } => {
                return print_resp(
                    client
                        .get(format!("{base}/api/v1/testcases/{id}/runs"))
                        .send()
                        .await?,
                )
                .await;
            }
            TestcaseCommands::Verify { story_ref, tag } => {
                let mut q = Vec::new();
                if let Some(sr) = story_ref {
                    q.push(("story_ref", sr));
                }
                if let Some(t) = tag {
                    q.push(("tag", t));
                }
                return print_resp(
                    client
                        .get(format!("{base}/api/v1/testcases/verify"))
                        .query(&q)
                        .send()
                        .await?,
                )
                .await;
            }
            TestcaseCommands::Import { .. } | TestcaseCommands::Export { .. } => unreachable!(),
        }
    }

    let (store, profiles, tc_store) = open_local_stores(data_dir)?;
    let reg = ProfileRegistry::new(Some(Arc::clone(&profiles)), None);
    match action {
        TestcaseCommands::List {
            namespace_prefix,
            tag,
            status,
            story_ref,
            owner,
            env,
            search,
        } => {
            let parsed_status = status
                .as_deref()
                .map(str::parse::<TestCaseStatus>)
                .transpose()?;
            let list = tc_store.list_test_cases(&TestCaseFilter {
                namespace_prefix,
                tag,
                status: parsed_status,
                story_ref,
                owner,
                env,
                search,
            })?;
            println!("{}", serde_json::to_string_pretty(&list)?);
        }
        TestcaseCommands::Get { id } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&tc_store.get_test_case(&id)?)?
            );
        }
        TestcaseCommands::Create {
            file,
            name,
            description,
            status,
            env,
            tags,
            owner,
            story_ref,
        } => {
            let yaml_content = fs::read_to_string(&file)?;
            let parsed_status = status
                .as_deref()
                .map(str::parse::<TestCaseStatus>)
                .transpose()?;
            let rec = tc_store.create_test_case(
                CreateTestCaseRequest {
                    yaml_content,
                    name,
                    description,
                    status: parsed_status,
                    env,
                    tags,
                    owner,
                    story_ref,
                    change_note: None,
                },
                Some(&reg),
            )?;
            println!("{}", serde_json::to_string_pretty(&rec)?);
        }
        TestcaseCommands::Update {
            id,
            file,
            name,
            status,
            env,
            tags,
            story_ref,
            change_note,
        } => {
            let yaml_content = file.map(|p| fs::read_to_string(&p)).transpose()?;
            let parsed_status = status
                .as_deref()
                .map(str::parse::<TestCaseStatus>)
                .transpose()?;
            let rec = tc_store.update_test_case(
                &id,
                UpdateTestCaseRequest {
                    yaml_content,
                    name,
                    status: parsed_status,
                    env,
                    tags: (!tags.is_empty()).then_some(tags),
                    story_ref,
                    change_note,
                    ..Default::default()
                },
                Some(&reg),
            )?;
            println!("{}", serde_json::to_string_pretty(&rec)?);
        }
        TestcaseCommands::Delete { id, force } => {
            tc_store.delete_test_case(&id, force)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({ "deleted": true, "id": id }))?
            );
        }
        TestcaseCommands::Versions { id } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&tc_store.list_test_case_versions(&id)?)?
            );
        }
        TestcaseCommands::Run {
            id,
            version,
            env,
            wait: _,
        } => {
            let ctx = TestExecutionContext {
                store: Arc::clone(&store),
                profiles,
                testcases: tc_store,
                limiter: Arc::new(RunLimiter::new(10, 500)),
                prometheus: None,
                run_runtime: Some(crate::engine::manager::multi_thread_runtime_handle()),
            };
            let launched = launch_test_case_run(
                &ctx,
                &id,
                RunTestCaseOptions {
                    version,
                    env,
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;
            let state = launched.handle.await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "run_id": launched.run_id,
                    "namespace": launched.namespace,
                    "test_case_id": launched.test_case_id,
                    "test_case_version": launched.test_case_version,
                    "state": state
                }))?
            );
        }
        TestcaseCommands::History { id } => {
            let page = store.list_runs_paginated(&RunListFilter {
                test_case_id: Some(id),
                limit: Some(100),
                ..Default::default()
            })?;
            println!("{}", serde_json::to_string_pretty(&page)?);
        }
        TestcaseCommands::Verify { story_ref, tag } => {
            let report = tc_store.verify_story_tests(story_ref.as_deref(), tag.as_deref())?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        TestcaseCommands::Import { .. } | TestcaseCommands::Export { .. } => unreachable!(),
    }
    Ok(())
}

pub async fn handle_suites_cli(
    server_url: Option<&str>,
    data_dir: Option<PathBuf>,
    auth_token: Option<&str>,
    action: SuiteCommands,
) -> Result<()> {
    let token = resolve_token(auth_token);
    if let Some(base) = server_url {
        let base = base.trim_end_matches('/');
        let client = build_http_client_with_bearer(token.as_deref())?;
        return match action {
            SuiteCommands::List => {
                print_resp(client.get(format!("{base}/api/v1/suites")).send().await?).await
            }
            SuiteCommands::Create {
                name,
                test_case_ids,
                tag_filter,
                env,
                concurrency,
                fail_fast,
                description,
            } => {
                let req = CreateSuiteRequest {
                    name,
                    description,
                    test_case_ids,
                    tag_filter: (!tag_filter.is_empty()).then_some(tag_filter),
                    env,
                    concurrency,
                    fail_fast: Some(fail_fast),
                    owner: None,
                };
                print_resp(
                    client
                        .post(format!("{base}/api/v1/suites"))
                        .json(&req)
                        .send()
                        .await?,
                )
                .await
            }
            SuiteCommands::Get { id } => {
                print_resp(
                    client
                        .get(format!("{base}/api/v1/suites/{id}"))
                        .send()
                        .await?,
                )
                .await
            }
            SuiteCommands::Delete { id, force } => {
                print_resp(
                    client
                        .delete(format!("{base}/api/v1/suites/{id}?force={force}"))
                        .send()
                        .await?,
                )
                .await
            }
            SuiteCommands::Run { id, env, wait } => {
                let init = parse_resp_json(
                    client
                        .post(format!("{base}/api/v1/suites/{id}/run"))
                        .json(&json!({ "env": env }))
                        .send()
                        .await?,
                )
                .await?;
                if !wait {
                    println!("{}", serde_json::to_string_pretty(&init)?);
                    return Ok(());
                }
                let sr_id = init["suite_run_id"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("Missing suite_run_id"))?;
                loop {
                    let rec = parse_resp_json(
                        client
                            .get(format!("{base}/api/v1/suite-runs/{sr_id}"))
                            .send()
                            .await?,
                    )
                    .await?;
                    if rec["state"].as_str() != Some("running") {
                        println!("{}", serde_json::to_string_pretty(&rec)?);
                        return Ok(());
                    }
                    sleep(Duration::from_millis(200)).await;
                }
            }
            SuiteCommands::Runs { suite_id } => {
                let mut req = client.get(format!("{base}/api/v1/suite-runs"));
                if let Some(sid) = suite_id {
                    req = req.query(&[("suite_id", sid)]);
                }
                print_resp(req.send().await?).await
            }
        };
    }

    let (store, profiles, tc_store) = open_local_stores(data_dir)?;
    match action {
        SuiteCommands::List => println!(
            "{}",
            serde_json::to_string_pretty(&tc_store.list_suites()?)?
        ),
        SuiteCommands::Create {
            name,
            test_case_ids,
            tag_filter,
            env,
            concurrency,
            fail_fast,
            description,
        } => {
            let suite = tc_store.create_suite(CreateSuiteRequest {
                name,
                description,
                test_case_ids,
                tag_filter: (!tag_filter.is_empty()).then_some(tag_filter),
                env,
                concurrency,
                fail_fast: Some(fail_fast),
                owner: None,
            })?;
            println!("{}", serde_json::to_string_pretty(&suite)?);
        }
        SuiteCommands::Get { id } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&tc_store.get_suite(&id)?)?
            );
        }
        SuiteCommands::Delete { id, force } => {
            tc_store.delete_suite(&id, force)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({ "deleted": true, "id": id }))?
            );
        }
        SuiteCommands::Run { id, env, wait: _ } => {
            let suite = tc_store.get_suite(&id)?;
            let ctx = TestExecutionContext {
                store,
                profiles,
                testcases: tc_store,
                limiter: Arc::new(RunLimiter::new(10, 500)),
                prometheus: None,
                run_runtime: Some(crate::engine::manager::multi_thread_runtime_handle()),
            };
            let (_, handle) = launch_suite_run(&ctx, &suite, env, None)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let final_rec = handle.await?;
            println!("{}", serde_json::to_string_pretty(&final_rec)?);
        }
        SuiteCommands::Runs { suite_id } => {
            let runs = tc_store.list_suite_runs(suite_id.as_deref())?;
            println!("{}", serde_json::to_string_pretty(&runs)?);
        }
    }
    Ok(())
}

pub async fn handle_schedules_cli(
    server_url: Option<&str>,
    data_dir: Option<PathBuf>,
    auth_token: Option<&str>,
    action: ScheduleCommands,
) -> Result<()> {
    let token = resolve_token(auth_token);
    if let Some(base) = server_url {
        let base = base.trim_end_matches('/');
        let client = build_http_client_with_bearer(token.as_deref())?;
        return match action {
            ScheduleCommands::List => {
                print_resp(
                    client
                        .get(format!("{base}/api/v1/schedules"))
                        .send()
                        .await?,
                )
                .await
            }
            ScheduleCommands::Create {
                name,
                test_case_id,
                suite_id,
                cron,
                run_at,
                timezone,
                env,
                disabled,
            } => {
                let target = match (test_case_id, suite_id) {
                    (Some(tc), None) => ScheduleTarget::TestCase { test_case_id: tc },
                    (None, Some(sid)) => ScheduleTarget::Suite { suite_id: sid },
                    _ => bail!("Specify exactly one of --test-case-id or --suite-id"),
                };
                let kind = match (cron, run_at) {
                    (Some(expression), None) => ScheduleKind::Cron { expression },
                    (None, Some(ts)) => ScheduleKind::Once {
                        run_at: DateTime::parse_from_rfc3339(&ts)?.with_timezone(&Utc),
                    },
                    _ => bail!("Specify exactly one of --cron or --run-at"),
                };
                let req = CreateScheduleRequest {
                    name,
                    target,
                    kind,
                    timezone: Some(timezone),
                    env_override: env,
                    enabled: Some(!disabled),
                };
                print_resp(
                    client
                        .post(format!("{base}/api/v1/schedules"))
                        .json(&req)
                        .send()
                        .await?,
                )
                .await
            }
            ScheduleCommands::Get { id } => {
                print_resp(
                    client
                        .get(format!("{base}/api/v1/schedules/{id}"))
                        .send()
                        .await?,
                )
                .await
            }
            ScheduleCommands::Update {
                id,
                name,
                test_case_id,
                suite_id,
                cron,
                run_at,
                timezone,
                env,
                enabled,
            } => {
                let target = match (test_case_id, suite_id) {
                    (Some(tc), None) => Some(ScheduleTarget::TestCase { test_case_id: tc }),
                    (None, Some(sid)) => Some(ScheduleTarget::Suite { suite_id: sid }),
                    (None, None) => None,
                    _ => bail!("Specify at most one of --test-case-id or --suite-id"),
                };
                let kind = match (cron, run_at) {
                    (Some(expression), None) => Some(ScheduleKind::Cron { expression }),
                    (None, Some(ts)) => Some(ScheduleKind::Once {
                        run_at: DateTime::parse_from_rfc3339(&ts)?.with_timezone(&Utc),
                    }),
                    (None, None) => None,
                    _ => bail!("Specify at most one of --cron or --run-at"),
                };
                let req = UpdateScheduleRequest {
                    name,
                    target,
                    kind,
                    timezone,
                    env_override: env,
                    enabled,
                };
                print_resp(
                    client
                        .put(format!("{base}/api/v1/schedules/{id}"))
                        .json(&req)
                        .send()
                        .await?,
                )
                .await
            }
            ScheduleCommands::Pause { id } => {
                print_resp(
                    client
                        .post(format!("{base}/api/v1/schedules/{id}/toggle"))
                        .json(&json!({ "enabled": false }))
                        .send()
                        .await?,
                )
                .await
            }
            ScheduleCommands::Resume { id } => {
                print_resp(
                    client
                        .post(format!("{base}/api/v1/schedules/{id}/toggle"))
                        .json(&json!({ "enabled": true }))
                        .send()
                        .await?,
                )
                .await
            }
            ScheduleCommands::Delete { id } => {
                print_resp(
                    client
                        .delete(format!("{base}/api/v1/schedules/{id}"))
                        .send()
                        .await?,
                )
                .await
            }
            ScheduleCommands::History { id } => {
                print_resp(
                    client
                        .get(format!("{base}/api/v1/schedules/{id}/history"))
                        .send()
                        .await?,
                )
                .await
            }
        };
    }

    let (_, _, tc_store) = open_local_stores(data_dir)?;
    match action {
        ScheduleCommands::List => {
            println!(
                "{}",
                serde_json::to_string_pretty(&tc_store.list_schedules()?)?
            );
        }
        ScheduleCommands::Create {
            name,
            test_case_id,
            suite_id,
            cron,
            run_at,
            timezone,
            env,
            disabled,
        } => {
            let target = match (test_case_id, suite_id) {
                (Some(tc), None) => ScheduleTarget::TestCase { test_case_id: tc },
                (None, Some(sid)) => ScheduleTarget::Suite { suite_id: sid },
                _ => bail!("Specify exactly one of --test-case-id or --suite-id"),
            };
            let kind = match (cron, run_at) {
                (Some(expression), None) => ScheduleKind::Cron { expression },
                (None, Some(ts)) => ScheduleKind::Once {
                    run_at: DateTime::parse_from_rfc3339(&ts)?.with_timezone(&Utc),
                },
                _ => bail!("Specify exactly one of --cron or --run-at"),
            };
            let rec = tc_store.create_schedule(CreateScheduleRequest {
                name,
                target,
                kind,
                timezone: Some(timezone),
                env_override: env,
                enabled: Some(!disabled),
            })?;
            println!("{}", serde_json::to_string_pretty(&rec)?);
        }
        ScheduleCommands::Get { id } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&tc_store.get_schedule(&id)?)?
            );
        }
        ScheduleCommands::Update {
            id,
            name,
            test_case_id,
            suite_id,
            cron,
            run_at,
            timezone,
            env,
            enabled,
        } => {
            let target = match (test_case_id, suite_id) {
                (Some(tc), None) => Some(ScheduleTarget::TestCase { test_case_id: tc }),
                (None, Some(sid)) => Some(ScheduleTarget::Suite { suite_id: sid }),
                (None, None) => None,
                _ => bail!("Specify at most one of --test-case-id or --suite-id"),
            };
            let kind = match (cron, run_at) {
                (Some(expression), None) => Some(ScheduleKind::Cron { expression }),
                (None, Some(ts)) => Some(ScheduleKind::Once {
                    run_at: DateTime::parse_from_rfc3339(&ts)?.with_timezone(&Utc),
                }),
                (None, None) => None,
                _ => bail!("Specify at most one of --cron or --run-at"),
            };
            let rec = tc_store.update_schedule(
                &id,
                UpdateScheduleRequest {
                    name,
                    target,
                    kind,
                    timezone,
                    env_override: env,
                    enabled,
                },
            )?;
            println!("{}", serde_json::to_string_pretty(&rec)?);
        }
        ScheduleCommands::Pause { id } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&tc_store.toggle_schedule(&id, Some(false))?)?
            );
        }
        ScheduleCommands::Resume { id } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&tc_store.toggle_schedule(&id, Some(true))?)?
            );
        }
        ScheduleCommands::Delete { id } => {
            tc_store.delete_schedule(&id)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({ "deleted": true, "id": id }))?
            );
        }
        ScheduleCommands::History { id } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&tc_store.list_schedule_history(&id)?)?
            );
        }
    }
    Ok(())
}
