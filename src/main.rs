use anyhow::{Context as _, Result};
use clap::Parser;
use cli::parser::{Cli, Commands, McpTransportArg, OutputFormat, ProfileCommands};
use engine::compiler::{prepare_execution_plan, scrub_plan_for_storage};
use engine::config::StorageConfig;
use engine::manager::RunManager;
use engine::state::{RunOperationalStats, RunState, StepResult};
use engine::storage::SqlStore;
use mcp::server::{McpBackend, McpServer, McpTransport};
use metrics::summarize_results_with_meta;
use profiles::{
    AuthProfile, ConnectionProfile, FileProfileLoader, ProfileKind, ProfileRegistry,
    SledProfileStore, TlsProfile, VariableProfile, VariableValue,
};
use std::fs;
use std::process;
use std::sync::Arc;

#[cfg(all(feature = "profiling-heap", not(target_env = "msvc")))]
#[global_allocator]
static GLOBAL: hotpath::CountingAllocator<tikv_jemallocator::Jemalloc> =
    hotpath::CountingAllocator::with(tikv_jemallocator::Jemalloc);

#[cfg(not(all(feature = "profiling-heap", not(target_env = "msvc"))))]
#[global_allocator]
static GLOBAL: hotpath::CountingAllocator = hotpath::CountingAllocator::new();

pub mod admin;
pub mod cli;
pub mod cluster;
pub mod dsl;
pub mod engine;
pub mod mcp;
pub mod metrics;
pub mod profiles;
pub mod protocols;
pub mod simulator;
pub mod telemetry;
pub mod testcases;

struct EphemeralDir(std::path::PathBuf);

impl EphemeralDir {
    fn new() -> Result<Self> {
        let path = std::env::temp_dir().join(format!("atlasuri-run-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&path)?;
        Ok(Self(path))
    }
}

impl Drop for EphemeralDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    // CRITICAL: When MCP runs over stdio, stdout is reserved strictly for JSON-RPC frames.
    let is_stdio_mcp = matches!(
        cli.command,
        Commands::Mcp {
            transport: McpTransportArg::Stdio,
            ..
        }
    );

    let mut hotpath_builder =
        hotpath::HotpathGuardBuilder::new("atlasuri").percentiles(&[50.0, 95.0, 99.0]);
    if is_stdio_mcp || matches!(cli.command, Commands::Validate { .. }) {
        hotpath_builder = hotpath_builder.format(hotpath::Format::None);
    }
    let _hotpath_guard = hotpath_builder.build();
    hotpath::tokio_runtime!();

    let defaults = telemetry::TelemetryConfig::default();
    let log_format = match cli.log_format {
        Some(cli::parser::LogFormatArg::Json) => telemetry::LogFormat::Json,
        Some(cli::parser::LogFormatArg::Text) => telemetry::LogFormat::Text,
        None => defaults.log_format,
    };
    let telemetry_guard = telemetry::init_telemetry(telemetry::TelemetryConfig {
        service_name: defaults.service_name,
        log_format,
        writer: if is_stdio_mcp || matches!(cli.command, Commands::Validate { .. }) {
            telemetry::LogWriter::Stderr
        } else {
            telemetry::LogWriter::Stdout
        },
        otlp_endpoint: cli.otlp_endpoint.clone().or(defaults.otlp_endpoint),
        tokio_console: cli.tokio_console || defaults.tokio_console,
    })?;

    match cli.command {
        Commands::Run {
            plan,
            format,
            data_dir,
            strict_vars,
            profiles: profiles_path,
            env: env_override,
        } => {
            let raw_yaml = std::fs::read_to_string(&plan)?;
            let file_overlay = load_cli_profiles_overlay(profiles_path.as_deref())?;

            let _ephemeral_guard;
            let mut config = StorageConfig::from_env_checked().map_err(anyhow::Error::msg)?;
            if let Some(dir) = data_dir {
                config.data_dir = dir;
            } else {
                let temp = EphemeralDir::new()?;
                config.data_dir = temp.0.clone();
                _ephemeral_guard = temp;
            }

            let store = Arc::new(SqlStore::connect(&config).await?);
            let sql_profiles = Arc::new(SledProfileStore::new(store.clone())?);
            let profile_registry = Arc::new(ProfileRegistry::new(Some(sql_profiles), file_overlay));

            let strict_override = strict_vars.then_some(true);
            let (_test_plan, exec_plan, resolved_vars) = prepare_execution_plan(
                &raw_yaml,
                env_override.as_deref(),
                strict_override,
                &profile_registry,
            )
            .await?;

            for warning in &exec_plan.warnings {
                eprintln!("Warning [{}]: {}", warning.code, warning.message);
            }

            let run_id = exec_plan.run_id.clone();
            let namespace = exec_plan.namespace.clone();
            let storage_plan = scrub_plan_for_storage(&exec_plan, &resolved_vars.secret_values);

            store.store_run(&run_id, &serde_json::to_string(&storage_plan)?)?;
            let scrubbed_yaml = crate::engine::context::scrub_secret_substrings(
                &raw_yaml,
                &resolved_vars.secret_values,
            );
            store.store_run_yaml(&run_id, &scrubbed_yaml)?;
            store.set_run_state(&run_id, &serde_json::to_string(&RunState::Submitted)?)?;

            let manager = RunManager::new(exec_plan, store.clone())
                .with_profiles(profile_registry)
                .with_resolved_variables(Arc::new(resolved_vars));
            manager.execute().await?;

            let raw_state = store
                .get_run_state(&run_id)?
                .unwrap_or_else(|| "\"Unknown\"".to_string());
            let run_state: RunState =
                serde_json::from_str(&raw_state).unwrap_or(RunState::Failed(raw_state));
            let meta_opt: Option<RunOperationalStats> = store
                .get_run_meta(&run_id)?
                .and_then(|raw| serde_json::from_str(&raw).ok());
            let parsed_results: Vec<StepResult> = store
                .get_run_results(&run_id)?
                .into_iter()
                .filter_map(|r| serde_json::from_str(&r).ok())
                .collect();
            let summary: crate::metrics::RunSummary = if let Ok(Some(raw_summary)) =
                store.get_run_summary(&run_id)
                && let Ok(parsed_summary) = serde_json::from_str(&raw_summary)
            {
                parsed_summary
            } else {
                summarize_results_with_meta(&parsed_results, meta_opt.as_ref())
            };

            let failed = matches!(run_state, RunState::Failed(_))
                || summary.business_rules.iter().any(|r| !r.passed)
                || (summary.business_rules.is_empty() && summary.unrecovered_failures > 0);

            match format {
                OutputFormat::Json => {
                    let payload = serde_json::json!({
                        "run_id": run_id,
                        "namespace": namespace,
                        "state": run_state,
                        "started_at": summary.started_at,
                        "completed_at": summary.completed_at,
                        "elapsed_ms": summary.elapsed_ms,
                        "resources": summary.resources,
                        "vu_stats": summary.vu_stats,
                        "summary": summary,
                        "results": parsed_results,
                    });
                    println!("{}", serde_json::to_string_pretty(&payload)?);
                }
                OutputFormat::Pretty => {
                    println!("Run ID:    {}", run_id);
                    println!("Namespace: {}", namespace);
                    println!("State:     {:?}", run_state);
                    if let Some(elapsed) = summary.elapsed_ms {
                        println!(
                            "Duration:  {}ms (throughput={:.2} steps/sec)",
                            elapsed,
                            summary.throughput_steps_per_sec.unwrap_or(0.0)
                        );
                    }
                    println!(
                        "Steps:     {} total | {} passed | {} failed ({} unrecovered, {:.1}% attempt error rate)",
                        summary.total_steps,
                        summary.passed_steps,
                        summary.failed_steps,
                        summary.unrecovered_failures,
                        summary.error_rate * 100.0
                    );
                    println!(
                        "Latency:   min={}ms avg={:.1}ms p50={}ms p95={}ms p99={}ms max={}ms",
                        summary.min_latency_ms,
                        summary.avg_latency_ms,
                        summary.p50_latency_ms,
                        summary.p95_latency_ms,
                        summary.p99_latency_ms,
                        summary.max_latency_ms
                    );
                    if let Some(res) = &summary.resources {
                        println!(
                            "Resources: cpu avg={:.1}% peak={:.1}% | rss avg={:.1}MB peak={:.1}MB | net rx={}B tx={}B",
                            res.avg_cpu_pct,
                            res.peak_cpu_pct,
                            res.avg_rss_mb,
                            res.peak_rss_mb,
                            res.net_rx_bytes,
                            res.net_tx_bytes
                        );
                    }
                    if !summary.custom_metrics.is_empty() {
                        println!("Custom Metrics:");
                        for cm in &summary.custom_metrics {
                            println!(
                                "  - {}: count={} sum={:.2} avg={:.4} min={:.2} max={:.2}",
                                cm.name, cm.count, cm.sum, cm.avg, cm.min, cm.max
                            );
                        }
                    }
                    if !summary.business_rules.is_empty() {
                        println!("Business Rules:");
                        for br in &summary.business_rules {
                            let status = if br.passed { "PASS" } else { "FAIL" };
                            println!(
                                "  - [{}] {} (actual={:?}, op={:?}, threshold={:?}{})",
                                status,
                                br.name,
                                br.actual_value,
                                br.operator,
                                br.threshold,
                                br.error
                                    .as_deref()
                                    .map(|e| format!(", error={e}"))
                                    .unwrap_or_default()
                            );
                        }
                    }
                    if !summary.failures.is_empty() {
                        println!("Failures:");
                        for f in &summary.failures {
                            println!(
                                "  - [VU {}] {} (attempt {}): {}",
                                f.vu_id, f.step_name, f.retry_attempt, f.reason
                            );
                        }
                    }
                }
            }

            if failed {
                drop(telemetry_guard);
                process::exit(1);
            }
        }
        Commands::Validate {
            probe,
            probe_timeout,
            plan,
            profiles: profiles_path,
            env: env_override,
        } => {
            let content = fs::read_to_string(&plan)?;
            let file_overlay = load_cli_profiles_overlay(profiles_path.as_deref())?;

            let registry = ProfileRegistry::new(None, file_overlay);
            let validation = engine::probe::validate_plan(
                &content,
                env_override.as_deref(),
                &registry,
                None,
                probe,
                probe_timeout.as_deref(),
            )
            .await;
            let valid = validation["valid"].as_bool().unwrap_or(false);

            println!("{}", serde_json::to_string_pretty(&validation)?);
            if !valid {
                drop(telemetry_guard);
                process::exit(1);
            }
        }
        Commands::Mcp {
            transport,
            host,
            port,
            server,
            data_dir,
            auth_token,
        } => {
            let effective_token = auth_token.or_else(|| std::env::var("ATLASURI_AUTH_TOKEN").ok());
            let transport_cfg = match transport {
                McpTransportArg::Sse | McpTransportArg::StreamableHttp => {
                    McpTransport::Sse { host, port }
                }
                McpTransportArg::Stdio => McpTransport::Stdio,
            };

            let backend = if let Some(server_url) = server {
                McpBackend::Remote {
                    server_url,
                    client: admin::auth::build_http_client_with_bearer(effective_token.as_deref())?,
                }
            } else {
                let mut config = StorageConfig::from_env_checked().map_err(anyhow::Error::msg)?;
                if let Some(dir) = data_dir {
                    config.data_dir = dir;
                }
                let store = Arc::new(SqlStore::connect(&config).await?);
                let profiles = Arc::new(SledProfileStore::new(store.clone())?);
                let testcases = Arc::new(testcases::store::SledTestCaseStore::new(store.clone()));
                let limiter = Arc::new(admin::server::RunLimiter::new(
                    config.max_concurrent_runs,
                    config.max_active_vus,
                ));
                McpBackend::Embedded {
                    store,
                    profiles,
                    testcases,
                    limiter,
                    prometheus: None,
                }
            };

            let mcp_auth = Arc::new(admin::auth::ServerAuthConfig::from_env_and_cli(
                effective_token,
                None,
                None,
            )?);
            let mcp_server = McpServer::new(transport_cfg, backend).with_auth(mcp_auth);
            mcp_server.start().await?;
        }
        Commands::Server {
            host,
            port,
            mcp_port,
            no_mcp,
            database_url,
            db_max_connections,
            data_dir,
            max_concurrent_runs,
            max_active_vus,
            profiles,
            auth_token,
            oidc_issuer,
            oidc_audience,
            retention_ttl,
            retention_max_runs,
            retention_sweep_interval,
            manager_only,
            grpc_port,
            worker_token,
            manager_id,
            live_stats_interval,
        } => {
            let mut config = StorageConfig::from_env_checked().map_err(anyhow::Error::msg)?;
            StorageConfig::validate_startup_concurrency_env().map_err(|e| anyhow::anyhow!(e))?;
            StorageConfig::validate_startup_db_env().map_err(|e| anyhow::anyhow!(e))?;
            config.live_stats_interval = match live_stats_interval {
                Some(raw) => engine::config::LiveStatsInterval::parse(&raw)
                    .map_err(|e| anyhow::anyhow!(e))?,
                None => {
                    engine::config::LiveStatsInterval::from_env().map_err(|e| anyhow::anyhow!(e))?
                }
            };
            if let Some(url) = database_url {
                let trimmed = url.trim().to_string();
                config.database_url = if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed)
                };
            }
            if let Some(max_conns) = db_max_connections {
                engine::config::validate_db_max_connections(max_conns)
                    .map_err(|e| anyhow::anyhow!(e))?;
                config.db_max_connections = max_conns;
                config.db_max_connections_override = true;
            }
            if let Some(dir) = data_dir {
                config.data_dir = dir;
            }
            if let Some(max_runs) = max_concurrent_runs {
                engine::config::validate_concurrency_limits(
                    max_runs,
                    engine::config::DEFAULT_MAX_ACTIVE_VUS,
                )
                .map_err(|e| anyhow::anyhow!(e))?;
                config.max_concurrent_runs = max_runs;
                config.max_concurrent_runs_override = true;
            }
            if let Some(max_vus) = max_active_vus {
                engine::config::validate_concurrency_limits(
                    engine::config::DEFAULT_MAX_CONCURRENT_RUNS,
                    max_vus,
                )
                .map_err(|e| anyhow::anyhow!(e))?;
                config.max_active_vus = max_vus;
                config.max_active_vus_override = true;
            }
            if let Some(ttl_str) = retention_ttl {
                config.retention_ttl = engine::config::parse_retention_ttl(&ttl_str)
                    .map_err(|e| anyhow::anyhow!(e))?;
            } else if let Ok(env_ttl) = std::env::var("ATLASURI_RETENTION_TTL") {
                config.retention_ttl = engine::config::parse_retention_ttl(&env_ttl)
                    .map_err(|e| anyhow::anyhow!(e))?;
            }
            if let Some(max_ret) = retention_max_runs {
                config.retention_max_runs = if max_ret == 0 { None } else { Some(max_ret) };
            }
            if let Some(sweep_str) = retention_sweep_interval {
                let d = engine::config::parse_duration(&sweep_str).ok_or_else(|| {
                    anyhow::anyhow!("invalid --retention-sweep-interval '{}'", sweep_str)
                })?;
                if d.is_zero() {
                    anyhow::bail!("--retention-sweep-interval must be > 0");
                }
                config.retention_sweep_interval = d;
            }

            let server_auth = Arc::new(admin::auth::ServerAuthConfig::from_env_and_cli(
                auth_token,
                oidc_issuer,
                oidc_audience,
            )?);

            if let Some(profiles_path) = profiles {
                let overlay = FileProfileLoader::load_file(&profiles_path)?;
                let temp_store = Arc::new(SqlStore::connect(&config).await?);
                let profile_store = SledProfileStore::new(Arc::clone(&temp_store))?;
                overlay.seed_into_store(&profile_store)?;
                temp_store.flush()?;
            }

            let effective_manager_id = manager_id
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    std::env::var("ATLASURI_MANAGER_ID")
                        .ok()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or_else(cluster::default_manager_id);
            let effective_worker_token = worker_token
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    std::env::var("ATLASURI_WORKER_TOKEN")
                        .ok()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                });
            let cluster_cfg = cluster::ClusterServerConfig {
                manager_id: effective_manager_id,
                manager_only,
                grpc_port,
                worker_token: effective_worker_token,
                embedded_worker_max_vus: config.max_active_vus,
            };

            let embedded_mcp = if no_mcp { None } else { Some(mcp_port) };
            admin::server::start_admin_server(
                host,
                port,
                config,
                embedded_mcp,
                server_auth,
                cluster_cfg,
            )
            .await?;
        }
        Commands::Worker {
            manager,
            max_vus,
            worker_token,
            worker_id,
            debug_port,
            debug_host,
            tags,
        } => {
            let manager_url = manager
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    std::env::var("ATLASURI_MANAGER_URL")
                        .ok()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                })
                .ok_or_else(|| {
                    anyhow::anyhow!("--manager <URL> (or ATLASURI_MANAGER_URL) is required")
                })?;
            let resolved_max_vus = max_vus
                .or_else(|| {
                    std::env::var("ATLASURI_WORKER_MAX_VUS")
                        .ok()
                        .and_then(|s| s.trim().parse::<u32>().ok())
                })
                .unwrap_or(100)
                .max(1);
            let mut cfg = cluster::worker_agent::WorkerAgentConfig::remote_default(
                manager_url,
                resolved_max_vus,
            );
            if let Some(id) = worker_id
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    std::env::var("ATLASURI_WORKER_ID")
                        .ok()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                })
            {
                cfg.worker_id = id;
            }
            cfg.worker_token = worker_token
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    std::env::var("ATLASURI_WORKER_TOKEN")
                        .ok()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                });
            cfg.debug_port = debug_port.or_else(|| {
                std::env::var("ATLASURI_WORKER_DEBUG_PORT")
                    .ok()
                    .and_then(|s| s.trim().parse::<u16>().ok())
            });
            if let Ok(env_host) = std::env::var("ATLASURI_WORKER_DEBUG_HOST")
                && !env_host.trim().is_empty()
                && debug_host == "127.0.0.1"
            {
                cfg.debug_host = env_host.trim().to_string();
            } else {
                cfg.debug_host = debug_host;
            }
            let raw_tags: Vec<String> = if !tags.is_empty() {
                tags
            } else if let Ok(env_tags) = std::env::var("ATLASURI_WORKER_TAGS") {
                env_tags
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            } else {
                Vec::new()
            };
            for pair in raw_tags {
                let Some((k, v)) = pair.split_once('=') else {
                    anyhow::bail!("Invalid --tags entry '{pair}': expected KEY=VALUE");
                };
                let key = k.trim();
                let val = v.trim();
                if key.is_empty() || val.is_empty() {
                    anyhow::bail!("Invalid --tags entry '{pair}': key and value must be non-empty");
                }
                cfg.tags.insert(key.to_string(), val.to_string());
            }

            let cancel = tokio_util::sync::CancellationToken::new();
            let cancel_sig = cancel.clone();
            tokio::spawn(async move {
                #[cfg(unix)]
                {
                    let mut sigterm =
                        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                            .ok();
                    tokio::select! {
                        _ = tokio::signal::ctrl_c() => {}
                        _ = async {
                            if let Some(ref mut s) = sigterm {
                                let _ = s.recv().await;
                            } else {
                                std::future::pending::<()>().await;
                            }
                        } => {}
                    }
                }
                #[cfg(not(unix))]
                {
                    let _ = tokio::signal::ctrl_c().await;
                }
                cancel_sig.cancel();
            });

            let agent = cluster::worker_agent::WorkerAgent::new(cfg);
            agent.run(cancel).await?;
        }
        Commands::Provisioner { mode } => {
            match mode {
                cli::parser::ProvisionerCommands::Local {
                    listen,
                    manager,
                    worker_max_vus,
                    min_workers,
                    max_workers,
                    webhook_secret,
                    worker_token,
                    pool,
                    allow_active_eviction,
                } => {
                    let cfg = cluster::provisioner::ProvisionerConfig {
                        listen,
                        manager_url: manager,
                        worker_max_vus: worker_max_vus.max(1),
                        min_workers,
                        max_workers: max_workers.max(min_workers),
                        webhook_secret: webhook_secret
                            .filter(|s| !s.trim().is_empty())
                            .or_else(|| {
                                std::env::var("ATLASURI_SCALE_WEBHOOK_SECRET")
                                    .ok()
                                    .filter(|s| !s.trim().is_empty())
                            }),
                        worker_token: worker_token
                            .filter(|s| !s.trim().is_empty())
                            .or_else(|| {
                                std::env::var("ATLASURI_WORKER_TOKEN")
                                    .ok()
                                    .filter(|s| !s.trim().is_empty())
                            }),
                        pool: pool.filter(|s| !s.trim().is_empty()),
                        allow_active_eviction,
                    };
                    let backend = Arc::new(
                        cluster::provisioner::LocalProcessBackend::from_current_exe()?,
                    );
                    cluster::provisioner::run_provisioner_server(cfg, backend).await?;
                }
                cli::parser::ProvisionerCommands::Podman {
                    listen,
                    manager,
                    image,
                    network,
                    cpu_limit,
                    memory_limit,
                    worker_max_vus,
                    min_workers,
                    max_workers,
                    webhook_secret,
                    worker_token,
                    pool,
                    allow_active_eviction,
                } => {
                    let cfg = cluster::provisioner::ProvisionerConfig {
                        listen,
                        manager_url: manager,
                        worker_max_vus: worker_max_vus.max(1),
                        min_workers,
                        max_workers: max_workers.max(min_workers),
                        webhook_secret: webhook_secret
                            .filter(|s| !s.trim().is_empty())
                            .or_else(|| {
                                std::env::var("ATLASURI_SCALE_WEBHOOK_SECRET")
                                    .ok()
                                    .filter(|s| !s.trim().is_empty())
                            }),
                        worker_token: worker_token
                            .filter(|s| !s.trim().is_empty())
                            .or_else(|| {
                                std::env::var("ATLASURI_WORKER_TOKEN")
                                    .ok()
                                    .filter(|s| !s.trim().is_empty())
                            }),
                        pool: pool.filter(|s| !s.trim().is_empty()),
                        allow_active_eviction,
                    };
                    let backend = Arc::new(cluster::provisioner::PodmanContainerBackend::new(
                        cluster::provisioner::PodmanBackendConfig {
                            image,
                            network,
                            cpu_limit,
                            memory_limit,
                        },
                    ));
                    cluster::provisioner::run_provisioner_server(cfg, backend).await?;
                }
            }
        }
        Commands::Profiles {
            server,
            data_dir,
            auth_token,
            action,
        } => {
            if let Err(err) =
                handle_profiles_cli(server.as_deref(), data_dir, auth_token.as_deref(), action)
                    .await
            {
                eprintln!("Error: {err}");
                drop(telemetry_guard);
                process::exit(1);
            }
        }
        Commands::Testcases {
            server,
            data_dir,
            auth_token,
            action,
        } => {
            if let Err(err) = cli::testcases::handle_testcases_cli(
                server.as_deref(),
                data_dir,
                auth_token.as_deref(),
                action,
            )
            .await
            {
                eprintln!("Error: {err}");
                drop(telemetry_guard);
                process::exit(1);
            }
        }
        Commands::Suites {
            server,
            data_dir,
            auth_token,
            action,
        } => {
            if let Err(err) = cli::testcases::handle_suites_cli(
                server.as_deref(),
                data_dir,
                auth_token.as_deref(),
                action,
            )
            .await
            {
                eprintln!("Error: {err}");
                drop(telemetry_guard);
                process::exit(1);
            }
        }
        Commands::Schedules {
            server,
            data_dir,
            auth_token,
            action,
        } => {
            if let Err(err) = cli::testcases::handle_schedules_cli(
                server.as_deref(),
                data_dir,
                auth_token.as_deref(),
                action,
            )
            .await
            {
                eprintln!("Error: {err}");
                drop(telemetry_guard);
                process::exit(1);
            }
        }
    }

    Ok(())
}

fn load_cli_profiles_overlay(
    explicit: Option<&std::path::Path>,
) -> Result<Option<Arc<profiles::FileProfilesOverlay>>> {
    if let Some(path) = explicit {
        let overlay = FileProfileLoader::load_file(path)
            .with_context(|| format!("Failed to load profiles from '{}'", path.display()))?;
        return Ok(Some(Arc::new(overlay)));
    }
    Ok(FileProfileLoader::load_default_user_file()?.map(Arc::new))
}

fn parse_profile_spec_file<T: serde::de::DeserializeOwned>(path: &std::path::Path) -> Result<T> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("Failed to read profile spec '{}'", path.display()))?;
    let trimmed = raw.trim_start();
    if trimmed.starts_with('{') {
        serde_json::from_str::<T>(&raw)
            .with_context(|| format!("Invalid JSON profile spec in '{}'", path.display()))
    } else {
        serde_yaml::from_str::<T>(&raw)
            .with_context(|| format!("Invalid YAML profile spec in '{}'", path.display()))
    }
}

async fn handle_profiles_cli(
    server_url: Option<&str>,
    data_dir: Option<std::path::PathBuf>,
    auth_token: Option<&str>,
    action: ProfileCommands,
) -> Result<()> {
    let resolved_token = auth_token
        .map(str::to_string)
        .or_else(|| std::env::var("ATLASURI_AUTH_TOKEN").ok());
    if let ProfileCommands::ValidateTls {
        file,
        ca_cert,
        client_cert,
        client_key,
        domain_name,
        insecure_skip_verify,
    } = action
    {
        let tls = if let Some(path) = file {
            parse_profile_spec_file::<TlsProfile>(&path)?
        } else {
            TlsProfile {
                ca_cert_path: ca_cert,
                client_cert_path: client_cert,
                client_key_path: client_key,
                domain_name,
                insecure_skip_verify: insecure_skip_verify.then_some(true),
                ..Default::default()
            }
        };
        if let Some(base) = server_url {
            let client = admin::auth::build_http_client_with_bearer(resolved_token.as_deref())?;
            let url = format!(
                "{}/api/v1/profiles/validate-tls",
                base.trim_end_matches('/')
            );
            let resp = client.post(&url).json(&tls).send().await?;
            let status = resp.status();
            let text = resp.text().await?;
            if !status.is_success() {
                anyhow::bail!("TLS validation failed (HTTP {}): {}", status.as_u16(), text);
            }
            println!("{text}");
            return Ok(());
        }
        let meta = tls.validate()?;
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "valid": true,
                "metadata": meta,
            }))?
        );
        return Ok(());
    }

    if let Some(base) = server_url {
        let client = admin::auth::build_http_client_with_bearer(resolved_token.as_deref())?;
        let base = base.trim_end_matches('/');
        match action {
            ProfileCommands::List { env, kind, scope } => {
                if let (Some(e), Some(k)) = (&env, &kind) {
                    let parsed_kind: ProfileKind = k.parse()?;
                    let mut url =
                        format!("{base}/api/v1/environments/{e}/{}", parsed_kind.as_str());
                    if parsed_kind == ProfileKind::Variables
                        && let Some(sc) = scope.as_deref().map(str::trim).filter(|s| !s.is_empty())
                    {
                        url.push_str(&format!(
                            "?scope={}",
                            url::form_urlencoded::byte_serialize(sc.as_bytes()).collect::<String>()
                        ));
                    }
                    let resp = client.get(url).send().await?;
                    return print_http_json_or_fail(resp).await;
                }
                let envs: Vec<profiles::EnvironmentSummary> = if let Some(e) = env {
                    vec![profiles::EnvironmentSummary {
                        name: e,
                        auth_count: 0,
                        tls_count: 0,
                        connection_count: 0,
                        variable_count: 0,
                    }]
                } else {
                    client
                        .get(format!("{base}/api/v1/environments"))
                        .send()
                        .await?
                        .error_for_status()?
                        .json()
                        .await?
                };
                let kinds: Vec<ProfileKind> = match kind {
                    Some(k) => vec![k.parse()?],
                    None => vec![
                        ProfileKind::Auth,
                        ProfileKind::Tls,
                        ProfileKind::Connections,
                        ProfileKind::Variables,
                    ],
                };
                let mut results = Vec::new();
                for env_item in envs {
                    for k in &kinds {
                        let mut url = format!(
                            "{base}/api/v1/environments/{}/{}",
                            env_item.name,
                            k.as_str()
                        );
                        if *k == ProfileKind::Variables
                            && let Some(sc) =
                                scope.as_deref().map(str::trim).filter(|s| !s.is_empty())
                        {
                            url.push_str(&format!(
                                "?scope={}",
                                url::form_urlencoded::byte_serialize(sc.as_bytes())
                                    .collect::<String>()
                            ));
                        }
                        let resp = client.get(url).send().await?;
                        if resp.status().is_success() {
                            let arr: Vec<serde_json::Value> = resp.json().await?;
                            for mut item in arr {
                                if let Some(obj) = item.as_object_mut() {
                                    obj.insert("kind".to_string(), serde_json::json!(k.as_str()));
                                }
                                results.push(item);
                            }
                        }
                    }
                }
                println!("{}", serde_json::to_string_pretty(&results)?);
            }
            ProfileCommands::Get {
                env,
                kind,
                scope,
                name,
            } => {
                let k: ProfileKind = kind.parse()?;
                let mut url = format!("{base}/api/v1/environments/{env}/{}/{name}", k.as_str());
                if k == ProfileKind::Variables
                    && let Some(sc) = scope.as_deref().map(str::trim).filter(|s| !s.is_empty())
                {
                    url.push_str(&format!(
                        "?scope={}",
                        url::form_urlencoded::byte_serialize(sc.as_bytes()).collect::<String>()
                    ));
                }
                let resp = client.get(url).send().await?;
                print_http_json_or_fail(resp).await?;
            }
            ProfileCommands::Create {
                env,
                kind,
                name,
                file,
                scope,
                var_type,
                value,
                secret,
                description,
            } => {
                let k: ProfileKind = kind.parse()?;
                let mut payload = if let Some(path) = file {
                    parse_profile_spec_file::<serde_json::Value>(&path)?
                } else if k == ProfileKind::Variables {
                    let raw_val = value.ok_or_else(|| {
                        anyhow::anyhow!("create variables requires --value or --file")
                    })?;
                    let var = build_variable_profile_from_flags(
                        &var_type,
                        &raw_val,
                        &scope,
                        secret,
                        description,
                    )?;
                    serde_json::to_value(var)?
                } else {
                    anyhow::bail!("--file is required for '{}' profiles", k.as_str());
                };
                if let Some(obj) = payload.as_object_mut() {
                    obj.insert("name".to_string(), serde_json::json!(name));
                }
                let resp = client
                    .post(format!("{base}/api/v1/environments/{env}/{}", k.as_str()))
                    .json(&payload)
                    .send()
                    .await?;
                print_http_json_or_fail(resp).await?;
            }
            ProfileCommands::Update {
                env,
                kind,
                name,
                file,
                scope,
                var_type,
                value,
                secret,
                description,
            } => {
                let k: ProfileKind = kind.parse()?;
                let payload = if let Some(path) = file {
                    parse_profile_spec_file::<serde_json::Value>(&path)?
                } else if k == ProfileKind::Variables {
                    let raw_val = value.ok_or_else(|| {
                        anyhow::anyhow!("update variables requires --value or --file")
                    })?;
                    let var = build_variable_profile_from_flags(
                        &var_type,
                        &raw_val,
                        &scope,
                        secret,
                        description,
                    )?;
                    serde_json::to_value(var)?
                } else {
                    anyhow::bail!("--file is required for '{}' profiles", k.as_str());
                };
                let mut url = format!("{base}/api/v1/environments/{env}/{}/{name}", k.as_str());
                if k == ProfileKind::Variables {
                    let target_scope = payload
                        .get("scope")
                        .and_then(|v| v.as_str())
                        .unwrap_or(&scope);
                    url.push_str(&format!(
                        "?scope={}",
                        url::form_urlencoded::byte_serialize(target_scope.as_bytes())
                            .collect::<String>()
                    ));
                }
                let resp = client.put(url).json(&payload).send().await?;
                print_http_json_or_fail(resp).await?;
            }
            ProfileCommands::Delete {
                env,
                kind,
                scope,
                name,
                force,
            } => {
                let k: ProfileKind = kind.parse()?;
                let mut url = format!(
                    "{base}/api/v1/environments/{env}/{}/{name}?force={force}",
                    k.as_str()
                );
                if k == ProfileKind::Variables
                    && let Some(sc) = scope.as_deref().map(str::trim).filter(|s| !s.is_empty())
                {
                    url.push_str(&format!(
                        "&scope={}",
                        url::form_urlencoded::byte_serialize(sc.as_bytes()).collect::<String>()
                    ));
                }
                let resp = client.delete(url).send().await?;
                print_http_json_or_fail(resp).await?;
            }
            ProfileCommands::ValidateTls { .. } => unreachable!(),
        }
        return Ok(());
    }

    let mut config = StorageConfig::from_env_checked().map_err(anyhow::Error::msg)?;
    if let Some(dir) = data_dir {
        config.data_dir = dir;
    }
    let sql_store = Arc::new(SqlStore::connect(&config).await?);
    let store = SledProfileStore::new(sql_store)?;

    match action {
        ProfileCommands::List { env, kind, scope } => {
            let env_opt = env.as_deref();
            let k_opt = kind.as_deref().map(str::parse::<ProfileKind>).transpose()?;
            let mut combined: Vec<serde_json::Value> = Vec::new();
            if k_opt.is_none() || k_opt == Some(ProfileKind::Auth) {
                for item in store.list_auth(env_opt)? {
                    let mut v = serde_json::to_value(item)?;
                    if let Some(obj) = v.as_object_mut() {
                        obj.insert("kind".to_string(), serde_json::json!("auth"));
                    }
                    combined.push(v);
                }
            }
            if k_opt.is_none() || k_opt == Some(ProfileKind::Tls) {
                for item in store.list_tls(env_opt)? {
                    let mut v = serde_json::to_value(item)?;
                    if let Some(obj) = v.as_object_mut() {
                        obj.insert("kind".to_string(), serde_json::json!("tls"));
                    }
                    combined.push(v);
                }
            }
            if k_opt.is_none() || k_opt == Some(ProfileKind::Connections) {
                for item in store.list_connections(env_opt)? {
                    let mut v = serde_json::to_value(item)?;
                    if let Some(obj) = v.as_object_mut() {
                        obj.insert("kind".to_string(), serde_json::json!("connections"));
                    }
                    combined.push(v);
                }
            }
            if k_opt.is_none() || k_opt == Some(ProfileKind::Variables) {
                for item in store.list_variables(env_opt, scope.as_deref())? {
                    let mut v = serde_json::to_value(item)?;
                    if let Some(obj) = v.as_object_mut() {
                        obj.insert("kind".to_string(), serde_json::json!("variables"));
                    }
                    combined.push(v);
                }
            }
            println!("{}", serde_json::to_string_pretty(&combined)?);
        }
        ProfileCommands::Get {
            env,
            kind,
            scope,
            name,
        } => {
            let k: ProfileKind = kind.parse()?;
            let val = match k {
                ProfileKind::Auth => {
                    serde_json::to_value(store.get_auth_masked(Some(&env), &name)?)?
                }
                ProfileKind::Tls => serde_json::to_value(store.get_tls_masked(Some(&env), &name)?)?,
                ProfileKind::Connections => {
                    serde_json::to_value(store.get_connection_masked(Some(&env), &name)?)?
                }
                ProfileKind::Variables => serde_json::to_value(store.get_variable_masked(
                    Some(&env),
                    scope.as_deref(),
                    &name,
                )?)?,
            };
            println!("{}", serde_json::to_string_pretty(&val)?);
        }
        ProfileCommands::Create {
            env,
            kind,
            name,
            file,
            scope,
            var_type,
            value,
            secret,
            description,
        } => {
            let k: ProfileKind = kind.parse()?;
            let val = match k {
                ProfileKind::Auth => {
                    let path =
                        file.ok_or_else(|| anyhow::anyhow!("--file is required for auth"))?;
                    let spec = parse_profile_spec_file::<AuthProfile>(&path)?;
                    serde_json::to_value(store.create_auth(Some(&env), &name, spec)?)?
                }
                ProfileKind::Tls => {
                    let path = file.ok_or_else(|| anyhow::anyhow!("--file is required for tls"))?;
                    let spec = parse_profile_spec_file::<TlsProfile>(&path)?;
                    serde_json::to_value(store.create_tls(Some(&env), &name, spec)?)?
                }
                ProfileKind::Connections => {
                    let path =
                        file.ok_or_else(|| anyhow::anyhow!("--file is required for connections"))?;
                    let spec = parse_profile_spec_file::<ConnectionProfile>(&path)?;
                    serde_json::to_value(store.create_connection(Some(&env), &name, spec)?)?
                }
                ProfileKind::Variables => {
                    let spec = if let Some(path) = file {
                        parse_profile_spec_file::<VariableProfile>(&path)?
                    } else {
                        let raw_val = value.ok_or_else(|| {
                            anyhow::anyhow!("create variables requires --value or --file")
                        })?;
                        build_variable_profile_from_flags(
                            &var_type,
                            &raw_val,
                            &scope,
                            secret,
                            description,
                        )?
                    };
                    serde_json::to_value(store.create_variable(Some(&env), &name, spec)?)?
                }
            };
            println!("{}", serde_json::to_string_pretty(&val)?);
        }
        ProfileCommands::Update {
            env,
            kind,
            name,
            file,
            scope,
            var_type,
            value,
            secret,
            description,
        } => {
            let k: ProfileKind = kind.parse()?;
            let val = match k {
                ProfileKind::Auth => {
                    let path =
                        file.ok_or_else(|| anyhow::anyhow!("--file is required for auth"))?;
                    let spec = parse_profile_spec_file::<AuthProfile>(&path)?;
                    serde_json::to_value(store.update_auth(Some(&env), &name, spec)?)?
                }
                ProfileKind::Tls => {
                    let path = file.ok_or_else(|| anyhow::anyhow!("--file is required for tls"))?;
                    let spec = parse_profile_spec_file::<TlsProfile>(&path)?;
                    serde_json::to_value(store.update_tls(Some(&env), &name, spec)?)?
                }
                ProfileKind::Connections => {
                    let path =
                        file.ok_or_else(|| anyhow::anyhow!("--file is required for connections"))?;
                    let spec = parse_profile_spec_file::<ConnectionProfile>(&path)?;
                    serde_json::to_value(store.update_connection(Some(&env), &name, spec)?)?
                }
                ProfileKind::Variables => {
                    let spec = if let Some(path) = file {
                        parse_profile_spec_file::<VariableProfile>(&path)?
                    } else {
                        let raw_val = value.ok_or_else(|| {
                            anyhow::anyhow!("update variables requires --value or --file")
                        })?;
                        build_variable_profile_from_flags(
                            &var_type,
                            &raw_val,
                            &scope,
                            secret,
                            description,
                        )?
                    };
                    serde_json::to_value(store.update_variable(
                        Some(&env),
                        Some(&spec.scope.clone()),
                        &name,
                        spec,
                    )?)?
                }
            };
            println!("{}", serde_json::to_string_pretty(&val)?);
        }
        ProfileCommands::Delete {
            env,
            kind,
            scope,
            name,
            force,
        } => {
            let k: ProfileKind = kind.parse()?;
            if k == ProfileKind::Variables {
                store.delete_variable(Some(&env), scope.as_deref(), &name)?;
            } else {
                store.delete(Some(&env), k, &name, force)?;
            }
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "deleted": true,
                    "env": env,
                    "kind": k.as_str(),
                    "name": name,
                }))?
            );
        }
        ProfileCommands::ValidateTls { .. } => unreachable!(),
    }
    Ok(())
}

fn build_variable_profile_from_flags(
    var_type: &str,
    raw_value: &str,
    scope: &str,
    secret: bool,
    description: Option<String>,
) -> Result<VariableProfile> {
    let effective_type = if secret { "string" } else { var_type };
    let val = VariableValue::from_typed_str(effective_type, raw_value)?;
    Ok(VariableProfile {
        value: val,
        scope: scope.to_string(),
        secret,
        description,
    })
}

async fn print_http_json_or_fail(resp: reqwest::Response) -> Result<()> {
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        anyhow::bail!("HTTP {}: {}", status.as_u16(), text);
    }
    if let Ok(json_val) = serde_json::from_str::<serde_json::Value>(&text) {
        println!("{}", serde_json::to_string_pretty(&json_val)?);
    } else {
        println!("{text}");
    }
    Ok(())
}
