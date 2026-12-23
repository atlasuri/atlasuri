//! Opt-in checks of real connector settings, without running the scenario.
use super::{
    compiler::compile_for_validation,
    config::parse_duration,
    connector_common::fingerprint,
    context::VuContext,
    grpc::{GrpcConnection, parse_service_method, resolve_pool_via_reflection},
    kafka_client, kafka_observe, ldap,
    pool::{PlanProfileDefaults, PoolManager, PoolScope},
    protocol::{cassandra_session, execute_http, postgres_pool},
    state::ExecutionPlan,
    worker::{inline_step, resolve_protocol_name},
};
use crate::{
    dsl::dsl_parser::{DoBlock, Step},
    profiles::{ProfileRegistry, ResolvedVariables},
};
use anyhow::{Result, anyhow, bail, ensure};
use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};

#[derive(Debug, Serialize)]
pub struct ProbeReport {
    pub step: String,
    pub protocol: String,
    pub target: String,
    pub ok: bool,
    pub latency_ms: u64,
    pub detail: String,
}

#[async_trait]
pub trait ProtocolProbe {
    async fn probe(&self, context: &VuContext, timeout: Duration) -> ProbeReport;
}

struct Target {
    step: Step,
    protocol: String,
    source: bool,
}

fn collect(step: &Step, strategy: &str, out: &mut Vec<Target>) {
    if let Some(branches) = &step.parallel {
        for child in branches.iter().flatten() {
            collect(child, strategy, out);
        }
    }
    if let Some(body) = &step.do_steps {
        match body {
            DoBlock::Single(child) => collect(child, strategy, out),
            DoBlock::Multiple(children) => {
                for child in children {
                    collect(child, strategy, out);
                }
            }
            DoBlock::Inline(body) => collect(
                &inline_step(body, format!("{}.do", step.name)),
                strategy,
                out,
            ),
        }
    }
    if strategy == "required" || (strategy == "auto" && step.mock.is_some()) {
        return;
    }
    let Some(raw) = step.protocol.as_deref() else {
        return;
    };
    let protocol = match resolve_protocol_name(raw, step) {
        "http" | "https" => "http",
        "eventhub" => "kafka",
        "script" => return,
        name => name,
    };
    if protocol == "ldap"
        && (step.endpoint.as_deref().is_some_and(ldap::is_noop_endpoint)
            || step
                .ldap
                .as_ref()
                .and_then(|l| l.operation.as_deref())
                .or(step.method.as_deref())
                .is_some_and(|op| op.eq_ignore_ascii_case("noop")))
    {
        return;
    }
    if protocol == "arrow_flight"
        && (step
            .endpoint
            .as_deref()
            .is_some_and(super::arrow_flight::is_noop_endpoint)
            || step
                .flight
                .as_ref()
                .and_then(|f| f.operation.as_deref())
                .or(step.method.as_deref())
                .is_some_and(|op| op.eq_ignore_ascii_case("noop")))
    {
        return;
    }
    if protocol == "cosmos"
        && (step
            .endpoint
            .as_deref()
            .is_some_and(super::cosmos::is_noop_endpoint)
            || step
                .cosmos
                .as_ref()
                .and_then(|c| c.operation.as_deref())
                .or(step.method.as_deref())
                .is_some_and(|op| op.eq_ignore_ascii_case("noop")))
    {
        return;
    }
    if protocol == "solr"
        && (step
            .endpoint
            .as_deref()
            .is_some_and(super::solr::is_noop_endpoint)
            || step
                .solr
                .as_ref()
                .and_then(|s| s.operation.as_deref())
                .or(step.method.as_deref())
                .is_some_and(|op| op.eq_ignore_ascii_case("noop")))
    {
        return;
    }
    if protocol == "postgres"
        && (step
            .endpoint
            .as_deref()
            .is_some_and(super::postgres::is_noop_endpoint)
            || step
                .connection
                .as_deref()
                .is_some_and(super::postgres::is_noop_endpoint)
            || step
                .postgres
                .as_ref()
                .and_then(|p| p.operation.as_deref())
                .or(step.method.as_deref())
                .is_some_and(|op| op.eq_ignore_ascii_case("noop")))
    {
        return;
    }
    if protocol == "cassandra"
        && (step
            .endpoint
            .as_deref()
            .is_some_and(super::cassandra::is_noop_endpoint)
            || step
                .connection
                .as_deref()
                .is_some_and(super::cassandra::is_noop_endpoint)
            || step
                .cassandra
                .as_ref()
                .and_then(|c| c.operation.as_deref())
                .or(step.method.as_deref())
                .is_some_and(|op| op.eq_ignore_ascii_case("noop")))
    {
        return;
    }
    out.push(Target {
        step: step.clone(),
        protocol: protocol.into(),
        source: false,
    });
}

fn targets(plan: &ExecutionPlan) -> Vec<Target> {
    let mut out = Vec::new();
    for ds in &plan.data_sources {
        if ds.source.as_deref().is_some_and(|s| {
            matches!(
                s.trim().to_ascii_lowercase().as_str(),
                "database" | "postgres"
            )
        }) {
            out.push(Target {
                protocol: "postgres".into(),
                source: true,
                step: Step {
                    name: format!("data_sources.{}", ds.name),
                    connection: ds.connection.clone(),
                    ..Default::default()
                },
            });
        }
        if ds.source.as_deref().is_some_and(|s| {
            matches!(
                s.trim().to_ascii_lowercase().as_str(),
                "arrow_flight" | "flight_sql"
            )
        }) {
            out.push(Target {
                protocol: "arrow_flight".into(),
                source: true,
                step: Step {
                    name: format!("data_sources.{}", ds.name),
                    connection: ds.connection.clone(),
                    auth_profile: ds.auth_profile.clone(),
                    tls_profile: ds.tls_profile.clone(),
                    ..Default::default()
                },
            });
        }
        if ds.source.as_deref().is_some_and(|s| {
            matches!(
                s.trim().to_ascii_lowercase().as_str(),
                "cosmos" | "cosmos_nosql"
            )
        }) {
            out.push(Target {
                protocol: "cosmos".into(),
                source: true,
                step: Step {
                    name: format!("data_sources.{}", ds.name),
                    connection: ds.connection.clone(),
                    auth_profile: ds.auth_profile.clone(),
                    tls_profile: ds.tls_profile.clone(),
                    cosmos: Some(crate::dsl::dsl_parser::CosmosStepConfig {
                        database: ds.database.clone(),
                        container: ds.container.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            });
        }
        if ds
            .source
            .as_deref()
            .is_some_and(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "solr" | "solrcloud"))
        {
            out.push(Target {
                protocol: "solr".into(),
                source: true,
                step: Step {
                    name: format!("data_sources.{}", ds.name),
                    connection: ds.connection.clone(),
                    auth_profile: ds.auth_profile.clone(),
                    tls_profile: ds.tls_profile.clone(),
                    solr: Some(crate::dsl::dsl_parser::SolrStepConfig {
                        collection: ds.collection.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            });
        }
        if ds
            .source
            .as_deref()
            .is_some_and(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "ldap" | "ldaps"))
        {
            out.push(Target {
                protocol: "ldap".into(),
                source: true,
                step: Step {
                    name: format!("data_sources.{}", ds.name),
                    connection: ds.connection.clone(),
                    auth_profile: ds.auth_profile.clone(),
                    tls_profile: ds.tls_profile.clone(),
                    ldap: Some(crate::dsl::dsl_parser::LdapStepConfig {
                        base_dn: ds.base_dn.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            });
        }
    }
    for task in &plan.tasks {
        collect(&task.step_definition, &plan.config.mock_strategy, &mut out);
    }
    // Ignore payloads, methods, SQL and loop counts. Keep credential overrides distinct.
    let mut seen = HashSet::new();
    out.retain(|t| {
        let s = &t.step;
        if t.protocol == "ldap"
            && s.endpoint.is_none()
            && s.connection.is_none()
            && plan.config.connection.is_none()
            && plan
                .config
                .ldap
                .as_ref()
                .and_then(|cfg| cfg.endpoint.as_deref())
                .is_some_and(ldap::is_noop_endpoint)
        {
            return false;
        }
        if t.protocol == "postgres"
            && s.endpoint.is_none()
            && s.connection.is_none()
            && plan.config.connection.is_none()
            && plan
                .config
                .postgres
                .as_ref()
                .and_then(|cfg| cfg.endpoint.as_deref())
                .is_some_and(super::postgres::is_noop_endpoint)
        {
            return false;
        }
        if t.protocol == "cassandra"
            && s.endpoint.is_none()
            && s.connection.is_none()
            && plan.config.connection.is_none()
            && plan
                .config
                .cassandra
                .as_ref()
                .and_then(|cfg| cfg.endpoint.as_deref())
                .is_some_and(super::cassandra::is_noop_endpoint)
        {
            return false;
        }
        let ldap = s.ldap.as_ref();
        let key = json!([
            t.protocol,
            t.source,
            s.connection,
            s.endpoint,
            s.path,
            s.auth_profile,
            s.tls_profile,
            s.tls,
            s.timeout,
            s.topic,
            s.observe.as_ref().and_then(|o| o.partitions.as_ref()),
            s.service,
            s.params,
            s.headers,
            s.metadata,
            ldap.map(|l| (&l.bind_dn, &l.bind_password, l.starttls, l.no_tls_verify))
        ]);
        seen.insert(fingerprint(key.to_string()))
    });
    out
}

/// Never echo a URL path, query string, username, database password or raw driver error.
fn label(step: &Step, ctx: &VuContext) -> String {
    let conn = step
        .connection
        .as_deref()
        .or(ctx.profile_defaults.connection.as_deref());
    if let Some(name) = conn.filter(|v| super::pool::looks_like_profile_name(v)) {
        return ctx.scrub_secrets_in_str(name);
    }
    let value = conn
        .or(step.endpoint.as_deref())
        .or_else(|| match step.protocol.as_deref() {
            Some("grpc" | "grpc.server_streaming") => {
                ctx.grpc_defaults.as_ref()?.endpoint.as_deref()
            }
            Some("ldap" | "ldaps") => ctx.ldap_defaults.as_ref()?.endpoint.as_deref(),
            Some("arrow_flight" | "flight_sql") => {
                ctx.flight_defaults.as_ref()?.endpoint.as_deref()
            }
            Some("cosmos" | "cosmos_nosql" | "cosmosdb.nosql") => {
                ctx.cosmos_defaults.as_ref()?.endpoint.as_deref()
            }
            Some("solr" | "solrcloud" | "apache_solr") => ctx
                .solr_defaults
                .as_ref()?
                .base_url
                .as_deref()
                .or_else(|| ctx.solr_defaults.as_ref()?.endpoint.as_deref()),
            _ => None,
        });
    if let Some(raw) = value.filter(|v| !v.contains("${") && !v.contains("{{")) {
        let input = if raw.contains("://") {
            raw.to_owned()
        } else {
            format!("tcp://{raw}")
        };
        if let Ok(url) = url::Url::parse(&input)
            && url.has_host()
        {
            let host = &url[url::Position::BeforeHost..url::Position::AfterPort];
            return ctx.scrub_secrets_in_str(host);
        }
    }
    ctx.scrub_secrets_in_str(&step.name)
}

fn failure(protocol: &str, err: &anyhow::Error) -> String {
    // Classify the complete cause chain locally. Never return remote response bodies.
    let message = format!("{err:#}").to_lowercase();
    let contains = |words: &[&str]| words.iter().any(|w| message.contains(w));
    if let Some(status) = err.downcast_ref::<tonic::Status>() {
        return format!("gRPC check failed ({:?})", status.code());
    }
    if contains(&["connection refused"]) {
        "Connection refused"
    } else if contains(&["timed out", "timeout"]) {
        "Connection timed out"
    } else if contains(&["not serving"]) {
        "gRPC health did not return SERVING"
    } else if contains(&["unresolved variable", "runtime value"]) {
        "Target requires an unresolved runtime value"
    } else if contains(&["tls", "ssl", "certificate", "unknownissuer", "invalid peer"]) {
        "TLS handshake or certificate validation failed"
    } else if contains(&[
        "oauth",
        "token",
        "authentication",
        "credentials",
        "password",
        "sasl",
        "bind failed",
        "unauthenticated",
    ]) {
        "Authentication or token acquisition failed"
    } else if contains(&["topic", "unknownpartition"]) {
        "Kafka topic missing or metadata unavailable"
    } else if contains(&["reflection"]) {
        "gRPC health unavailable and reflection failed"
    } else if contains(&["profile", "missing", "requires", "unsupported", "invalid"]) {
        "Missing or invalid connection settings"
    } else if protocol == "cassandra" {
        // Scylla may return only "Connection broken" on a failed TLS handshake.
        "Cassandra session failed. Check node access, TLS settings, credentials, and keyspace."
    } else if protocol == "ldap" {
        "LDAP service bind failed. Check the endpoint, TLS settings, and bind credentials."
    } else if protocol == "kafka" {
        "Kafka metadata unavailable. Check the brokers, security protocol, and topic access."
    } else {
        "Connection or protocol check failed"
    }
    .to_owned()
}

impl Target {
    async fn check(&self, ctx: &mut VuContext, timeout: Duration) -> Result<(bool, String)> {
        let step = &self.step;
        for raw in [
            &step.connection,
            &step.endpoint,
            &step.path,
            &step.topic,
            &step.service,
        ]
        .into_iter()
        .flatten()
        {
            ctx.try_interpolate(raw)?;
        }
        for fields in [&step.headers, &step.params, &step.metadata]
            .into_iter()
            .flatten()
        {
            for value in fields.values() {
                ctx.try_interpolate(value)?;
            }
        }
        let detail = match self.protocol.as_str() {
            "http" => {
                let mut head = step.clone();
                head.method = Some("HEAD".into());
                head.body = None;
                if let Some(headers) = &mut head.headers {
                    headers.retain(|k, _| {
                        !matches!(
                            k.to_ascii_lowercase().as_str(),
                            "content-length" | "transfer-encoding"
                        )
                    });
                }
                let status = execute_http(&head, ctx, true).await?.status_code;
                return Ok((
                    (200..400).contains(&status),
                    format!("HTTP HEAD returned {status}"),
                ));
            }
            "cosmos" | "cosmosdb.nosql" => return super::cosmos_probe::check(step, ctx).await,
            "solr" | "solrcloud" | "apache_solr" => {
                return super::solr::probe_solr_step(step, ctx).await;
            }
            "grpc" => grpc_check(step, ctx).await?,
            "arrow_flight" => {
                let conn_cfg = super::arrow_flight::FlightClientConfig::open_for_step(step, ctx)
                    .await
                    .map_err(|e| anyhow!("{e}"))?;
                let (mut client, bearer) = conn_cfg
                    .sql_client(ctx.pools())
                    .await
                    .map_err(|e| anyhow!("{e}"))?;
                match client.get_sql_info(vec![]).await {
                    Ok(_) => "Arrow FlightSQL GetSqlInfo succeeded".into(),
                    Err(err)
                        if err
                            .to_string()
                            .to_ascii_lowercase()
                            .contains("unimplemented") =>
                    {
                        let mut raw_client =
                            arrow_flight::flight_service_client::FlightServiceClient::new(
                                conn_cfg.channel.clone(),
                            );
                        let mut req =
                            tonic::Request::new(arrow_flight::FlightDescriptor::new_path(vec![]));
                        super::arrow_flight::attach_flight_metadata(
                            req.metadata_mut(),
                            &conn_cfg.headers,
                            bearer.as_deref(),
                        );
                        let _ = raw_client.get_flight_info(req).await;
                        "Arrow Flight endpoint reachable (non-FlightSQL)".into()
                    }
                    Err(err) => return Err(anyhow!("{err}")),
                }
            }
            "postgres" => {
                let pool = postgres_pool(step, ctx).await?;
                let result: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&pool).await?;
                ensure!(result == 1, "unexpected database response");
                "SELECT 1 succeeded".into()
            }
            "cassandra" => {
                cassandra_session(step, ctx).await?;
                "Cassandra session established".into()
            }
            "ldap" => {
                let settings = ldap::resolve_ldap_settings_with_profiles(step, ctx).await?;
                ensure!(
                    !ldap::is_noop_endpoint(&settings.endpoint),
                    "invalid live LDAP endpoint"
                );
                let url = ldap::build_ldap_url(&settings.endpoint, settings.base_dn.as_deref())?;
                let pool = ctx.pools().get_ldap_pool(&url, &settings).await?;
                let _service = ldap::borrow_pooled_client(&pool, settings.timeout).await?;
                "LDAP service bind succeeded".into()
            }
            "kafka" => {
                let (client, default) = kafka_client::resolve(
                    ctx,
                    step.connection.as_deref(),
                    step.endpoint.as_deref(),
                    step.tls_profile.as_deref(),
                )
                .await?;
                let topic = step
                    .topic
                    .as_ref()
                    .or_else(|| step.headers.as_ref()?.get("topic"))
                    .or(default.as_ref())
                    .ok_or_else(|| anyhow!("missing Kafka topic"))?;
                let topic = ctx.try_interpolate(topic)?;
                ensure!(!topic.trim().is_empty(), "missing Kafka topic");
                let ids = tokio::task::spawn_blocking(move || {
                    let reader = client.reader(Duration::from_millis(100))?;
                    let result = kafka_observe::topic_partitions(&reader, &topic, timeout);
                    client.check_token()?;
                    result
                })
                .await??;
                if let Some(crate::dsl::dsl_parser::ObservePartitions::Selected(selected)) =
                    step.observe.as_ref().and_then(|o| o.partitions.as_ref())
                {
                    ensure!(
                        selected.iter().all(|id| ids.contains(id)),
                        "missing topic partition"
                    );
                }
                format!("Kafka topic metadata returned {} partitions", ids.len())
            }
            _ => bail!("unsupported protocol"),
        };
        Ok((true, detail))
    }
}

async fn grpc_check(step: &Step, ctx: &VuContext) -> Result<String> {
    let mut conn = GrpcConnection::open(step, ctx).await?;
    let (service, method) = step
        .service
        .as_deref()
        .map(|s| parse_service_method(&ctx.interpolate(s)))
        .transpose()?
        .unwrap_or_default();
    loop {
        let mut client = tonic::client::Grpc::new(conn.channel.clone());
        client.ready().await?;
        // The standard health request and response each have a single field at tag 1.
        let result = client
            .unary(
                conn.request(service.clone()),
                tonic::codegen::http::uri::PathAndQuery::from_static(
                    "/grpc.health.v1.Health/Check",
                ),
                tonic::codec::ProstCodec::<String, i32>::default(),
            )
            .await;
        match result {
            Ok(response) => {
                ensure!(*response.get_ref() == 1, "gRPC service is not serving");
                return Ok("gRPC health returned SERVING".into());
            }
            Err(status)
                if status.code() == tonic::Code::Unauthenticated && conn.refresh(ctx).await? =>
            {
                continue;
            }
            Err(status) if status.code() == tonic::Code::Unimplemented && !service.is_empty() => {
                let pool = match resolve_pool_via_reflection(&conn, &service).await {
                    Err(err)
                        if err
                            .downcast_ref::<tonic::Status>()
                            .is_some_and(|s| s.code() == tonic::Code::Unauthenticated)
                            && conn.refresh(ctx).await? =>
                    {
                        continue;
                    }
                    result => result?,
                };
                ensure!(
                    pool.get_service_by_name(&service)
                        .is_some_and(|s| s.methods().any(|m| m.name() == method)),
                    "gRPC reflection did not find the requested method"
                );
                return Ok("gRPC reflection found the requested method".into());
            }
            Err(status) => return Err(status.into()),
        }
    }
}

#[async_trait]
impl ProtocolProbe for Target {
    async fn probe(&self, context: &VuContext, timeout: Duration) -> ProbeReport {
        let mut ctx = context.clone();
        if self.source {
            // Feed connections have their own credentials and do not inherit step defaults.
            ctx.profile_defaults = PlanProfileDefaults {
                env: ctx.env.clone(),
                ..Default::default()
            };
        }
        let target = label(&self.step, &ctx);
        let start = Instant::now();
        let (ok, detail) = match tokio::time::timeout(timeout, self.check(&mut ctx, timeout)).await
        {
            Err(_) => (
                false,
                format!("Probe timed out after {} ms", timeout.as_millis()),
            ),
            Ok(Err(err)) => (false, failure(&self.protocol, &err)),
            Ok(Ok(result)) => result,
        };
        ProbeReport {
            step: ctx.scrub_secrets_in_str(&self.step.name),
            protocol: self.protocol.clone(),
            target,
            ok,
            latency_ms: start.elapsed().as_millis() as u64,
            detail,
        }
    }
}

async fn run_probes(
    plan: ExecutionPlan,
    registry: &ProfileRegistry,
    vars: ResolvedVariables,
    timeout: Duration,
) -> Vec<ProbeReport> {
    let targets = targets(&plan);
    let cfg = plan.config;
    let mut ctx = VuContext::new(plan.run_id, 0);
    ctx.env = cfg.env.clone();
    ctx.grpc_defaults = cfg.grpc;
    ctx.ldap_defaults = cfg.ldap;
    ctx.flight_defaults = cfg.arrow_flight;
    ctx.cosmos_defaults = cfg.cosmos;
    ctx.solr_defaults = cfg.solr;
    ctx.postgres_defaults = cfg.postgres;
    ctx.cassandra_defaults = cfg.cassandra;
    ctx.profile_defaults = PlanProfileDefaults {
        env: cfg.env.clone(),
        connection: cfg.connection,
        auth_profile: cfg.auth_profile,
        tls_profile: cfg.tls_profile,
        isolated_client: false,
    };
    ctx.secret_values = vars.secret_values.clone();
    for (name, var) in &vars.vars {
        ctx.set_typed(name.clone(), var.value.to_json_value());
        ctx.set_typed(format!("global.{name}"), var.value.to_json_value());
    }
    for (key, value) in plan.plan_variables {
        ctx.set_typed(key, value);
    }
    for (key, value) in plan.initial_variables {
        ctx.set(key, value);
    }
    let pm = Arc::new(
        PoolManager::new(PoolScope::PerRun, cfg.env, Arc::new(registry.clone()))
            .with_resolved_variables(Arc::new(vars), cfg.strict_variables),
    );
    ctx.pool_manager = Some(pm.clone());
    let checks: Vec<_> = targets.iter().map(|t| t.probe(&ctx, timeout)).collect();
    let reports = stream::iter(checks).buffered(4).collect().await;
    pm.shutdown().await;
    reports
}

pub async fn validate_plan(
    yaml: &str,
    env: Option<&str>,
    registry: &ProfileRegistry,
    strict: Option<bool>,
    probe: bool,
    probe_timeout: Option<&str>,
) -> Value {
    let (mut diagnostics, plan, vars) = match compile_for_validation(yaml, env, registry, strict) {
        Ok(validated) => validated,
        Err(diagnostics) => return diagnostics,
    };
    if !probe {
        if probe_timeout.is_some() {
            diagnostics["valid"] = json!(false);
            diagnostics["errors"] = json!(["probe_timeout requires probe=true"]);
        }
        return diagnostics;
    }
    let Some(timeout) = parse_duration(probe_timeout.unwrap_or("5s"))
        .filter(|d| !d.is_zero() && Instant::now().checked_add(*d).is_some())
    else {
        diagnostics["valid"] = json!(false);
        diagnostics["errors"] =
            json!(["probe_timeout must be a positive duration such as 500ms or 5s"]);
        return diagnostics;
    };
    let reports = run_probes(plan, registry, vars, timeout).await;
    let errors: Vec<_> = reports
        .iter()
        .filter(|r| !r.ok)
        .map(|r| format!("{} ({}): {}", r.step, r.protocol, r.detail))
        .collect();
    diagnostics["valid"] = json!(errors.is_empty());
    diagnostics["errors"] = json!(errors);
    diagnostics["probes"] = json!(reports);
    diagnostics
}
