//! Read-only, iteration-local Kafka observation. Never subscribe or commit.
use super::{
    config::parse_duration,
    context::VuContext,
    error::{ConnectorError, ConnectorResult},
    kafka_client::KafkaClient,
    protocol::ProtocolResponse,
    state::{ArmAction, PlanWarning},
    validate_expr::{self, RuleExpr},
};
use crate::dsl::dsl_parser::{
    ByteLimit, DoBlock, ObserveConfig, ObserveFormat, ObservePartitions, Step, WithinConfig,
};
use anyhow::{Result, anyhow, bail, ensure};
use chrono::Utc;
use rdkafka::{Message, Offset, TopicPartitionList, consumer::Consumer, message::Headers};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use tokio::{task::JoinSet, time::Instant};
use tokio_util::sync::CancellationToken;

pub fn is_observe(step: &Step) -> bool {
    step.mode.as_deref() == Some("observe")
}

pub fn window(step: &Step) -> Result<(Duration, Option<&str>)> {
    let (raw, since) = match &step.within {
        Some(WithinConfig::Duration(s)) => (s, None),
        Some(WithinConfig::Structured(w)) => (&w.duration, w.since.as_deref()),
        None => bail!("observe requires within"),
    };
    let duration = parse_duration(raw)
        .filter(|d| !d.is_zero() && *d <= Duration::from_secs(900))
        .ok_or_else(|| anyhow!("observe within.duration must be > 0 and <= 15m"))?;
    Ok((duration, since))
}

impl ObserveConfig {
    fn counts(&self) -> (usize, usize) {
        if self.absent {
            return (0, 0);
        }
        let min = self.min_count.unwrap_or(1);
        (min, self.max_count.unwrap_or(min))
    }
    fn wait(&self) -> Result<Duration> {
        parse_duration(self.fetch_max_wait.as_deref().unwrap_or("250ms"))
            .filter(|v| !v.is_zero() && v.as_millis() <= 300000)
            .ok_or_else(|| anyhow!("invalid fetch_max_wait"))
    }
    fn bytes(&self) -> Result<usize> {
        let n = match &self.max_record_bytes {
            None => Some(1024 * 1024),
            Some(ByteLimit::Bytes(n)) => Some(*n),
            Some(ByteLimit::Size(s)) => {
                let s = s.trim().to_ascii_uppercase();
                let (raw, factor) = s
                    .strip_suffix("MB")
                    .map(|v| (v, 1024 * 1024))
                    .or_else(|| s.strip_suffix("KB").map(|v| (v, 1024)))
                    .unwrap_or((s.trim_end_matches('B'), 1));
                raw.trim()
                    .parse::<usize>()
                    .ok()
                    .and_then(|n| n.checked_mul(factor))
            }
        };
        n.filter(|n| *n > 0)
            .ok_or_else(|| anyhow!("invalid max_record_bytes"))
    }
    fn selected(&self) -> Result<Option<Vec<i32>>> {
        match &self.partitions {
            None => Ok(None),
            Some(ObservePartitions::All(s)) if s == "all" => Ok(None),
            Some(ObservePartitions::Selected(v))
                if !v.is_empty()
                    && v.iter().all(|p| *p >= 0)
                    && v.iter().collect::<HashSet<_>>().len() == v.len() =>
            {
                Ok(Some(v.clone()))
            }
            _ => bail!(
                "observe.partitions must be all or a nonempty list of unique nonnegative integers"
            ),
        }
    }
}

pub fn rules(step: &Step) -> Result<Vec<String>> {
    let mut rules = step
        .observe
        .as_ref()
        .map(|c| c.rules.clone())
        .unwrap_or_default();
    if let Some(expect) = &step.expect {
        for (path, value) in expect {
            rules.push(format!("{path} == {}", serde_json::to_string(value)?));
        }
    }
    Ok(rules)
}

fn check(step: &Step) -> Result<()> {
    let kafka = matches!(step.protocol.as_deref(), Some("kafka" | "eventhub"));
    if kafka
        && let Some(mode) = &step.mode
        && !matches!(mode.as_str(), "produce" | "observe")
    {
        bail!("unknown Kafka mode '{mode}', did you mean 'observe' or 'produce'?");
    }
    if !is_observe(step) {
        ensure!(
            step.observe.is_none() && (!kafka || step.expect.is_none()),
            "observe and Kafka expect require mode: observe"
        );
        return Ok(());
    }
    ensure!(kafka, "mode: observe requires protocol kafka or eventhub");
    ensure!(
        step.topic.as_ref().is_some_and(|s| !s.trim().is_empty()),
        "observe requires topic"
    );
    ensure!(
        step.body.is_none() && step.message.is_none(),
        "observe rejects body and message"
    );
    ensure!(
        step.retry.is_none()
            && step.poll.is_none()
            && step.loop_config.is_none()
            && step.delay.is_none()
            && step.parallel.is_none()
            && step.script.is_none(),
        "observe rejects retry, poll, loop, delay, parallel and script"
    );
    let cfg = step.observe.clone().unwrap_or_default();
    ensure!(
        !cfg.absent || (cfg.min_count.unwrap_or(0) == 0 && cfg.max_count.is_none()),
        "absent rejects positive min_count and any max_count"
    );
    let (min, max) = cfg.counts();
    ensure!(min <= max, "max_count must be >= min_count");
    ensure!(
        cfg.max_scan_records != Some(0),
        "max_scan_records must be positive"
    );
    cfg.wait()?;
    cfg.bytes()?;
    cfg.selected()?;
    for (i, rule) in rules(step)?.iter().enumerate() {
        validate_expr::validate_rule_syntax(rule)
            .map_err(|e| anyhow!("observe.match[{i}]: {e}"))?;
    }
    Ok(())
}

#[derive(Default)]
struct Links {
    actions: HashMap<String, Vec<ArmAction>>,
    names: HashMap<String, usize>,
    linked: HashSet<String>,
    warnings: Vec<PlanWarning>,
}
impl Links {
    fn visit(
        &mut self,
        steps: &[Step],
        seen: &mut HashSet<String>,
        load: bool,
        strategy: &str,
    ) -> Result<()> {
        for step in steps {
            *self.names.entry(step.name.clone()).or_default() += 1;
            check(step).map_err(|e| anyhow!("step '{}': {e}", step.name))?;
            if is_observe(step) {
                let (_, since) = window(step)?;
                if load {
                    self.warnings.push(PlanWarning {
                        code: "observe_skipped_in_load_test".into(),
                        step: step.name.clone(),
                        message: format!("Observe step '{}' is skipped in load tests; its assertions will not run.", step.name),
                    });
                    tracing::warn!(
                        "observe step '{}' skipped: observe runs in functional tests only",
                        step.name
                    );
                }
                if let Some(trigger) = since {
                    ensure!(
                        seen.contains(trigger),
                        "within.since '{trigger}' must name an earlier step in the same scope or an enclosing scope"
                    );
                    self.linked.extend([trigger.to_owned(), step.name.clone()]);
                    if !load
                        && (strategy == "disabled" || (strategy == "auto" && step.mock.is_none()))
                    {
                        let topic = step.topic.clone().unwrap_or_default();
                        let partitions = step.observe.clone().unwrap_or_default().selected()?;
                        let actions = self.actions.entry(trigger.to_owned()).or_default();
                        if let Some(action) = actions.iter_mut().find(|a| {
                            a.topic == topic
                                && a.connection == step.connection
                                && a.endpoint == step.endpoint
                                && a.tls_profile == step.tls_profile
                        }) {
                            action.observers.push(step.name.clone());
                            if let (Some(current), Some(extra)) =
                                (&mut action.partitions, partitions)
                            {
                                current.extend(extra);
                                current.sort_unstable();
                                current.dedup();
                            } else {
                                action.partitions = None;
                            }
                        } else {
                            actions.push(ArmAction {
                                observers: vec![step.name.clone()],
                                connection: step.connection.clone(),
                                endpoint: step.endpoint.clone(),
                                tls_profile: step.tls_profile.clone(),
                                topic,
                                partitions,
                            });
                        }
                    }
                } else {
                    tracing::warn!(step=%step.name,"events published before this step starts are not observed");
                }
            }
            if let Some(branches) = &step.parallel {
                let mut joined = HashSet::new();
                for branch in branches {
                    let mut local = seen.clone();
                    self.visit(branch, &mut local, load, strategy)?;
                    joined.extend(local);
                }
                seen.extend(joined);
            }
            if let Some(body) = &step.do_steps {
                let inner = match body {
                    DoBlock::Single(s) => std::slice::from_ref(s.as_ref()),
                    DoBlock::Multiple(v) => v.as_slice(),
                    DoBlock::Inline(_) => &[],
                };
                self.visit(inner, &mut seen.clone(), load, strategy)?;
            }
            seen.insert(step.name.clone());
        }
        Ok(())
    }
}
pub type ArmActions = HashMap<String, Vec<ArmAction>>;

pub fn compile(
    steps: &[Step],
    load: bool,
    strategy: &str,
) -> Result<(ArmActions, Vec<PlanWarning>)> {
    let mut links = Links::default();
    links.visit(steps, &mut HashSet::new(), load, strategy)?;
    for name in links.linked {
        ensure!(
            links.names[&name] == 1,
            "ambiguous observe step or trigger '{name}'"
        );
    }
    Ok((links.actions, links.warnings))
}

#[derive(Debug, Clone)]
pub struct ObserveAnchor {
    client: Arc<KafkaClient>,
    topic: String,
    offsets: HashMap<i32, i64>,
    pub started: Instant,
    pub wall_ms: i64,
    pub ended: Instant,
}

#[derive(Debug, thiserror::Error)]
enum ObserveError {
    #[error("topic '{0}' not found")]
    Missing(String),
    #[error("leader not available for topic '{0}'")]
    LeaderNotAvailable(String),
    #[error("offset out of range on partition {0}")]
    Offset(i32),
    #[error("scan cap reached ({0} records) before the count was final")]
    Cap(usize),
}

fn partitions(reader: &super::kafka_client::Reader, topic: &str) -> Result<Vec<i32>> {
    topic_partitions(reader, topic, Duration::from_secs(3))
}

pub(crate) fn topic_partitions(
    reader: &super::kafka_client::Reader,
    topic: &str,
    timeout: Duration,
) -> Result<Vec<i32>> {
    let metadata = reader.fetch_metadata(Some(topic), timeout)?;
    let info = metadata
        .topics()
        .iter()
        .find(|t| t.name() == topic)
        .ok_or_else(|| ObserveError::Missing(topic.into()))?;
    if let Some(err) = info.error() {
        let code = err as i32;
        if code == 3 {
            return Err(ObserveError::Missing(topic.into()).into());
        }
        if code == 5 {
            return Err(ObserveError::LeaderNotAvailable(topic.into()).into());
        }
        bail!("Kafka topic metadata error {err:?}");
    }
    ensure!(
        !info.partitions().is_empty(),
        "topic '{topic}' has no readable partitions"
    );
    Ok(info.partitions().iter().map(|p| p.id()).collect())
}

#[tracing::instrument(skip_all, name = "atlasuri.kafka.arm")]
#[hotpath::measure]
pub async fn arm(ctx: &VuContext, action: &ArmAction) -> Result<ObserveAnchor> {
    let (client, _) = super::kafka_client::resolve(
        ctx,
        action.connection.as_deref(),
        action.endpoint.as_deref(),
        action.tls_profile.as_deref(),
    )
    .await?;
    let topic = ctx.interpolate(&action.topic);
    let selected = action.partitions.clone();
    tokio::task::spawn_blocking(move || {
        let reader = client.reader(Duration::from_millis(250))?;
        let retry_deadline = std::time::Instant::now() + Duration::from_secs(2);
        let all = loop {
            match partitions(&reader, &topic) {
                Ok(ids) => break ids,
                Err(e)
                    if std::time::Instant::now() < retry_deadline
                        && (e.downcast_ref::<ObserveError>().is_some_and(|oe| {
                            matches!(
                                oe,
                                ObserveError::Missing(_) | ObserveError::LeaderNotAvailable(_)
                            )
                        }) || e.to_string().contains("has no readable partitions")) =>
                {
                    std::thread::sleep(Duration::from_millis(150));
                }
                Err(e) => return Err(e),
            }
        };
        let mut offsets = HashMap::new();
        for p in selected.as_ref().unwrap_or(&all) {
            ensure!(
                all.contains(p),
                "partition {p} not found on topic '{topic}'"
            );
            let (_, end) = reader.fetch_watermarks(&topic, *p, Duration::from_secs(3))?;
            offsets.insert(*p, end);
        }
        let now = Instant::now();
        Ok(ObserveAnchor {
            client,
            topic,
            offsets,
            started: now,
            wall_ms: Utc::now().timestamp_millis(),
            ended: now,
        })
    })
    .await?
}

struct Window {
    config: ObserveConfig,
    filters: Result<Vec<RuleExpr>, String>,
    scanned: usize,
    matches: usize,
    decode_errors: usize,
    match_errors: usize,
    extras: Vec<String>,
    first: Option<ProtocolResponse>,
    max_bytes: usize,
}
impl Window {
    fn new(step: &Step, ctx: &VuContext) -> Result<Self> {
        let config = step.observe.clone().unwrap_or_default();
        let filters = rules(step)?
            .iter()
            .map(|s| validate_expr::parse_validate_rule(&ctx.interpolate(s), true))
            .collect();
        Ok(Self {
            max_bytes: config.bytes()?,
            config,
            filters,
            scanned: 0,
            matches: 0,
            decode_errors: 0,
            match_errors: 0,
            extras: vec![],
            first: None,
        })
    }
    fn record(&mut self, ctx: &VuContext, response: Option<ProtocolResponse>) -> Result<()> {
        self.scanned += 1;
        if let Some(response) = response {
            let hit = self.filters.as_ref().map_err(|_| ()).and_then(|rules| {
                for rule in rules {
                    if !validate_expr::evaluate_expr(rule, &|lhs| {
                        ctx.resolve_rule_lhs_typed(lhs, &response, response.is_success("kafka"))
                    })
                    .map_err(|_| ())?
                    {
                        return Ok(false);
                    }
                }
                Ok(true)
            });
            match hit {
                Err(()) => self.match_errors += 1,
                Ok(false) => {}
                Ok(true) => {
                    self.matches += 1;
                    if self.matches > self.config.counts().1 {
                        self.extras.push(format!(
                            "partition {} offset {}",
                            response.meta["partition"], response.meta["offset"]
                        ));
                    }
                    self.first.get_or_insert(response);
                }
            }
        } else {
            self.decode_errors += 1;
        }
        let cap = self.config.max_scan_records.unwrap_or(100_000);
        if self.scanned >= cap {
            return Err(ObserveError::Cap(cap).into());
        }
        Ok(())
    }
    fn finish(self, error: Option<(u16, String)>) -> ProtocolResponse {
        let (min, max) = self.config.counts();
        let mut response = self.first.unwrap_or_else(|| ProtocolResponse {
            status_code: 200,
            latency_ms: 0,
            headers: HashMap::new(),
            body_json: None,
            body_text: None,
            body_bytes: None,
            meta: json!({}),
        });
        let (status, reason, error_kind) = if let Some((code, msg)) = error {
            let kind = if code >= 500 || code == 0 {
                if msg.to_ascii_lowercase().contains("timed out") {
                    Some("timeout")
                } else {
                    Some("transport")
                }
            } else {
                Some("business")
            };
            (code, Some(msg), kind)
        } else if self.matches > max {
            (
                409,
                Some(format!(
                    "{} matches exceed max_count {max}: {}",
                    self.matches,
                    self.extras.join(", ")
                )),
                Some("business"),
            )
        } else if self.matches < min {
            (
                408,
                Some(format!(
                    "observe window expired: {} matches, minimum {min}, {} decode_errors, {} match_errors",
                    self.matches, self.decode_errors, self.match_errors
                )),
                Some("business"),
            )
        } else if self.config.absent {
            (204, None, None)
        } else {
            (200, None, None)
        };
        response.status_code = status;
        response.meta["match_count"] = json!(self.matches);
        response.meta["scanned_count"] = json!(self.scanned);
        response.meta["decode_errors"] = json!(self.decode_errors);
        response.meta["match_errors"] = json!(self.match_errors);
        if let Some(reason) = reason {
            response.meta["failure"] = json!(reason);
        }
        if let Some(kind) = error_kind {
            response.meta["error_kind"] = json!(kind);
        }
        response
    }
}

pub fn mock(
    step: &Step,
    ctx: &VuContext,
    mut response: ProtocolResponse,
) -> ConnectorResult<ProtocolResponse> {
    let mut window = Window::new(step, ctx).map_err(|e| ConnectorError::config(e.to_string()))?;
    if response.status_code >= 400 {
        return Ok(window.finish(Some((response.status_code, "observe mock failed".into()))));
    }
    if response.body_json.is_some() {
        let partition = window
            .config
            .selected()
            .map_err(|e| ConnectorError::config(e.to_string()))?
            .and_then(|p| p.first().copied())
            .unwrap_or(0);
        response.meta = json!({"topic":ctx.interpolate(step.topic.as_deref().unwrap_or_default()),"partition":partition,
            "key":null,"offset":0,"timestamp":Utc::now().timestamp_millis(),"latency_ms":response.latency_ms,"broker_latency_ms":response.latency_ms});
        let valid = response
            .body_text
            .as_ref()
            .is_none_or(|b| b.len() <= window.max_bytes);
        window
            .record(ctx, valid.then_some(response))
            .map_err(|e| ConnectorError::business(e.to_string()))?;
    }
    Ok(window.finish(None))
}

fn decode(
    msg: &rdkafka::message::OwnedMessage,
    anchor: &ObserveAnchor,
    window: &Window,
) -> Option<ProtocolResponse> {
    let value = match msg.payload() {
        None => Value::Null,
        Some(bytes) if bytes.len() > window.max_bytes => return None,
        Some(bytes) => match window.config.format {
            ObserveFormat::Json => serde_json::from_slice(bytes).ok()?,
            ObserveFormat::Text => Value::String(std::str::from_utf8(bytes).ok()?.to_string()),
            ObserveFormat::Bytes => json!(bytes),
        },
    };
    let mut headers = HashMap::new();
    if let Some(h) = msg.headers() {
        for header in h.iter() {
            headers.insert(
                header.key.to_owned(),
                String::from_utf8_lossy(header.value.unwrap_or_default()).into_owned(),
            );
        }
    }
    let timestamp = msg.timestamp().to_millis();
    let latency_ms = anchor.started.elapsed().as_millis() as u64;
    let meta = json!({"key":msg.key().map(String::from_utf8_lossy),"partition":msg.partition(),"offset":msg.offset(),
        "timestamp":timestamp,"topic":msg.topic(),"latency_ms":latency_ms,"broker_latency_ms":timestamp.map(|t|t.saturating_sub(anchor.wall_ms))});
    Some(ProtocolResponse {
        status_code: 200,
        latency_ms,
        body_json: Some(value),
        body_text: None,
        body_bytes: None,
        headers,
        meta,
    })
}

type Records = tokio::sync::mpsc::Sender<rdkafka::message::OwnedMessage>;
#[derive(Clone)]
struct Scan {
    client: Arc<KafkaClient>,
    topic: String,
    deadline: Instant,
    wait: Duration,
    tx: Records,
}
impl Scan {
    fn fetch(&self, p: i32, mut offset: i64) -> Result<()> {
        use rdkafka::error::{KafkaError, RDKafkaErrorCode};
        let reader = self.client.reader(self.wait)?;
        let mut assignment = TopicPartitionList::new();
        assignment.add_partition_offset(&self.topic, p, Offset::Offset(offset))?;
        reader.assign(&assignment)?;
        let mut last_error = None;
        let mut backoff = Duration::from_millis(20);
        while !self.tx.is_closed() && Instant::now() < self.deadline {
            self.client.check_token()?;
            let remaining = self.deadline.saturating_duration_since(Instant::now());
            match reader.poll(remaining.min(Duration::from_millis(25))) {
                Some(Ok(msg)) => {
                    if Instant::now() > self.deadline {
                        break;
                    }
                    offset = msg.offset() + 1;
                    last_error = None;
                    backoff = Duration::from_millis(20);
                    if self.tx.blocking_send(msg.detach()).is_err() {
                        return Ok(());
                    }
                }
                Some(Err(KafkaError::PartitionEOF(_))) => {
                    last_error = None;
                }
                Some(Err(e)) => {
                    if matches!(
                        e.rdkafka_error_code(),
                        Some(
                            RDKafkaErrorCode::OffsetOutOfRange | RDKafkaErrorCode::AutoOffsetReset
                        )
                    ) {
                        return Err(ObserveError::Offset(p).into());
                    }
                    last_error = Some(e);
                    std::thread::sleep(backoff.min(remaining));
                    backoff = (backoff * 2).min(Duration::from_millis(250));
                }
                None => {}
            }
        }
        if self.tx.is_closed() {
            return Ok(());
        }
        self.client.check_token()?;
        // Require a broker reply even on a quiet partition. Silence during an outage
        // must never satisfy an absence assertion.
        let (low, high) = reader
            .fetch_watermarks(&self.topic, p, Duration::from_millis(600))
            .map_err(|e| anyhow!("partition {p} unread: {}", last_error.unwrap_or(e)))?;
        if offset < low {
            return Err(ObserveError::Offset(p).into());
        }
        ensure!(
            offset >= high,
            "partition {p} unread at deadline (offset {offset}, high watermark {high})"
        );
        Ok(())
    }
}

#[hotpath::measure]
async fn scan(
    window: &mut Window,
    anchor: &ObserveAnchor,
    ctx: &VuContext,
    deadline: Instant,
    cancel: &CancellationToken,
) -> Result<()> {
    let (tx, mut rx) = tokio::sync::mpsc::channel(32);
    let scan = Scan {
        client: anchor.client.clone(),
        topic: anchor.topic.clone(),
        deadline,
        wait: window.config.wait()?,
        tx,
    };
    let mut tasks = JoinSet::new();
    let selected = window.config.selected()?;
    let mut known = HashSet::new();
    for (&p, &offset) in &anchor.offsets {
        if selected.as_ref().is_none_or(|v| v.contains(&p)) {
            known.insert(p);
            let scan = scan.clone();
            tasks.spawn_blocking(move || scan.fetch(p, offset));
        }
    }
    ensure!(!tasks.is_empty(), "no partitions to observe");
    let mut refresh = Instant::now() + Duration::from_secs(5);
    while !tasks.is_empty() || !rx.is_empty() {
        tokio::select! {
            _=cancel.cancelled()=>bail!("observe cancelled"),
            Some(result)=tasks.join_next(),if !tasks.is_empty()=>{result??;}
            Some(record)=rx.recv()=>{
                window.record(ctx,decode(&record,anchor,window))?;
            }
            _=tokio::time::sleep_until(refresh),if selected.is_none()&&refresh<deadline=>{
                let scan_clone=scan.clone();
                let ids=tokio::task::spawn_blocking(move||partitions(&scan_clone.client.reader(scan_clone.wait)?,&scan_clone.topic)).await??;
                for p in ids{
                    if known.insert(p){
                        let scan=scan.clone();
                        tasks.spawn_blocking(move||scan.fetch(p,0));
                    }
                }
                refresh=Instant::now()+Duration::from_secs(5);
            }
        }
    }
    Ok(())
}

#[tracing::instrument(name="atlasuri.kafka.observe",skip_all,fields(step=%step.name))]
#[hotpath::measure]
pub async fn execute(
    step: &Step,
    ctx: &VuContext,
    cancel: &CancellationToken,
) -> ConnectorResult<ProtocolResponse> {
    let mut window = Window::new(step, ctx).map_err(|e| ConnectorError::config(e.to_string()))?;
    let (duration, since) =
        self::window(step).map_err(|e| ConnectorError::config(e.to_string()))?;
    let anchor = if since.is_some() {
        ctx.observe_anchors
            .get(&step.name)
            .cloned()
            .ok_or_else(|| ConnectorError::config("observe trigger did not run"))?
    } else {
        let action = ArmAction {
            observers: vec![step.name.clone()],
            connection: step.connection.clone(),
            endpoint: step.endpoint.clone(),
            tls_profile: step.tls_profile.clone(),
            topic: step.topic.clone().unwrap_or_default(),
            partitions: window
                .config
                .selected()
                .map_err(|e| ConnectorError::config(e.to_string()))?,
        };
        match tokio::time::timeout(duration, arm(ctx, &action)).await {
            Ok(Ok(a)) => a,
            Ok(Err(e)) => return Ok(window.finish(Some((503, e.to_string())))),
            Err(_) => return Ok(window.finish(Some((503, "Kafka arm timed out".into())))),
        }
    };
    let deadline = anchor.ended + duration;
    if deadline <= Instant::now() {
        return Ok(window.finish(Some((408, "observe window expired before scan".into()))));
    }
    let error = scan(&mut window, &anchor, ctx, deadline, cancel)
        .await
        .err()
        .map(|e| (503, e.to_string()));
    Ok(window.finish(error))
}
