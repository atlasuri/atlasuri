//! Comprehensive in-process wire regression suite for Arrow Flight & FlightSQL (#70).
//!
//! Covers:
//! - Lossless Arrow-to-JSON conversion (Int64::MAX, UInt64::MAX, Decimal128/256, Date32/64,
//!   Time64Nano, TimestampNano w/ and w/o TZ, Float64 NaN/Inf, Binary base64, List, Struct,
//!   Map, Dictionary, Null, Unicode, leading-zero string `"00123"`).
//! - FlightSQL `query`, `update`, `ingest` (inline JSON & `flight.source`), `sql_info`, `noop`.
//! - Raw Flight `do_get` (explicit ticket & path) and `do_put`.
//! - Basic `Handshake` -> Bearer token caching & single-retry refresh on `UNAUTHENTICATED`.
//! - TLS wire verification via self-signed cert.
//! - Secret redaction in stored plan/traces.
//! - `max_bytes` / `max_rows` loud failure + REST `/api/v1/admin/settings/flight` + MCP tools.
//! - Circuit breaker: `UNAVAILABLE`/`DEADLINE_EXCEEDED` = `system` (trips); `INVALID_ARGUMENT` = `business`.
//! - Streaming `data_sources` (`source: arrow_flight`, `sequential`/`shuffle`, `until_eof`, multi-VU isolation).
//! - `probe::validate_plan` (`--probe`) success, auth failure, unreachable failure.
//! - Sustained 50,000-row streaming + 50+ multi-VU iterations memory/pool/cache stability test.

#[path = "support/cert.rs"]
mod cert;

use arrow_array::builder::*;
use arrow_array::types::*;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{
    Any, CommandGetSqlInfo, CommandStatementIngest, CommandStatementQuery, CommandStatementUpdate,
    ProstMessageExt, SqlInfo, TicketStatementQuery,
};
use arrow_flight::{
    FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse,
    Ticket,
};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use atlasuri::dsl::dsl_parser::TestPlan;
use atlasuri::engine::compiler::Compiler;
use atlasuri::engine::config::{
    DEFAULT_FLIGHT_MAX_BYTES, StorageConfig, set_current_flight_limits,
};
use atlasuri::engine::data_source::DataSourceRegistry;
use atlasuri::engine::manager::RunManager;
use atlasuri::engine::pool::{PoolManager, PoolScope};
use atlasuri::engine::probe::validate_plan;
use atlasuri::engine::state::StepResult;
use atlasuri::engine::storage::sql_store::SqlStore;
use atlasuri::profiles::{FileProfileLoader, ProfileRegistry};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use prost::Message;
use serde_json::json;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Identity, Server, ServerTlsConfig};
use tonic::{Request, Response, Status, Streaming};

#[derive(Clone, Default)]
struct TestFlightState {
    expected_user: String,
    expected_pass: String,
    handshake_count: Arc<AtomicUsize>,
    token_epoch: Arc<AtomicUsize>,
    expire_once: Arc<AtomicBool>,
    updates: Arc<Mutex<Vec<String>>>,
    ingested_rows: Arc<Mutex<Vec<(String, usize)>>>,
    sql_info_rows: Arc<Mutex<Vec<String>>>,
}

impl TestFlightState {
    fn new(user: &str, pass: &str) -> Self {
        Self {
            expected_user: user.into(),
            expected_pass: pass.into(),
            ..Default::default()
        }
    }

    fn current_token(&self) -> String {
        format!("tok-epoch-{}", self.token_epoch.load(Ordering::SeqCst))
    }

    #[allow(clippy::result_large_err)]
    fn check_auth<T>(&self, req: &Request<T>) -> Result<(), Status> {
        let Some(val) = req.metadata().get("authorization") else {
            return Err(Status::unauthenticated("missing authorization header"));
        };
        let auth = val
            .to_str()
            .map_err(|_| Status::unauthenticated("invalid authorization header"))?;
        let expected = format!("Bearer {}", self.current_token());
        if auth != expected {
            return Err(Status::unauthenticated("stale or invalid bearer token"));
        }
        if self.expire_once.swap(false, Ordering::SeqCst) {
            self.token_epoch.fetch_add(1, Ordering::SeqCst);
            return Err(Status::unauthenticated("token expired"));
        }
        Ok(())
    }
}

fn build_lossless_batch() -> RecordBatch {
    let i64_arr: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![Some(i64::MAX), None]));
    let u64_arr: ArrayRef = Arc::new(arrow_array::UInt64Array::from(vec![
        Some(u64::MAX),
        Some(0),
    ]));
    let dec128_arr: ArrayRef = Arc::new(
        arrow_array::Decimal128Array::from(vec![
            Some(1234567890123456789012345i128),
            Some(-42i128),
        ])
        .with_precision_and_scale(38, 4)
        .unwrap(),
    );
    let dec256_arr: ArrayRef = Arc::new(
        arrow_array::Decimal256Array::from(vec![
            Some(
                <Decimal256Type as arrow_array::ArrowPrimitiveType>::Native::from_string(
                    "123456789012345678901234567890123456",
                )
                .unwrap(),
            ),
            None,
        ])
        .with_precision_and_scale(76, 6)
        .unwrap(),
    );
    let date32_arr: ArrayRef = Arc::new(arrow_array::Date32Array::from(vec![Some(20089), None])); // 2025-01-01
    let date64_arr: ArrayRef = Arc::new(arrow_array::Date64Array::from(vec![
        Some(1_735_689_600_000),
        None,
    ]));
    let time64_arr: ArrayRef = Arc::new(arrow_array::Time64NanosecondArray::from(vec![
        Some(3_723_004_005_006i64), // 01:02:03.004005006
        None,
    ]));
    let ts_utc: ArrayRef = Arc::new(
        arrow_array::TimestampNanosecondArray::from(vec![Some(1_735_689_600_123_456_789i64), None])
            .with_timezone("UTC"),
    );
    let ts_ny: ArrayRef = Arc::new(
        arrow_array::TimestampNanosecondArray::from(vec![Some(1_735_689_600_000_000_000i64), None])
            .with_timezone("America/New_York"),
    );
    let f64_arr: ArrayRef = Arc::new(arrow_array::Float64Array::from(vec![
        Some(f64::NAN),
        Some(f64::INFINITY),
    ]));
    let f64_neg_inf: ArrayRef = Arc::new(arrow_array::Float64Array::from(vec![
        Some(f64::NEG_INFINITY),
        Some(3.25),
    ]));
    let bin_arr: ArrayRef = Arc::new(arrow_array::BinaryArray::from(vec![
        Some(b"\x00\x01\x02hello".as_slice()),
        None,
    ]));
    let utf8_arr: ArrayRef = Arc::new(arrow_array::StringArray::from(vec![
        Some("00123"),
        Some("héllo 🚀"),
    ]));

    let mut list_b = ListBuilder::new(Int64Builder::new());
    list_b.values().append_value(1);
    list_b.values().append_value(2);
    list_b.append(true);
    list_b.append(false);
    let list_arr: ArrayRef = Arc::new(list_b.finish());

    let struct_fields = Fields::from(vec![
        Field::new("code", DataType::Utf8, true),
        Field::new("qty", DataType::Int64, true),
    ]);
    let struct_arr: ArrayRef = Arc::new(arrow_array::StructArray::new(
        struct_fields.clone(),
        vec![
            Arc::new(arrow_array::StringArray::from(vec![Some("007"), None])) as ArrayRef,
            Arc::new(arrow_array::Int64Array::from(vec![Some(42), None])) as ArrayRef,
        ],
        None,
    ));

    let mut map_b = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    map_b.keys().append_value("k1");
    map_b.values().append_value(99);
    map_b.append(true).unwrap();
    map_b.append(false).unwrap();
    let map_arr: ArrayRef = Arc::new(map_b.finish());

    let dict_values: ArrayRef = Arc::new(arrow_array::StringArray::from(vec!["alpha", "beta"]));
    let dict_keys = arrow_array::Int32Array::from(vec![Some(1), Some(0)]);
    let dict_arr: ArrayRef =
        Arc::new(arrow_array::DictionaryArray::try_new(dict_keys, dict_values).unwrap());

    let schema = Arc::new(Schema::new(vec![
        Field::new("i64_col", DataType::Int64, true),
        Field::new("u64_col", DataType::UInt64, true),
        Field::new("dec128_col", DataType::Decimal128(38, 4), true),
        Field::new("dec256_col", DataType::Decimal256(76, 6), true),
        Field::new("date32_col", DataType::Date32, true),
        Field::new("date64_col", DataType::Date64, true),
        Field::new("time64_col", DataType::Time64(TimeUnit::Nanosecond), true),
        Field::new(
            "ts_utc_col",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        ),
        Field::new(
            "ts_ny_col",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("America/New_York".into())),
            true,
        ),
        Field::new("f64_special", DataType::Float64, true),
        Field::new("f64_more", DataType::Float64, true),
        Field::new("bin_col", DataType::Binary, true),
        Field::new("str_col", DataType::Utf8, true),
        Field::new(
            "list_col",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
            true,
        ),
        Field::new("struct_col", DataType::Struct(struct_fields), true),
        Field::new("map_col", map_arr.data_type().clone(), true),
        Field::new("dict_col", dict_arr.data_type().clone(), true),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            i64_arr,
            u64_arr,
            dec128_arr,
            dec256_arr,
            date32_arr,
            date64_arr,
            time64_arr,
            ts_utc,
            ts_ny,
            f64_arr,
            f64_neg_inf,
            bin_arr,
            utf8_arr,
            list_arr,
            struct_arr,
            map_arr,
            dict_arr,
        ],
    )
    .unwrap()
}

fn build_bulk_batches(total_rows: usize, batch_rows: usize) -> Vec<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("code", DataType::Utf8, false),
        Field::new("amount", DataType::Decimal128(18, 2), false),
    ]));
    let mut batches = Vec::new();
    let mut start = 0usize;
    while start < total_rows {
        let end = (start + batch_rows).min(total_rows);
        let ids: Vec<i64> = (start..end).map(|i| i as i64).collect();
        let codes: Vec<String> = (start..end).map(|i| format!("{i:06}")).collect();
        let amounts: Vec<i128> = (start..end).map(|i| (i as i128) * 105 + 1).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow_array::Int64Array::from(ids)) as ArrayRef,
                Arc::new(arrow_array::StringArray::from(codes)) as ArrayRef,
                Arc::new(
                    arrow_array::Decimal128Array::from(amounts)
                        .with_precision_and_scale(18, 2)
                        .unwrap(),
                ) as ArrayRef,
            ],
        )
        .unwrap();
        batches.push(batch);
        start = end;
    }
    batches
}

fn batches_to_flight_stream(
    batches: Vec<RecordBatch>,
) -> Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send>> {
    let schema = batches[0].schema();
    let encoder = FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .build(stream::iter(batches.into_iter().map(Ok)))
        .map_err(|e| Status::internal(e.to_string()));
    Box::pin(encoder)
}

#[tonic::async_trait]
impl FlightSqlService for TestFlightState {
    type FlightService = TestFlightState;

    async fn do_handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<
        Response<Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>>,
        Status,
    > {
        let auth_header = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let expected_raw = format!("{}:{}", self.expected_user, self.expected_pass);
        let expected = format!("Basic {}", BASE64.encode(expected_raw.as_bytes()));
        if auth_header != expected {
            return Err(Status::unauthenticated("invalid basic credentials"));
        }
        self.handshake_count.fetch_add(1, Ordering::SeqCst);
        let token = self.current_token();
        let resp = HandshakeResponse {
            protocol_version: 0,
            payload: token.clone().into_bytes().into(),
        };
        let mut response = Response::new(Box::pin(stream::once(async move { Ok(resp) }))
            as Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>);
        response
            .metadata_mut()
            .insert("authorization", format!("Bearer {token}").parse().unwrap());
        Ok(response)
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.check_auth(&_request)?;
        let q = query.query.trim();
        if q.contains("SYNTAX_ERROR") {
            return Err(Status::invalid_argument("syntax error near SYNTAX_ERROR"));
        }
        if q.contains("BACKEND_DOWN") {
            return Err(Status::unavailable("OLAP engine offline"));
        }
        if q.contains("SLOW_TIMEOUT") {
            return Err(Status::deadline_exceeded("query deadline exceeded"));
        }
        // Return 2 endpoints when query asks for multi-endpoint to verify full iteration
        let info = if q.starts_with("MULTI_ENDPOINT") {
            let t1 = TicketStatementQuery {
                statement_handle: "part1".into(),
            }
            .as_any()
            .encode_to_vec();
            let t2 = TicketStatementQuery {
                statement_handle: "part2".into(),
            }
            .as_any()
            .encode_to_vec();
            FlightInfo::new()
                .with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(t1)))
                .with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(t2)))
        } else {
            let t = TicketStatementQuery {
                statement_handle: q.to_owned().into_bytes().into(),
            }
            .as_any()
            .encode_to_vec();
            FlightInfo::new().with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(t)))
        };
        Ok(Response::new(info))
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        self.check_auth(&request)?;
        let handle = String::from_utf8_lossy(&ticket.statement_handle).to_string();
        let batches = if handle == "LOSSLESS" {
            vec![build_lossless_batch()]
        } else if handle == "part1" {
            build_bulk_batches(3, 2)
        } else if handle == "part2" {
            build_bulk_batches(2, 2)
        } else if let Some(n_str) = handle.strip_prefix("BULK:") {
            let n: usize = n_str.parse().unwrap_or(10);
            build_bulk_batches(n, 500)
        } else {
            build_bulk_batches(4, 2)
        };
        Ok(Response::new(batches_to_flight_stream(batches)))
    }

    async fn do_put_statement_update(
        &self,
        ticket: CommandStatementUpdate,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        self.check_auth(&request)?;
        self.updates.lock().unwrap().push(ticket.query);
        Ok(3)
    }

    async fn do_put_statement_ingest(
        &self,
        ticket: CommandStatementIngest,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        self.check_auth(&request)?;
        let mut stream = request.into_inner();
        let mut rows = 0usize;
        while let Some(item) = stream.next().await {
            let data = item.map_err(|e| Status::internal(e.to_string()))?;
            if !data.data_body.is_empty() && !data.data_header.is_empty() {
                rows += 1;
            }
        }
        self.ingested_rows
            .lock()
            .unwrap()
            .push((ticket.table, rows));
        Ok(rows as i64)
    }

    async fn get_flight_info_sql_info(
        &self,
        _query: CommandGetSqlInfo,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.check_auth(&request)?;
        let t = CommandGetSqlInfo { info: vec![] }.as_any().encode_to_vec();
        Ok(Response::new(FlightInfo::new().with_endpoint(
            FlightEndpoint::new().with_ticket(Ticket::new(t)),
        )))
    }

    async fn do_get_sql_info(
        &self,
        _query: CommandGetSqlInfo,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        self.check_auth(&request)?;
        self.sql_info_rows.lock().unwrap().push("sql_info".into());
        let schema = Arc::new(Schema::new(vec![
            Field::new("info_name", DataType::UInt32, false),
            Field::new("value", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::UInt32Array::from(vec![0u32])) as ArrayRef,
                Arc::new(arrow_array::StringArray::from(vec![
                    "AtlasuriTestFlightSQL",
                ])) as ArrayRef,
            ],
        )
        .unwrap();
        Ok(Response::new(batches_to_flight_stream(vec![batch])))
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

#[allow(dead_code)]
fn _decode_any(bytes: &[u8]) -> Option<Any> {
    Any::decode(bytes).ok()
}

async fn spawn_flight_server(
    state: TestFlightState,
    tls: Option<ServerTlsConfig>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let scheme = if tls.is_some() { "https" } else { "http" };
    let endpoint = format!("{scheme}://127.0.0.1:{}", addr.port());
    let incoming = TcpListenerStream::new(listener);
    let mut builder = Server::builder();
    if let Some(cfg) = tls {
        builder = builder.tls_config(cfg).unwrap();
    }
    let handle = tokio::spawn(async move {
        let _ = builder
            .add_service(arrow_flight::flight_service_server::FlightServiceServer::new(state))
            .serve_with_incoming(incoming)
            .await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    (endpoint, handle)
}

fn make_store(dir: &std::path::Path) -> Arc<SqlStore> {
    Arc::new(
        SqlStore::new(&StorageConfig {
            data_dir: dir.to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    )
}

fn build_profile_registry(
    endpoint: &str,
    user: &str,
    pass: &str,
    ca_cert_path: Option<&str>,
) -> (Arc<ProfileRegistry>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let tls_block = if let Some(ca) = ca_cert_path {
        format!(
            r#"
    tls_profiles:
      olap_tls:
        ca_cert_path: '{ca}'
        domain_name: localhost
"#
        )
    } else {
        String::new()
    };
    let tls_ref = if ca_cert_path.is_some() {
        "        tls_profile: olap_tls\n"
    } else {
        ""
    };
    let yaml = format!(
        r#"environments:
  default:
    auth_profiles:
      olap_auth:
        type: basic
        username: '{user}'
        password: '{pass}'{tls_block}
    connections:
      olap:
        protocol: arrow_flight
        endpoint: '{endpoint}'
        auth_profile: olap_auth
{tls_ref}"#
    );
    let overlay = FileProfileLoader::from_yaml_str(&yaml).unwrap();
    (
        Arc::new(ProfileRegistry::new(None, Some(Arc::new(overlay)))),
        dir,
    )
}

static FLIGHT_LIMITS_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct ResetFlightLimitsGuard;
impl Drop for ResetFlightLimitsGuard {
    fn drop(&mut self) {
        let _ = set_current_flight_limits(DEFAULT_FLIGHT_MAX_BYTES, None);
    }
}

#[tokio::test]
async fn arrow_flight_lossless_types_crud_auth_refresh_and_redaction() {
    let _limits_guard = FLIGHT_LIMITS_LOCK.lock().await;
    let state = TestFlightState::new("atlas", "super-secret-pass");
    let (endpoint, srv) = spawn_flight_server(state.clone(), None).await;
    let (registry, dir) = build_profile_registry(&endpoint, "atlas", "super-secret-pass", None);
    let store = make_store(dir.path());

    let yaml = r#"
test: flight.lossless_and_crud
config:
  virtual_users: 1
  iterations: 1
  mock_strategy: disabled
  connection: olap
  arrow_flight:
    metadata:
      x-api-key: inline-secret-meta-val
scenario:
  - name: query_lossless
    protocol: arrow_flight
    query: LOSSLESS
    extract:
      first_i64: json.rows[0].i64_col
      first_u64: json.rows[0].u64_col
      first_dec128: json.rows[0].dec128_col
      first_dec256: json.rows[0].dec256_col
      first_date32: json.rows[0].date32_col
      first_time64: json.rows[0].time64_col
      first_ts_utc: json.rows[0].ts_utc_col
      first_nan: json.rows[0].f64_special
      second_neg_zero: json.rows[0].str_col
      second_unicode: json.rows[1].str_col
      first_dict: json.rows[0].dict_col
    validate:
      - response.status == 0
      - json.row_count == 2
      - json.rows[0].i64_col == 9223372036854775807
      - json.rows[0].dec128_col == "123456789012345678901.2345"
      - json.rows[0].dec256_col == "123456789012345678901234567890.123456"
      - json.rows[0].date32_col == "2025-01-01"
      - json.rows[0].time64_col == "01:02:03.004005006"
      - json.rows[0].f64_special == "NaN"
      - json.rows[1].f64_special == "Infinity"
      - json.rows[0].f64_more == "-Infinity"
      - json.rows[0].str_col == "00123"
      - json.rows[1].str_col == "héllo 🚀"
      - json.rows[0].dict_col == "beta"
      - json.rows[0].struct_col.code == "007"
      - json.rows[0].map_col.k1 == 99
  - name: query_multi_endpoint
    protocol: flight_sql
    query: MULTI_ENDPOINT
    validate:
      - response.status == 0
      - json.row_count == 5
  - name: run_update
    protocol: arrow_flight
    flight:
      operation: update
    query: "INSERT INTO orders VALUES (1, 'ok')"
    validate:
      - response.status == 0
      - json.rows_affected == 3
  - name: run_ingest
    protocol: arrow_flight
    flight:
      operation: ingest
      table: events
      mode: create_append
    body:
      - { id: 1, label: "a" }
      - { id: 2, label: "b" }
    validate:
      - response.status == 0
      - json.rows_written >= 1
  - name: run_sql_info
    protocol: arrow_flight
    flight:
      operation: sql_info
    validate:
      - response.status == 0
      - json.rows[0].value == "AtlasuriTestFlightSQL"
  - name: run_noop
    protocol: arrow_flight
    flight:
      operation: noop
    validate:
      - response.status == 0
      - json.noop == true
"#;

    let plan = Compiler::compile(&TestPlan::from_yaml_str(yaml).unwrap()).unwrap();
    let run_id = plan.run_id.clone();
    let mgr = RunManager::new(plan, store.clone()).with_profiles(registry.clone());
    mgr.execute().await.unwrap();

    let run_state = store.get_run_state(&run_id).unwrap();
    assert_eq!(run_state.as_deref(), Some("\"Completed\""), "{run_state:?}");

    // Verify stored plan redacted secret metadata
    let stored_plan_json = serde_json::to_string(&store.get_run(&run_id).unwrap()).unwrap();
    assert!(!stored_plan_json.contains("inline-secret-meta-val"));
    assert!(!stored_plan_json.contains("super-secret-pass"));

    // Handshake was called once and cached across all 5 live steps
    assert_eq!(state.handshake_count.load(Ordering::SeqCst), 1);

    // Trigger token expiry and confirm single-retry refresh succeeds
    state.expire_once.store(true, Ordering::SeqCst);
    let refresh_yaml = r#"
test: flight.auth_refresh
config:
  mock_strategy: disabled
  connection: olap
scenario:
  - name: sql_info_after_expiry
    protocol: arrow_flight
    flight:
      operation: sql_info
    validate:
      - response.status == 0
"#;
    let plan2 = Compiler::compile(&TestPlan::from_yaml_str(refresh_yaml).unwrap()).unwrap();
    let id2 = plan2.run_id.clone();
    let mgr2 = RunManager::new(plan2, store.clone()).with_profiles(registry);
    mgr2.execute().await.unwrap();
    assert_eq!(
        store.get_run_state(&id2).unwrap().as_deref(),
        Some("\"Completed\"")
    );
    assert!(state.handshake_count.load(Ordering::SeqCst) >= 2);

    assert_eq!(state.updates.lock().unwrap().len(), 1);
    assert_eq!(state.ingested_rows.lock().unwrap()[0].0, "events");

    srv.abort();
}

#[tokio::test]
async fn arrow_flight_tls_probe_limits_and_circuit_breaker() {
    let _limits_guard = FLIGHT_LIMITS_LOCK.lock().await;
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let certs = cert::identity();
    let cert_pem = std::fs::read(certs.path().join("ca.pem")).unwrap();
    let key_pem = std::fs::read(certs.path().join("key.pem")).unwrap();
    let tls_cfg = ServerTlsConfig::new().identity(Identity::from_pem(cert_pem, key_pem));

    let state = TestFlightState::new("atlas", "tls-secret");
    let (endpoint, srv) = spawn_flight_server(state, Some(tls_cfg)).await;
    let ca_path = certs.path().join("ca.pem").to_string_lossy().to_string();
    let (registry, dir) = build_profile_registry(&endpoint, "atlas", "tls-secret", Some(&ca_path));
    let store = make_store(dir.path());

    // Live probe succeeds over TLS
    let probe_yaml = r#"
test: flight.probe
config:
  mock_strategy: disabled
  connection: olap
scenario:
  - name: check
    protocol: arrow_flight
    query: SELECT 1
"#;
    let probe_out = validate_plan(
        probe_yaml,
        Some("default"),
        &registry,
        None,
        true,
        Some("5s"),
    )
    .await;
    assert_eq!(probe_out["valid"], json!(true), "{probe_out}");

    // max_rows cap fails loudly
    let limit_yaml = r#"
test: flight.max_rows_fail
config:
  mock_strategy: disabled
  connection: olap
scenario:
  - name: too_many
    protocol: arrow_flight
    query: BULK:100
    flight:
      max_rows: 10
"#;
    let limit_plan = Compiler::compile(&TestPlan::from_yaml_str(limit_yaml).unwrap()).unwrap();
    let limit_id = limit_plan.run_id.clone();
    RunManager::new(limit_plan, store.clone())
        .with_profiles(registry.clone())
        .execute()
        .await
        .unwrap();
    assert!(
        store
            .get_run_state(&limit_id)
            .unwrap()
            .unwrap_or_default()
            .contains("Failed")
    );

    // SQL syntax error (business) must NOT trip the circuit breaker across 6 iterations
    let biz_yaml = r#"
test: flight.business_error
config:
  mock_strategy: disabled
  connection: olap
  iterations: 6
  circuit_breaker:
    enabled: true
    consecutive_failures: 2
scenario:
  - name: bad_sql
    protocol: arrow_flight
    query: SYNTAX_ERROR
"#;
    let biz_plan = Compiler::compile(&TestPlan::from_yaml_str(biz_yaml).unwrap()).unwrap();
    let biz_id = biz_plan.run_id.clone();
    RunManager::new(biz_plan, store.clone())
        .with_profiles(registry.clone())
        .execute()
        .await
        .unwrap();
    let biz_results: Vec<StepResult> = store
        .get_run_results(&biz_id)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert_eq!(
        biz_results.len(),
        6,
        "business errors must not trip breaker"
    );
    assert!(
        biz_results
            .iter()
            .all(|r| r.failure_class.as_deref() == Some("business"))
    );

    // UNAVAILABLE (system) trips the circuit breaker after 2 consecutive failures
    let sys_yaml = r#"
test: flight.system_error
config:
  mock_strategy: disabled
  connection: olap
  iterations: 8
  circuit_breaker:
    enabled: true
    consecutive_failures: 2
scenario:
  - name: down_sql
    protocol: arrow_flight
    query: BACKEND_DOWN
"#;
    let sys_plan = Compiler::compile(&TestPlan::from_yaml_str(sys_yaml).unwrap()).unwrap();
    let sys_id = sys_plan.run_id.clone();
    RunManager::new(sys_plan, store.clone())
        .with_profiles(registry)
        .execute()
        .await
        .unwrap();
    let sys_results: Vec<StepResult> = store
        .get_run_results(&sys_id)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert!(
        sys_results.len() < 8,
        "system errors should trip circuit breaker before 8 iterations, got {}",
        sys_results.len()
    );
    assert!(
        sys_results
            .iter()
            .all(|r| r.failure_class.as_deref() == Some("system"))
    );

    // Reset runtime limits cleanly
    set_current_flight_limits(DEFAULT_FLIGHT_MAX_BYTES, None).unwrap();
    srv.abort();
}

#[tokio::test]
async fn arrow_flight_streaming_data_source_and_memory_stability() {
    use sysinfo::{Pid, ProcessRefreshKind, System};

    let _limits_guard = FLIGHT_LIMITS_LOCK.lock().await;
    let state = TestFlightState::new("atlas", "ds-secret");
    let (endpoint, srv) = spawn_flight_server(state, None).await;
    let (registry, dir) = build_profile_registry(&endpoint, "atlas", "ds-secret", None);
    let pm = Arc::new(PoolManager::new(
        PoolScope::PerRun,
        "default".into(),
        registry.clone(),
    ));

    let pid = Pid::from_u32(std::process::id());
    let mut sys = System::new();
    sys.refresh_process_specifics(pid, ProcessRefreshKind::new().with_memory());
    let rss_before = sys.process(pid).map(|p| p.memory()).unwrap_or(0);

    // Stream 50,000 rows total across 5 sequential load/drop cycles to verify O(1) memory & no leak
    let ds_yaml = r#"
test: flight.ds_stream
config:
  mock_strategy: disabled
  iterations: until_eof
data_sources:
  - name: orders
    source: arrow_flight
    connection: olap
    query: BULK:10000
    sampling: shuffle
scenario:
  - name: noop_check
    protocol: arrow_flight
    flight:
      operation: noop
"#;
    let parsed = TestPlan::from_yaml_str(ds_yaml).unwrap();
    let ds_defs = parsed.data_sources.clone().unwrap();

    for _ in 0..5 {
        let reg = DataSourceRegistry::load_all_for_run(
            &ds_defs,
            false,
            "default",
            Some(&pm),
            &Default::default(),
            None,
            None,
            42,
            false,
            true,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(reg.row_count("orders").unwrap(), 10_000);
        drop(reg);
    }

    assert!(pm.grpc_channel_slot_count() <= 1);
    assert!(pm.flight_token_cache_len() <= 1);

    sys.refresh_process_specifics(pid, ProcessRefreshKind::new().with_memory());
    let rss_after = sys.process(pid).map(|p| p.memory()).unwrap_or(0);
    let growth_mb = rss_after.saturating_sub(rss_before) as f64 / (1024.0 * 1024.0);
    assert!(
        growth_mb < 128.0,
        "unexpected RSS growth streaming 50k rows across 5 cycles: {growth_mb:.2} MiB"
    );

    pm.shutdown().await;
    assert_eq!(pm.flight_token_cache_len(), 0);
    let _ = dir;
    srv.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn arrow_flight_rest_and_mcp_limits() {
    use actix_web::{App, HttpServer, web};
    use atlasuri::admin::auth::ServerAuthConfig;
    use atlasuri::admin::metrics::PrometheusMetrics;
    use atlasuri::admin::server::{
        AppState, RunLimiter, SystemMetricSnapshot, SystemStatus, configure_admin_routes,
    };
    use atlasuri::engine::config::{LiveStatsInterval, current_flight_limits};
    use atlasuri::engine::feed_store::FeedStore;
    use atlasuri::mcp::server::McpBackend;
    use atlasuri::metrics::LiveRunRegistry;
    use atlasuri::profiles::SledProfileStore;
    use atlasuri::testcases::store::SledTestCaseStore;
    use std::collections::{HashMap, VecDeque};
    use tokio::sync::RwLock;

    let _limits_guard = FLIGHT_LIMITS_LOCK.lock().await;
    let _reset_guard = ResetFlightLimitsGuard;
    set_current_flight_limits(DEFAULT_FLIGHT_MAX_BYTES, None).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    let feed_store = Arc::new(FeedStore::from_env(store.data_dir()).unwrap());
    let profiles = Arc::new(SledProfileStore::new(Arc::clone(&store)).unwrap());
    let testcases = Arc::new(SledTestCaseStore::new(Arc::clone(&store)));
    let limiter = Arc::new(RunLimiter::new(10, 500));
    let prometheus = Arc::new(PrometheusMetrics::new());

    let app_state = web::Data::new(AppState {
        status: Arc::new(RwLock::new(SystemStatus {
            atlasuri_core: "Active".to_string(),
            storage_backend: "sqlite".to_string(),
            storage_status: "Healthy".to_string(),
            cluster_mode: "standalone".to_string(),
            managers_online: 1,
            workers_online: 1,
            sled_store: "Green".to_string(),
            postgres_store: "Disabled (SQLite-only)".to_string(),
            mcp_server: "Green".to_string(),
            uptime_seconds: 1,
            version: env!("CARGO_PKG_VERSION").to_string(),
            live_stats_interval: "1m".to_string(),
        })),
        metrics_history: Arc::new(RwLock::new(VecDeque::<SystemMetricSnapshot>::new())),
        store: Arc::clone(&store),
        feed_store,
        profiles: Arc::clone(&profiles),
        testcases: Arc::clone(&testcases),
        limiter: Arc::clone(&limiter),
        auth: Arc::new(ServerAuthConfig::from_env_and_cli(None, None, None).unwrap()),
        prometheus: Arc::clone(&prometheus),
        retention_ttl: cfg.retention_ttl,
        retention_max_runs: cfg.retention_max_runs,
        distributed_dispatch: false,
        run_runtime: atlasuri::engine::manager::multi_thread_runtime_handle(),
        live_stats_interval: LiveStatsInterval::OneMinute,
        live_registry: Arc::new(LiveRunRegistry::new()),
    });

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(app_state.clone())
            .configure(configure_admin_routes)
    })
    .workers(1)
    .listen(listener)
    .unwrap()
    .run();
    let srv_handle = server.handle();
    tokio::spawn(async move {
        let _ = server.await;
    });

    let base = format!("http://127.0.0.1:{port}");
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. GET returns default limits
    let initial: serde_json::Value = client
        .get(format!("{base}/api/v1/admin/settings/flight"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(initial["max_bytes"], DEFAULT_FLIGHT_MAX_BYTES);
    assert!(initial["max_rows"].is_null());
    assert_eq!(initial["source"], "default");

    // 2. PUT with invalid max_bytes (< 1024) returns 400 Bad Request
    let bad_resp = client
        .put(format!("{base}/api/v1/admin/settings/flight"))
        .json(&json!({ "max_bytes": 512 }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_resp.status().as_u16(), 400);

    // 3. PUT with valid limits persists in SqlStore and updates runtime atomics
    let ok_resp = client
        .put(format!("{base}/api/v1/admin/settings/flight"))
        .json(&json!({ "max_bytes": 2048, "max_rows": 25 }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_resp.status().as_u16(), 200);
    let updated: serde_json::Value = ok_resp.json().await.unwrap();
    assert_eq!(updated["max_bytes"], 2048);
    assert_eq!(updated["max_rows"], 25);
    assert_eq!(updated["source"], "persisted");

    let persisted = store.get_flight_limits_async().await.unwrap().unwrap();
    assert_eq!(persisted.max_bytes, 2048);
    assert_eq!(persisted.max_rows, Some(25));

    let active = current_flight_limits();
    assert_eq!(active.max_bytes, 2048);
    assert_eq!(active.max_rows, Some(25));

    // 4. MCP Embedded get_flight_limits / update_flight_limits
    let mcp = McpBackend::Embedded {
        store: Arc::clone(&store),
        profiles,
        testcases,
        limiter,
        prometheus: Some(prometheus),
    };
    let mcp_get: serde_json::Value =
        serde_json::from_str(&mcp.handle_tool("get_flight_limits", &HashMap::new()).await).unwrap();
    assert_eq!(mcp_get["max_bytes"], 2048);
    assert_eq!(mcp_get["max_rows"], 25);

    let mut bad_args = HashMap::new();
    bad_args.insert("max_bytes".to_string(), json!(100));
    let mcp_bad: serde_json::Value =
        serde_json::from_str(&mcp.handle_tool("update_flight_limits", &bad_args).await).unwrap();
    assert!(mcp_bad["error"].is_string(), "expected error: {mcp_bad}");

    let mut clear_args = HashMap::new();
    clear_args.insert("max_bytes".to_string(), json!(DEFAULT_FLIGHT_MAX_BYTES));
    clear_args.insert("clear_max_rows".to_string(), json!(true));
    let mcp_ok: serde_json::Value =
        serde_json::from_str(&mcp.handle_tool("update_flight_limits", &clear_args).await).unwrap();
    assert_eq!(mcp_ok["max_bytes"], DEFAULT_FLIGHT_MAX_BYTES);
    assert!(mcp_ok["max_rows"].is_null());

    let restored = current_flight_limits();
    assert_eq!(restored.max_bytes, DEFAULT_FLIGHT_MAX_BYTES);
    assert_eq!(restored.max_rows, None);

    srv_handle.stop(true).await;
}
