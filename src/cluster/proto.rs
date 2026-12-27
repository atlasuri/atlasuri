#![allow(clippy::result_large_err)]

use async_trait::async_trait;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use subtle::ConstantTimeEq as _;
use tonic::body::BoxBody;
use tonic::codec::ProstCodec;
use tonic::metadata::{AsciiMetadataValue, MetadataMap};
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

pub const CLUSTER_SERVICE_NAME: &str = "atlasuri.cluster.v1.ClusterService";
pub const PATH_REGISTER_WORKER: &str = "/atlasuri.cluster.v1.ClusterService/RegisterWorker";
pub const PATH_CLAIM_SHARD: &str = "/atlasuri.cluster.v1.ClusterService/ClaimShard";
pub const PATH_HEARTBEAT_AND_REPORT: &str =
    "/atlasuri.cluster.v1.ClusterService/HeartbeatAndReport";
pub const PATH_COMPLETE_SHARD: &str = "/atlasuri.cluster.v1.ClusterService/CompleteShard";
pub const PATH_DEREGISTER_WORKER: &str = "/atlasuri.cluster.v1.ClusterService/DeregisterWorker";
pub const PATH_STREAM_DATA_SOURCE: &str = "/atlasuri.cluster.v1.ClusterService/StreamDataSource";
pub const PATH_LEASE_DATA_BATCH: &str = "/atlasuri.cluster.v1.ClusterService/LeaseDataBatch";

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct RegisterWorkerRequest {
    #[prost(string, tag = "1")]
    pub worker_id: String,
    #[prost(string, tag = "2")]
    pub hostname: String,
    #[prost(string, tag = "3")]
    pub kind: String,
    #[prost(string, tag = "4")]
    pub version: String,
    #[prost(uint32, tag = "5")]
    pub max_vus: u32,
    #[prost(double, tag = "6")]
    pub cpu_pct: f64,
    #[prost(double, tag = "7")]
    pub mem_used_mb: f64,
    #[prost(double, tag = "8")]
    pub mem_total_mb: f64,
    #[prost(string, tag = "9")]
    pub tags_json: String,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct RegisterWorkerResponse {
    #[prost(string, tag = "1")]
    pub manager_id: String,
    #[prost(uint64, tag = "2")]
    pub heartbeat_interval_ms: u64,
    #[prost(uint64, tag = "3")]
    pub lease_timeout_ms: u64,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ClaimShardRequest {
    #[prost(string, tag = "1")]
    pub worker_id: String,
    #[prost(uint32, tag = "2")]
    pub available_vus: u32,
    #[prost(double, tag = "3")]
    pub cpu_pct: f64,
    #[prost(double, tag = "4")]
    pub mem_pct: f64,
    #[prost(bool, tag = "5")]
    pub accepting_work: bool,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ShardArtifact {
    #[prost(string, tag = "1")]
    pub artifact_name: String,
    #[prost(string, tag = "2")]
    pub content_type: String,
    #[prost(bytes = "vec", tag = "3")]
    pub compressed_bytes: Vec<u8>,
    #[prost(uint64, tag = "4")]
    pub uncompressed_size: u64,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct DataFeedManifest {
    #[prost(string, tag = "1")]
    pub source_name: String,
    #[prost(string, tag = "2")]
    pub sha256: String,
    #[prost(string, tag = "3")]
    pub format: String,
    #[prost(uint64, tag = "4")]
    pub byte_size: u64,
    #[prost(uint32, tag = "5")]
    pub lease_batch_size: u32,
    #[prost(string, tag = "6")]
    pub on_exhausted: String,
    #[prost(bool, tag = "7")]
    pub headerless: bool,
    #[prost(string, tag = "8")]
    pub columns_json: String,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct DataSourceStreamRequest {
    #[prost(string, tag = "1")]
    pub sha256: String,
    #[prost(uint64, tag = "2")]
    pub offset_bytes: u64,
    #[prost(bool, tag = "3")]
    pub sidecar: bool,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct DataChunk {
    #[prost(bytes = "vec", tag = "1")]
    pub data: Vec<u8>,
    #[prost(uint64, tag = "2")]
    pub offset_bytes: u64,
    #[prost(bool, tag = "3")]
    pub eof: bool,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct RowSpanProto {
    #[prost(uint64, tag = "1")]
    pub start_byte: u64,
    #[prost(uint32, tag = "2")]
    pub byte_len: u32,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct LeaseDataBatchRequest {
    #[prost(string, tag = "1")]
    pub run_id: String,
    #[prost(string, tag = "2")]
    pub source_name: String,
    #[prost(uint64, tag = "3")]
    pub batch_size: u64,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct LeaseDataBatchResponse {
    #[prost(message, repeated, tag = "1")]
    pub spans: Vec<RowSpanProto>,
    #[prost(bool, tag = "2")]
    pub exhausted: bool,
    #[prost(uint64, tag = "3")]
    pub remaining: u64,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct WorkerFeedMetricsDelta {
    #[prost(uint64, tag = "1")]
    pub cache_hit_shared: u64,
    #[prost(uint64, tag = "2")]
    pub cache_hit_local: u64,
    #[prost(uint64, tag = "3")]
    pub cache_miss: u64,
    #[prost(uint64, tag = "4")]
    pub stream_rx_bytes: u64,
    #[prost(uint64, tag = "5")]
    pub sidecar_hit: u64,
    #[prost(uint64, tag = "6")]
    pub sidecar_miss: u64,
    #[prost(uint64, tag = "7")]
    pub sidecar_corrupt: u64,
    #[prost(uint64, tag = "8")]
    pub sidecar_version_mismatch: u64,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ClaimShardResponse {
    #[prost(bool, tag = "1")]
    pub has_shard: bool,
    #[prost(string, tag = "2")]
    pub shard_id: String,
    #[prost(string, tag = "3")]
    pub run_id: String,
    #[prost(uint32, tag = "4")]
    pub shard_index: u32,
    #[prost(uint32, tag = "5")]
    pub total_shards: u32,
    #[prost(uint32, tag = "6")]
    pub vu_start: u32,
    #[prost(uint32, tag = "7")]
    pub vu_end: u32,
    #[prost(uint32, tag = "8")]
    pub total_vus: u32,
    #[prost(int64, tag = "9")]
    pub run_start_epoch_ms: i64,
    #[prost(string, tag = "10")]
    pub plan_json: String,
    #[prost(string, tag = "11")]
    pub scoped_bundle_json: String,
    #[prost(message, repeated, tag = "12")]
    pub artifacts: Vec<ShardArtifact>,
    #[prost(uint32, tag = "13")]
    pub max_stored_traces: u32,
    #[prost(message, repeated, tag = "14")]
    pub data_feeds: Vec<DataFeedManifest>,
    #[prost(uint32, tag = "15")]
    pub shard_epoch: u32,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct MetricBucketProto {
    #[prost(string, tag = "1")]
    pub run_id: String,
    #[prost(string, tag = "2")]
    pub shard_id: String,
    #[prost(string, tag = "3")]
    pub worker_id: String,
    #[prost(int64, tag = "4")]
    pub bucket_start_ms: i64,
    #[prost(string, tag = "5")]
    pub step_name: String,
    #[prost(string, tag = "6")]
    pub protocol: String,
    #[prost(uint64, tag = "7")]
    pub passed_count: u64,
    #[prost(uint64, tag = "8")]
    pub failed_count: u64,
    #[prost(uint64, tag = "9")]
    pub unrecovered_failures: u64,
    #[prost(uint64, tag = "10")]
    pub min_latency_ms: u64,
    #[prost(uint64, tag = "11")]
    pub max_latency_ms: u64,
    #[prost(uint64, tag = "12")]
    pub sum_latency_ms: u64,
    #[prost(bytes = "vec", tag = "13")]
    pub histogram_v2_deflate: Vec<u8>,
    #[prost(string, tag = "14")]
    pub custom_metrics_json: String,
    #[prost(uint64, tag = "15")]
    pub bucket_duration_ms: u64,
    #[prost(uint32, tag = "16")]
    pub shard_epoch: u32,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct StepTraceProto {
    #[prost(string, tag = "1")]
    pub run_id: String,
    #[prost(string, tag = "2")]
    pub trace_key: String,
    #[prost(uint32, tag = "3")]
    pub vu_id: u32,
    #[prost(uint64, tag = "4")]
    pub iteration: u64,
    #[prost(string, tag = "5")]
    pub task_id: String,
    #[prost(string, tag = "6")]
    pub step_name: String,
    #[prost(uint32, tag = "7")]
    pub retry_attempt: u32,
    #[prost(string, tag = "8")]
    pub status: String,
    #[prost(uint64, tag = "9")]
    pub latency_ms: u64,
    #[prost(int64, tag = "10")]
    pub executed_at_ms: i64,
    #[prost(string, tag = "11")]
    pub result_json: String,
    #[prost(uint32, tag = "12")]
    pub shard_epoch: u32,
    #[prost(string, tag = "13")]
    pub shard_id: String,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ShardLiveStateProto {
    #[prost(string, tag = "1")]
    pub run_id: String,
    #[prost(string, tag = "2")]
    pub shard_id: String,
    #[prost(string, tag = "3")]
    pub vu_stats_json: String,
    #[prost(string, tag = "4")]
    pub resource_stats_json: String,
    #[prost(btree_map = "string, uint64", tag = "5")]
    pub skip_reasons: std::collections::BTreeMap<String, u64>,
    #[prost(bool, tag = "6")]
    pub step_traces_truncated: bool,
    #[prost(string, tag = "7")]
    pub failure_groups_json: String,
    #[prost(uint32, tag = "12")]
    pub active_vus: u32,
    #[prost(uint32, tag = "13")]
    pub shard_epoch: u32,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct HeartbeatAndReportRequest {
    #[prost(string, tag = "1")]
    pub worker_id: String,
    #[prost(uint32, tag = "2")]
    pub active_vus: u32,
    #[prost(uint32, tag = "3")]
    pub available_vus: u32,
    #[prost(uint32, tag = "4")]
    pub active_shards: u32,
    #[prost(double, tag = "5")]
    pub cpu_pct: f64,
    #[prost(double, tag = "6")]
    pub mem_used_mb: f64,
    #[prost(double, tag = "7")]
    pub mem_total_mb: f64,
    #[prost(double, tag = "8")]
    pub mem_pct: f64,
    #[prost(bool, tag = "9")]
    pub accepting_work: bool,
    #[prost(string, repeated, tag = "10")]
    pub active_shard_ids: Vec<String>,
    #[prost(message, repeated, tag = "11")]
    pub metric_buckets: Vec<MetricBucketProto>,
    #[prost(message, repeated, tag = "12")]
    pub step_traces: Vec<StepTraceProto>,
    #[prost(message, optional, tag = "13")]
    pub feed_metrics: Option<WorkerFeedMetricsDelta>,
    #[prost(message, repeated, tag = "14")]
    pub shard_live_states: Vec<ShardLiveStateProto>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ShardCommand {
    #[prost(string, tag = "1")]
    pub shard_id: String,
    #[prost(bool, tag = "2")]
    pub should_cancel: bool,
    #[prost(uint32, optional, tag = "3")]
    pub target_active_vus: Option<u32>,
    #[prost(bool, tag = "4")]
    pub graceful_stop: bool,
    #[prost(bool, tag = "5")]
    pub drain_requested: bool,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct HeartbeatAndReportResponse {
    #[prost(string, tag = "1")]
    pub manager_id: String,
    #[prost(int64, tag = "2")]
    pub server_time_ms: i64,
    #[prost(message, repeated, tag = "3")]
    pub commands: Vec<ShardCommand>,
    #[prost(uint32, optional, tag = "10")]
    pub target_active_vus: Option<u32>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct CompleteShardRequest {
    #[prost(string, tag = "1")]
    pub worker_id: String,
    #[prost(string, tag = "2")]
    pub shard_id: String,
    #[prost(string, tag = "3")]
    pub run_id: String,
    #[prost(string, tag = "4")]
    pub terminal_status: String,
    #[prost(string, tag = "5")]
    pub error_message: String,
    #[prost(string, tag = "6")]
    pub hard_error_message: String,
    #[prost(string, tag = "7")]
    pub vu_stats_json: String,
    #[prost(string, tag = "8")]
    pub resource_stats_json: String,
    #[prost(bool, tag = "9")]
    pub step_traces_truncated: bool,
    #[prost(message, repeated, tag = "10")]
    pub final_metric_buckets: Vec<MetricBucketProto>,
    #[prost(message, repeated, tag = "11")]
    pub final_step_traces: Vec<StepTraceProto>,
    #[prost(btree_map = "string, uint64", tag = "12")]
    pub skip_reasons: std::collections::BTreeMap<String, u64>,
    #[prost(message, optional, tag = "13")]
    pub feed_metrics: Option<WorkerFeedMetricsDelta>,
    #[prost(string, tag = "14")]
    pub failure_groups_json: String,
    #[prost(uint32, tag = "15")]
    pub shard_epoch: u32,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct CompleteShardResponse {
    #[prost(bool, tag = "1")]
    pub acknowledged: bool,
    #[prost(bool, tag = "2")]
    pub run_finalized: bool,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct DeregisterWorkerRequest {
    #[prost(string, tag = "1")]
    pub worker_id: String,
    #[prost(bool, tag = "2")]
    pub draining: bool,
    #[prost(string, repeated, tag = "3")]
    pub draining_shard_ids: Vec<String>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct DeregisterWorkerResponse {
    #[prost(bool, tag = "1")]
    pub acknowledged: bool,
}

/// Validates constant-time Bearer `authorization` metadata when `expected_token` is configured.
pub fn verify_worker_token(
    metadata: &MetadataMap,
    expected_token: Option<&str>,
) -> Result<(), Status> {
    let Some(expected) = expected_token.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    let header_val = metadata
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| Status::unauthenticated("missing worker authorization token"))?;
    let provided = header_val
        .get(..7)
        .filter(|prefix| prefix.eq_ignore_ascii_case("bearer "))
        .map(|_| header_val[7..].trim())
        .ok_or_else(|| Status::unauthenticated("invalid authorization scheme"))?;
    let matches: bool = provided.as_bytes().ct_eq(expected.as_bytes()).into();
    if matches {
        Ok(())
    } else {
        Err(Status::unauthenticated(
            "invalid worker authorization token",
        ))
    }
}

#[async_trait]
pub trait ClusterService: Send + Sync + 'static {
    async fn register_worker(
        &self,
        request: Request<RegisterWorkerRequest>,
    ) -> Result<Response<RegisterWorkerResponse>, Status>;

    async fn claim_shard(
        &self,
        request: Request<ClaimShardRequest>,
    ) -> Result<Response<ClaimShardResponse>, Status>;

    async fn heartbeat_and_report(
        &self,
        request: Request<HeartbeatAndReportRequest>,
    ) -> Result<Response<HeartbeatAndReportResponse>, Status>;

    async fn complete_shard(
        &self,
        request: Request<CompleteShardRequest>,
    ) -> Result<Response<CompleteShardResponse>, Status>;

    async fn deregister_worker(
        &self,
        request: Request<DeregisterWorkerRequest>,
    ) -> Result<Response<DeregisterWorkerResponse>, Status>;

    type StreamDataSourceStream: tokio_stream::Stream<Item = Result<DataChunk, Status>>
        + Send
        + 'static;

    async fn stream_data_source(
        &self,
        request: Request<DataSourceStreamRequest>,
    ) -> Result<Response<Self::StreamDataSourceStream>, Status>;

    async fn lease_data_batch(
        &self,
        request: Request<LeaseDataBatchRequest>,
    ) -> Result<Response<LeaseDataBatchResponse>, Status>;
}

/// Tonic gRPC server adapter for [`ClusterService`].
#[derive(Clone)]
pub struct ClusterServiceServer<T: ClusterService> {
    inner: Arc<T>,
}

impl<T: ClusterService> ClusterServiceServer<T> {
    #[must_use]
    pub fn new(inner: T) -> Self {
        Self {
            inner: Arc::new(inner),
        }
    }
}

impl<T: ClusterService> tonic::server::NamedService for ClusterServiceServer<T> {
    const NAME: &'static str = CLUSTER_SERVICE_NAME;
}

struct RegisterWorkerSvc<T: ClusterService>(Arc<T>);
impl<T: ClusterService> tonic::server::UnaryService<RegisterWorkerRequest>
    for RegisterWorkerSvc<T>
{
    type Response = RegisterWorkerResponse;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;

    fn call(&mut self, request: Request<RegisterWorkerRequest>) -> Self::Future {
        let inner = Arc::clone(&self.0);
        Box::pin(async move { inner.register_worker(request).await })
    }
}

struct ClaimShardSvc<T: ClusterService>(Arc<T>);
impl<T: ClusterService> tonic::server::UnaryService<ClaimShardRequest> for ClaimShardSvc<T> {
    type Response = ClaimShardResponse;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;

    fn call(&mut self, request: Request<ClaimShardRequest>) -> Self::Future {
        let inner = Arc::clone(&self.0);
        Box::pin(async move { inner.claim_shard(request).await })
    }
}

struct HeartbeatAndReportSvc<T: ClusterService>(Arc<T>);
impl<T: ClusterService> tonic::server::UnaryService<HeartbeatAndReportRequest>
    for HeartbeatAndReportSvc<T>
{
    type Response = HeartbeatAndReportResponse;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;

    fn call(&mut self, request: Request<HeartbeatAndReportRequest>) -> Self::Future {
        let inner = Arc::clone(&self.0);
        Box::pin(async move { inner.heartbeat_and_report(request).await })
    }
}

struct CompleteShardSvc<T: ClusterService>(Arc<T>);
impl<T: ClusterService> tonic::server::UnaryService<CompleteShardRequest> for CompleteShardSvc<T> {
    type Response = CompleteShardResponse;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;

    fn call(&mut self, request: Request<CompleteShardRequest>) -> Self::Future {
        let inner = Arc::clone(&self.0);
        Box::pin(async move { inner.complete_shard(request).await })
    }
}

struct DeregisterWorkerSvc<T: ClusterService>(Arc<T>);
impl<T: ClusterService> tonic::server::UnaryService<DeregisterWorkerRequest>
    for DeregisterWorkerSvc<T>
{
    type Response = DeregisterWorkerResponse;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;

    fn call(&mut self, request: Request<DeregisterWorkerRequest>) -> Self::Future {
        let inner = Arc::clone(&self.0);
        Box::pin(async move { inner.deregister_worker(request).await })
    }
}

struct StreamDataSourceSvc<T: ClusterService>(Arc<T>);
impl<T: ClusterService> tonic::server::ServerStreamingService<DataSourceStreamRequest>
    for StreamDataSourceSvc<T>
{
    type Response = DataChunk;
    type ResponseStream = T::StreamDataSourceStream;
    type Future =
        Pin<Box<dyn Future<Output = Result<Response<Self::ResponseStream>, Status>> + Send>>;

    fn call(&mut self, request: Request<DataSourceStreamRequest>) -> Self::Future {
        let inner = Arc::clone(&self.0);
        Box::pin(async move { inner.stream_data_source(request).await })
    }
}

struct LeaseDataBatchSvc<T: ClusterService>(Arc<T>);
impl<T: ClusterService> tonic::server::UnaryService<LeaseDataBatchRequest>
    for LeaseDataBatchSvc<T>
{
    type Response = LeaseDataBatchResponse;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;

    fn call(&mut self, request: Request<LeaseDataBatchRequest>) -> Self::Future {
        let inner = Arc::clone(&self.0);
        Box::pin(async move { inner.lease_data_batch(request).await })
    }
}

impl<T: ClusterService> tonic::codegen::Service<tonic::codegen::http::Request<BoxBody>>
    for ClusterServiceServer<T>
{
    type Response = tonic::codegen::http::Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: tonic::codegen::http::Request<BoxBody>) -> Self::Future {
        let inner = Arc::clone(&self.inner);
        match req.uri().path() {
            PATH_REGISTER_WORKER => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(ProstCodec::<
                    RegisterWorkerResponse,
                    RegisterWorkerRequest,
                >::default());
                Ok(grpc.unary(RegisterWorkerSvc(inner), req).await)
            }),
            PATH_CLAIM_SHARD => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(ProstCodec::<
                    ClaimShardResponse,
                    ClaimShardRequest,
                >::default());
                Ok(grpc.unary(ClaimShardSvc(inner), req).await)
            }),
            PATH_HEARTBEAT_AND_REPORT => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(ProstCodec::<
                    HeartbeatAndReportResponse,
                    HeartbeatAndReportRequest,
                >::default());
                Ok(grpc.unary(HeartbeatAndReportSvc(inner), req).await)
            }),
            PATH_COMPLETE_SHARD => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(ProstCodec::<
                    CompleteShardResponse,
                    CompleteShardRequest,
                >::default());
                Ok(grpc.unary(CompleteShardSvc(inner), req).await)
            }),
            PATH_DEREGISTER_WORKER => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(ProstCodec::<
                    DeregisterWorkerResponse,
                    DeregisterWorkerRequest,
                >::default());
                Ok(grpc.unary(DeregisterWorkerSvc(inner), req).await)
            }),
            PATH_STREAM_DATA_SOURCE => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(ProstCodec::<
                    DataChunk,
                    DataSourceStreamRequest,
                >::default());
                Ok(grpc.server_streaming(StreamDataSourceSvc(inner), req).await)
            }),
            PATH_LEASE_DATA_BATCH => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(ProstCodec::<
                    LeaseDataBatchResponse,
                    LeaseDataBatchRequest,
                >::default());
                Ok(grpc.unary(LeaseDataBatchSvc(inner), req).await)
            }),
            _ => Box::pin(async move {
                Ok(tonic::codegen::http::Response::builder()
                    .status(200)
                    .header("grpc-status", "12")
                    .header("content-type", "application/grpc")
                    .body(tonic::body::empty_body())
                    .unwrap())
            }),
        }
    }
}

/// Tonic gRPC client for `ClusterService` attaching optional worker bearer auth.
#[derive(Clone, Debug)]
pub struct ClusterServiceClient {
    channel: Channel,
    worker_token: Option<String>,
}

impl ClusterServiceClient {
    #[must_use]
    pub fn new(channel: Channel) -> Self {
        Self {
            channel,
            worker_token: None,
        }
    }

    #[must_use]
    pub fn with_worker_token(mut self, token: Option<String>) -> Self {
        self.worker_token = token
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty());
        self
    }

    fn prepare_request<M>(&self, msg: M) -> Result<Request<M>, Status> {
        let mut req = Request::new(msg);
        if let Some(token) = &self.worker_token {
            let header = format!("Bearer {token}");
            let val: AsciiMetadataValue = header
                .try_into()
                .map_err(|_| Status::invalid_argument("invalid worker token characters"))?;
            req.metadata_mut().insert("authorization", val);
        }
        Ok(req)
    }

    async fn unary<Req, Resp>(&self, msg: Req, path: &'static str) -> Result<Response<Resp>, Status>
    where
        Req: prost::Message + 'static,
        Resp: prost::Message + Default + 'static,
    {
        let mut grpc = tonic::client::Grpc::new(self.channel.clone());
        grpc.ready()
            .await
            .map_err(|e| Status::unavailable(format!("gRPC channel not ready: {e}")))?;
        let path_pq: tonic::codegen::http::uri::PathAndQuery = path
            .parse()
            .map_err(|e| Status::internal(format!("invalid gRPC path '{path}': {e}")))?;
        let codec = ProstCodec::<Req, Resp>::default();
        let req = self.prepare_request(msg)?;
        grpc.unary(req, path_pq, codec).await
    }

    pub async fn register_worker(
        &self,
        req: RegisterWorkerRequest,
    ) -> Result<Response<RegisterWorkerResponse>, Status> {
        self.unary(req, PATH_REGISTER_WORKER).await
    }

    pub async fn claim_shard(
        &self,
        req: ClaimShardRequest,
    ) -> Result<Response<ClaimShardResponse>, Status> {
        self.unary(req, PATH_CLAIM_SHARD).await
    }

    pub async fn heartbeat_and_report(
        &self,
        req: HeartbeatAndReportRequest,
    ) -> Result<Response<HeartbeatAndReportResponse>, Status> {
        self.unary(req, PATH_HEARTBEAT_AND_REPORT).await
    }

    pub async fn complete_shard(
        &self,
        req: CompleteShardRequest,
    ) -> Result<Response<CompleteShardResponse>, Status> {
        self.unary(req, PATH_COMPLETE_SHARD).await
    }

    pub async fn deregister_worker(
        &self,
        req: DeregisterWorkerRequest,
    ) -> Result<Response<DeregisterWorkerResponse>, Status> {
        self.unary(req, PATH_DEREGISTER_WORKER).await
    }

    pub async fn stream_data_source(
        &self,
        req: DataSourceStreamRequest,
    ) -> Result<Response<tonic::Streaming<DataChunk>>, Status> {
        let mut grpc = tonic::client::Grpc::new(self.channel.clone());
        grpc.ready()
            .await
            .map_err(|e| Status::unavailable(format!("gRPC channel not ready: {e}")))?;
        let path_pq: tonic::codegen::http::uri::PathAndQuery = PATH_STREAM_DATA_SOURCE
            .parse()
            .map_err(|e| Status::internal(format!("invalid gRPC path: {e}")))?;
        let codec = ProstCodec::<DataSourceStreamRequest, DataChunk>::default();
        let req = self.prepare_request(req)?;
        grpc.server_streaming(req, path_pq, codec).await
    }

    pub async fn lease_data_batch(
        &self,
        req: LeaseDataBatchRequest,
    ) -> Result<Response<LeaseDataBatchResponse>, Status> {
        self.unary(req, PATH_LEASE_DATA_BATCH).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn test_atlasuri_cluster_proto_compiles_via_protox_and_matches_service() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("proto");
        let proto_path = root.join("atlasuri_cluster.proto");
        let fds = protox::compile([proto_path], [root])
            .expect("proto/atlasuri_cluster.proto must parse cleanly");
        let file = fds
            .file
            .iter()
            .find(|f| f.package.as_deref() == Some("atlasuri.cluster.v1"))
            .expect("atlasuri.cluster.v1 file descriptor must exist");
        let svc = file
            .service
            .iter()
            .find(|s| s.name.as_deref() == Some("ClusterService"))
            .expect("ClusterService must exist in proto");
        let method_names: Vec<&str> = svc
            .method
            .iter()
            .filter_map(|m| m.name.as_deref())
            .collect();
        assert_eq!(
            method_names,
            vec![
                "RegisterWorker",
                "ClaimShard",
                "HeartbeatAndReport",
                "CompleteShard",
                "DeregisterWorker",
                "StreamDataSource",
                "LeaseDataBatch"
            ]
        );
    }

    #[test]
    fn test_verify_worker_token_constant_time_checks() {
        let empty = MetadataMap::new();
        assert!(verify_worker_token(&empty, None).is_ok());
        assert_eq!(
            verify_worker_token(&empty, Some("secret-1"))
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );

        let mut good = MetadataMap::new();
        good.insert("authorization", "Bearer secret-1".parse().unwrap());
        assert!(verify_worker_token(&good, Some("secret-1")).is_ok());
        assert_eq!(
            verify_worker_token(&good, Some("wrong"))
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );
    }
}
