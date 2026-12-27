use super::config::parse_duration;
use super::pool::{ResolvedEffectiveProfiles, ResolvedHttpAuth};
use crate::dsl::dsl_parser::Step;
use crate::engine::context::VuContext;
use crate::engine::error::{ConnectorError, ConnectorResult, classify_anyhow_error};
use crate::engine::protocol::{ProtocolExecutor, ProtocolResponse};
use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use prost::Message;
use prost_reflect::{
    DescriptorPool, DynamicMessage, MethodDescriptor, SerializeOptions,
    prost_types::FileDescriptorProto, prost_types::FileDescriptorSet,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{OnceLock, RwLock};
use std::time::Instant;
use tonic::Status;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::metadata::MetadataMap;
use tonic::metadata::{AsciiMetadataKey, MetadataValue};
use tonic::transport::Channel;

static DESCRIPTOR_CACHE: OnceLock<RwLock<HashMap<String, DescriptorPool>>> = OnceLock::new();

fn descriptor_cache() -> &'static RwLock<HashMap<String, DescriptorPool>> {
    DESCRIPTOR_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Returns the number of cached protobuf `DescriptorPool` entries across runs/VUs.
#[must_use]
pub fn descriptor_cache_len() -> usize {
    descriptor_cache().read().map(|c| c.len()).unwrap_or(0)
}

#[derive(prost::Message)]
struct GoogleRpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_reflect::prost_types::Any>,
}

/// Generic dynamic gRPC executor supporting `.proto` files (`protox`),
/// compiled `FileDescriptorSet` files, live gRPC Server Reflection (`v1` / `v1alpha`),
/// unary and server-streaming RPCs, TLS/mTLS, descriptor caching, and `grpc-status-details-bin`.
pub struct GrpcExecutor;

pub(crate) struct GrpcConnection {
    pub channel: Channel,
    pub endpoint: String,
    profiles: ResolvedEffectiveProfiles,
    metadata: MetadataMap,
    failed_token: Option<String>,
}

impl GrpcConnection {
    pub(crate) async fn open(step: &Step, ctx: &VuContext) -> ConnectorResult<Self> {
        let pm = ctx.pools();
        let profiles = pm
            .resolve_step_profiles(step, &ctx.profile_defaults)
            .map_err(|e| classify_anyhow_error("grpc", e))?;
        let conn_prof = profiles.connection.as_ref();
        let grpc_defaults = ctx.grpc_defaults.clone();
        let raw_endpoint = step
            .endpoint
            .as_deref()
            .or_else(|| conn_prof.and_then(|c| c.spec.endpoint.as_deref()))
            .or(step.connection.as_deref())
            .or_else(|| grpc_defaults.as_ref().and_then(|g| g.endpoint.as_deref()))
            .ok_or_else(|| {
                ConnectorError::config(format!("gRPC step '{}' requires an 'endpoint'", step.name))
            })?;
        let endpoint = ctx.interpolate(raw_endpoint);

        let interpolated_inline_tls = step
            .tls
            .as_ref()
            .or_else(|| grpc_defaults.as_ref().and_then(|g| g.tls.as_ref()))
            .map(|t| crate::dsl::dsl_parser::GrpcTlsConfig {
                ca_cert: t.ca_cert.as_deref().map(|v| ctx.interpolate(v)),
                client_cert: t.client_cert.as_deref().map(|v| ctx.interpolate(v)),
                client_key: t.client_key.as_deref().map(|v| ctx.interpolate(v)),
                domain_name: t.domain_name.as_deref().map(|v| ctx.interpolate(v)),
            });

        let tls = profiles.tls.as_ref().filter(|_| step.tls.is_none());
        let timeout = step
            .timeout
            .as_deref()
            .or_else(|| conn_prof.and_then(|c| c.spec.timeout.as_deref()))
            .and_then(parse_duration);
        let channel = pm
            .grpc_channel(
                &endpoint,
                tls,
                interpolated_inline_tls.as_ref(),
                conn_prof.and_then(|c| c.spec.pool.as_ref()),
                timeout,
            )
            .await
            .map_err(|e| classify_anyhow_error("grpc", e))?;
        let mut merged_meta: HashMap<String, String> = HashMap::new();
        for (k, v) in crate::telemetry::current_trace_headers() {
            merged_meta.insert(k.to_ascii_lowercase(), v);
        }
        if let Some(default_meta) = grpc_defaults.as_ref().and_then(|g| g.metadata.as_ref()) {
            for (k, v) in default_meta {
                merged_meta.insert(k.trim().to_ascii_lowercase(), ctx.interpolate(v));
            }
        }
        if let Some(conn_meta) = conn_prof.and_then(|c| c.spec.metadata.as_ref()) {
            for (k, v) in conn_meta {
                merged_meta.insert(k.trim().to_ascii_lowercase(), ctx.interpolate(v));
            }
        }

        let mut failed_token = None;
        let step_meta = step.metadata.as_ref().or(step.headers.as_ref());
        let overrides_auth = step_meta.is_some_and(|headers| {
            headers
                .keys()
                .any(|k| k.trim().eq_ignore_ascii_case("authorization"))
        });
        if let Some(auth) = &profiles.auth
            && !overrides_auth
        {
            let auth = pm
                .resolve_http_auth(auth, &profiles.env)
                .await
                .map_err(|e| classify_anyhow_error("grpc", e))?;
            match auth {
                ResolvedHttpAuth::Header {
                    name,
                    value,
                    raw_token,
                    retry_on_401,
                    ..
                } => {
                    if retry_on_401 {
                        failed_token = raw_token;
                    }
                    merged_meta.insert(name.to_ascii_lowercase(), value);
                }
                ResolvedHttpAuth::QueryParam { name, value } => {
                    merged_meta.insert(name.to_ascii_lowercase(), value);
                }
            }
        }
        if let Some(step_meta) = step_meta {
            for (k, v) in step_meta {
                merged_meta.insert(k.trim().to_ascii_lowercase(), ctx.interpolate(v));
            }
        }

        let mut metadata = MetadataMap::new();
        for (k, val_str) in merged_meta {
            let key = AsciiMetadataKey::from_bytes(k.as_bytes()).map_err(|e| {
                ConnectorError::config(format!("Invalid gRPC metadata key '{}': {}", k, e))
            })?;
            let val: MetadataValue<tonic::metadata::Ascii> = val_str.parse().map_err(|e| {
                ConnectorError::config(format!("Invalid gRPC metadata value for '{}': {}", k, e))
            })?;
            metadata.insert(key, val);
        }

        Ok(Self {
            channel,
            endpoint,
            metadata,
            profiles,
            failed_token,
        })
    }
    pub(crate) fn request<T>(&self, body: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(body);
        *request.metadata_mut() = self.metadata.clone();
        request
    }
    pub(crate) async fn refresh(&mut self, ctx: &VuContext) -> ConnectorResult<bool> {
        let (Some(auth), Some(token)) = (&self.profiles.auth, self.failed_token.take()) else {
            return Ok(false);
        };
        let refreshed = ctx
            .pools()
            .refresh_http_auth(auth, &token, &self.profiles.env)
            .await
            .map_err(|e| classify_anyhow_error("grpc", e))?;
        if let ResolvedHttpAuth::Header { value, .. } = refreshed {
            self.metadata.insert(
                "authorization",
                value
                    .parse()
                    .map_err(|_| ConnectorError::config("Invalid refreshed gRPC authorization"))?,
            );
            return Ok(true);
        }
        Ok(false)
    }
}

#[async_trait]
impl ProtocolExecutor for GrpcExecutor {
    #[tracing::instrument(level = "debug", name = "atlasuri.protocol.grpc", skip_all, fields(step_name = %step.name))]
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> ConnectorResult<ProtocolResponse> {
        let raw_service = step.service.as_deref().ok_or_else(|| {
            ConnectorError::config(format!(
                "gRPC step '{}' requires a 'service' field",
                step.name
            ))
        })?;
        let service_interpolated = ctx.interpolate(raw_service);
        let (service_name, method_name) = parse_service_method(&service_interpolated)
            .map_err(|e| ConnectorError::config(e.to_string()))?;

        let mut connection = GrpcConnection::open(step, ctx).await?;
        let pool = loop {
            match resolve_descriptor_pool(step, ctx, &connection, &service_name).await {
                Ok(pool) => break pool,
                Err(err) => {
                    if is_unauthenticated(&err) && connection.refresh(ctx).await? {
                        continue;
                    }
                    return Err(classify_anyhow_error("grpc", err));
                }
            }
        };

        let service_desc = pool.get_service_by_name(&service_name).ok_or_else(|| {
            ConnectorError::config(format!(
                "gRPC service '{}' not found in descriptors",
                service_name
            ))
        })?;
        let method_desc = service_desc
            .methods()
            .find(|m| m.name() == method_name)
            .ok_or_else(|| {
                ConnectorError::config(format!(
                    "gRPC method '{}' not found on service '{}'",
                    method_name, service_name
                ))
            })?;

        if method_desc.is_client_streaming() {
            return Err(ConnectorError::config(
                "Client-streaming and bidirectional gRPC RPCs are not yet supported",
            ));
        }
        if step.protocol.as_deref() == Some("grpc.server_streaming")
            && !method_desc.is_server_streaming()
        {
            return Err(ConnectorError::config(format!(
                "Step '{}' specifies 'grpc.server_streaming' but '{}/{}' is not a server-streaming RPC",
                step.name, service_name, method_name
            )));
        }

        let json_payload = match &step.message {
            Some(msg_yaml) => {
                let raw_json = serde_json::to_value(msg_yaml).map_err(|e| {
                    ConnectorError::config(format!(
                        "Failed to convert gRPC message YAML to JSON: {e}"
                    ))
                })?;
                ctx.interpolate_json_value(&raw_json, &HashMap::new())
            }
            None => serde_json::json!({}),
        };

        let input_msg =
            DynamicMessage::deserialize(method_desc.input(), json_payload).map_err(|e| {
                ConnectorError::config(format!("Failed to encode gRPC request message: {}", e))
            })?;

        let path_str = format!("/{}/{}", service_name, method_name);
        let path: tonic::codegen::http::uri::PathAndQuery = path_str.parse().map_err(|e| {
            ConnectorError::config(format!("Invalid gRPC method path '{}': {}", path_str, e))
        })?;

        let preserve_proto_field_names = ctx
            .grpc_defaults
            .as_ref()
            .and_then(|g| g.preserve_proto_field_names)
            .unwrap_or(false);

        let start = Instant::now();
        loop {
            let response = invoke(
                &connection,
                &input_msg,
                &method_desc,
                &path,
                &pool,
                preserve_proto_field_names,
                start,
            )
            .await?;
            if response.status_code != tonic::Code::Unauthenticated as u16
                || response
                    .body_json
                    .as_ref()
                    .is_some_and(|body| body.get("partial_messages").is_some())
                || !connection.refresh(ctx).await?
            {
                return Ok(response);
            }
        }
    }
}

fn is_unauthenticated(err: &anyhow::Error) -> bool {
    err.downcast_ref::<Status>()
        .is_some_and(|s| s.code() == tonic::Code::Unauthenticated)
}

fn dynamic_message_to_json(
    msg: &DynamicMessage,
    preserve_proto_field_names: bool,
) -> std::result::Result<serde_json::Value, serde_json::Error> {
    if preserve_proto_field_names {
        let options = SerializeOptions::new().use_proto_field_name(true);
        msg.serialize_with_options(serde_json::value::Serializer, &options)
    } else {
        serde_json::to_value(msg)
    }
}

#[hotpath::measure]
async fn invoke(
    connection: &GrpcConnection,
    msg: &DynamicMessage,
    method: &MethodDescriptor,
    path: &PathAndQuery,
    pool: &DescriptorPool,
    preserve_proto_field_names: bool,
    start: Instant,
) -> ConnectorResult<ProtocolResponse> {
    let req = connection.request(msg.clone());
    let mut grpc = tonic::client::Grpc::new(connection.channel.clone());
    grpc.ready().await.map_err(|e| {
        ConnectorError::transport(
            "grpc",
            format!("gRPC channel not ready: {}", e),
            Some(anyhow::Error::new(e)),
        )
    })?;

    let is_server_streaming = method.is_server_streaming();
    let codec = DynamicCodec::new(method.clone());

    if is_server_streaming {
        match grpc.server_streaming(req, path.clone(), codec).await {
            Ok(resp) => {
                let mut headers = extract_metadata_headers(resp.metadata());
                let mut stream = resp.into_inner();
                let mut messages = Vec::new();
                loop {
                    match stream.message().await {
                        Ok(Some(msg)) => {
                            let val = dynamic_message_to_json(&msg, preserve_proto_field_names)
                                .map_err(|e| {
                                    ConnectorError::protocol(
                                        "grpc",
                                        None,
                                        format!(
                                        "Failed to serialize streamed gRPC response to JSON: {e}"
                                    ),
                                    )
                                })?;
                            messages.push(val);
                        }
                        Ok(None) => {
                            if let Ok(Some(trailers)) = stream.trailers().await {
                                headers.extend(extract_metadata_headers(&trailers));
                            }
                            break;
                        }
                        Err(status) => {
                            let latency_ms = start.elapsed().as_millis() as u64;
                            return Ok(grpc_error_response(
                                &status,
                                latency_ms,
                                pool,
                                preserve_proto_field_names,
                                Some(messages),
                            ));
                        }
                    }
                }
                let latency_ms = start.elapsed().as_millis() as u64;
                let count = messages.len();
                let body_json = serde_json::json!({
                    "messages": messages,
                    "count": count,
                });
                let body_text = serde_json::to_string(&body_json).ok();
                Ok(ProtocolResponse {
                    status_code: 0,
                    latency_ms,
                    headers,
                    body_json: Some(body_json),
                    body_text,
                    meta: serde_json::Value::Null,
                    body_bytes: None,
                })
            }
            Err(status) => {
                let latency_ms = start.elapsed().as_millis() as u64;
                Ok(grpc_error_response(
                    &status,
                    latency_ms,
                    pool,
                    preserve_proto_field_names,
                    None,
                ))
            }
        }
    } else {
        let call_res = grpc.unary(req, path.clone(), codec).await;
        let latency_ms = start.elapsed().as_millis() as u64;

        match call_res {
            Ok(resp) => {
                let headers = extract_metadata_headers(resp.metadata());
                let out_msg = resp.into_inner();
                let body_json = dynamic_message_to_json(&out_msg, preserve_proto_field_names)
                    .map_err(|e| {
                        ConnectorError::protocol(
                            "grpc",
                            None,
                            format!("Failed to serialize gRPC response to JSON: {e}"),
                        )
                    })?;
                let body_text = serde_json::to_string(&body_json).ok();
                Ok(ProtocolResponse {
                    status_code: 0,
                    latency_ms,
                    headers,
                    body_json: Some(body_json),
                    body_text,
                    meta: serde_json::Value::Null,
                    body_bytes: None,
                })
            }
            Err(status) => Ok(grpc_error_response(
                &status,
                latency_ms,
                pool,
                preserve_proto_field_names,
                None,
            )),
        }
    }
}

fn grpc_error_response(
    status: &Status,
    latency_ms: u64,
    pool: &DescriptorPool,
    preserve_proto_field_names: bool,
    partial_messages: Option<Vec<serde_json::Value>>,
) -> ProtocolResponse {
    let headers = extract_metadata_headers(status.metadata());
    let code = status.code() as i32 as u16;
    let grpc_status = format!("{:?}", status.code());
    let msg = status.message().to_string();
    let details = decode_status_details(status, pool, preserve_proto_field_names);

    let mut body_obj = serde_json::Map::new();
    body_obj.insert("grpc_code".to_string(), serde_json::json!(code));
    body_obj.insert("grpc_status".to_string(), serde_json::json!(grpc_status));
    body_obj.insert("message".to_string(), serde_json::json!(msg));
    if !details.is_empty() {
        body_obj.insert("details".to_string(), serde_json::Value::Array(details));
    }
    if let Some(partial) = partial_messages
        && !partial.is_empty()
    {
        body_obj.insert(
            "partial_messages".to_string(),
            serde_json::Value::Array(partial),
        );
    }

    ProtocolResponse {
        status_code: code,
        latency_ms,
        headers,
        body_json: Some(serde_json::Value::Object(body_obj)),
        body_text: Some(msg),
        meta: serde_json::Value::Null,
        body_bytes: None,
    }
}

fn decode_status_details(
    status: &Status,
    pool: &DescriptorPool,
    preserve_proto_field_names: bool,
) -> Vec<serde_json::Value> {
    let raw_bytes: Vec<u8> = if !status.details().is_empty() {
        status.details().to_vec()
    } else if let Some(bin) = status.metadata().get_bin("grpc-status-details-bin")
        && let Ok(bytes) = bin.to_bytes()
    {
        bytes.to_vec()
    } else {
        return Vec::new();
    };

    let Ok(rpc_status) = GoogleRpcStatus::decode(raw_bytes.as_slice()) else {
        return vec![serde_json::json!({
            "@type": "google.rpc.Status",
            "raw_hex": encode_hex(&raw_bytes),
        })];
    };

    rpc_status
        .details
        .into_iter()
        .map(|any| {
            let full_name = any.type_url.rsplit('/').next().unwrap_or(&any.type_url);
            if let Some(msg_desc) = pool.get_message_by_name(full_name)
                && let Ok(dyn_msg) = DynamicMessage::decode(msg_desc, any.value.as_slice())
                && let Ok(val) = dynamic_message_to_json(&dyn_msg, preserve_proto_field_names)
            {
                if let serde_json::Value::Object(mut obj) = val {
                    obj.insert("@type".to_string(), serde_json::Value::String(any.type_url));
                    return serde_json::Value::Object(obj);
                }
                return serde_json::json!({
                    "@type": any.type_url,
                    "value": val,
                });
            }
            serde_json::json!({
                "@type": any.type_url,
                "raw_hex": encode_hex(&any.value),
            })
        })
        .collect()
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(&mut out, "{:02x}", b);
    }
    out
}

/// Parses `"package.Service/Method"` (or `"/package.Service/Method"`) into `(service, method)`.
pub fn parse_service_method(raw: &str) -> Result<(String, String)> {
    let trimmed = raw.trim().trim_start_matches('/');
    let (service, method) = trimmed.split_once('/').ok_or_else(|| {
        anyhow!(
            "Invalid gRPC service '{}': expected 'package.Service/Method'",
            raw
        )
    })?;
    if service.is_empty() || method.is_empty() {
        return Err(anyhow!(
            "Invalid gRPC service '{}': service and method must be non-empty",
            raw
        ));
    }
    Ok((service.to_string(), method.to_string()))
}

fn extract_metadata_headers(meta: &tonic::metadata::MetadataMap) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for kv in meta.iter() {
        if let tonic::metadata::KeyAndValueRef::Ascii(k, v) = kv
            && let Ok(val) = v.to_str()
        {
            map.insert(k.as_str().to_string(), val.to_string());
        }
    }
    map
}

#[hotpath::measure]
async fn resolve_descriptor_pool(
    step: &Step,
    ctx: &VuContext,
    connection: &GrpcConnection,
    service_name: &str,
) -> Result<DescriptorPool> {
    let conn_prof = connection.profiles.connection.as_ref().map(|c| &c.spec);
    let defaults = ctx.grpc_defaults.as_ref();
    let effective_descriptor_set = step
        .descriptor_set
        .as_ref()
        .or_else(|| conn_prof.and_then(|c| c.descriptor_set.as_ref()))
        .or_else(|| defaults.and_then(|d| d.descriptor_set.as_ref()));
    let effective_proto = step
        .proto
        .as_ref()
        .or_else(|| conn_prof.and_then(|c| c.proto.as_ref()))
        .or_else(|| defaults.and_then(|d| d.proto.as_ref()));
    let effective_includes = step
        .proto_includes
        .as_ref()
        .or_else(|| conn_prof.and_then(|c| c.proto_includes.as_ref()))
        .or_else(|| defaults.and_then(|d| d.proto_includes.as_ref()));

    if let Some(desc_path_raw) = effective_descriptor_set {
        let desc_path = ctx.interpolate(desc_path_raw);
        let cache_key = format!("descriptor_set:{}", desc_path);
        if let Ok(cache) = descriptor_cache().read()
            && let Some(pool) = cache.get(&cache_key)
        {
            return Ok(pool.clone());
        }
        let bytes = tokio::fs::read(&desc_path)
            .await
            .with_context(|| format!("Failed to read descriptor_set '{}'", desc_path))?;
        let pool = DescriptorPool::decode(bytes.as_slice())
            .map_err(|e| anyhow!("Failed to decode descriptor_set '{}': {}", desc_path, e))?;
        if let Ok(mut cache) = descriptor_cache().write() {
            cache.insert(cache_key, pool.clone());
        }
        return Ok(pool);
    }

    if let Some(proto_files) = effective_proto {
        let paths: Vec<PathBuf> = proto_files
            .as_vec()
            .into_iter()
            .map(|p| PathBuf::from(ctx.interpolate(&p)))
            .collect();
        let mut includes: Vec<PathBuf> = effective_includes
            .map(|dirs| {
                dirs.iter()
                    .map(|d| PathBuf::from(ctx.interpolate(d)))
                    .collect()
            })
            .unwrap_or_default();
        if includes.is_empty() {
            let mut seen = HashSet::new();
            for p in &paths {
                if let Some(parent) = p.parent()
                    && !parent.as_os_str().is_empty()
                    && seen.insert(parent.to_path_buf())
                {
                    includes.push(parent.to_path_buf());
                }
            }
            if includes.is_empty() {
                includes.push(PathBuf::from("."));
            }
        }
        let path_key: Vec<String> = paths
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        let inc_key: Vec<String> = includes
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        let cache_key = format!("proto:{}|inc:{}", path_key.join(","), inc_key.join(","));
        if let Ok(cache) = descriptor_cache().read()
            && let Some(pool) = cache.get(&cache_key)
        {
            return Ok(pool.clone());
        }

        let fds = tokio::task::spawn_blocking(move || protox::compile(&paths, &includes))
            .await?
            .map_err(|e| anyhow!("Failed to compile .proto files: {}", e))?;
        let bytes = fds.encode_to_vec();
        let pool = DescriptorPool::decode(bytes.as_slice())
            .map_err(|e| anyhow!("Failed to load compiled proto descriptors: {}", e))?;
        if let Ok(mut cache) = descriptor_cache().write() {
            cache.insert(cache_key, pool.clone());
        }
        return Ok(pool);
    }

    let cache_key = format!("reflection:{}|{}", connection.endpoint, service_name);
    if let Ok(cache) = descriptor_cache().read()
        && let Some(pool) = cache.get(&cache_key)
    {
        return Ok(pool.clone());
    }
    let pool = resolve_pool_via_reflection(connection, service_name).await?;
    if let Ok(mut cache) = descriptor_cache().write() {
        cache.insert(cache_key, pool.clone());
    }
    Ok(pool)
}

pub(crate) async fn resolve_pool_via_reflection(
    connection: &GrpcConnection,
    service_name: &str,
) -> Result<DescriptorPool> {
    // Reflection v1 and v1alpha use the same protobuf tags for these requests.
    let v1 = PathAndQuery::from_static("/grpc.reflection.v1.ServerReflection/ServerReflectionInfo");
    let alpha =
        PathAndQuery::from_static("/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo");
    let files = match fetch_descriptors(connection, service_name, v1).await {
        Ok(files) => files,
        Err(err) if is_unauthenticated(&err) => return Err(err),
        Err(err) => fetch_descriptors(connection, service_name, alpha).await
            .with_context(|| format!("gRPC reflection failed for '{service_name}' (v1: {err}). Provide 'proto' or 'descriptor_set' if reflection is disabled."))?,
    };
    Ok(DescriptorPool::from_file_descriptor_set(files)?)
}

#[hotpath::measure]
async fn fetch_descriptors(
    connection: &GrpcConnection,
    symbol: &str,
    path: PathAndQuery,
) -> Result<FileDescriptorSet> {
    use tonic_reflection::pb::v1::{
        ServerReflectionRequest, ServerReflectionResponse,
        server_reflection_request::MessageRequest, server_reflection_response::MessageResponse,
    };
    let mut client = tonic::client::Grpc::new(connection.channel.clone());
    let mut collected = HashMap::new();
    let mut pending_files = VecDeque::new();
    let mut request = MessageRequest::FileContainingSymbol(symbol.to_owned());
    loop {
        let body = ServerReflectionRequest {
            host: String::new(),
            message_request: Some(request),
        };
        client.ready().await?;
        let mut stream = client.streaming(connection.request(tokio_stream::iter([body])), path.clone(),
            tonic::codec::ProstCodec::<ServerReflectionRequest, ServerReflectionResponse>::default()).await?.into_inner();
        match stream.message().await?.and_then(|r| r.message_response) {
            Some(MessageResponse::FileDescriptorResponse(files)) => ingest_raw_file_descriptors(
                &files.file_descriptor_proto,
                &mut collected,
                &mut pending_files,
            )?,
            Some(MessageResponse::ErrorResponse(e)) => {
                return Err(
                    Status::new(tonic::Code::from_i32(e.error_code), e.error_message).into(),
                );
            }
            _ => anyhow::bail!("No file descriptors returned for '{symbol}'"),
        }
        let Some(dep) = std::iter::from_fn(|| pending_files.pop_front())
            .find(|name| !collected.contains_key(name))
        else {
            break;
        };
        request = MessageRequest::FileByFilename(dep);
    }
    anyhow::ensure!(
        !collected.is_empty(),
        "No file descriptors returned for '{symbol}'"
    );
    Ok(FileDescriptorSet {
        file: collected.into_values().collect(),
    })
}

fn ingest_raw_file_descriptors(
    raw_list: &[Vec<u8>],
    collected: &mut HashMap<String, FileDescriptorProto>,
    pending_files: &mut VecDeque<String>,
) -> Result<()> {
    for raw in raw_list {
        let fdp = FileDescriptorProto::decode(raw.as_slice())
            .context("Failed to decode reflected FileDescriptorProto")?;
        let name = fdp.name.clone().unwrap_or_default();
        for dep in &fdp.dependency {
            if !collected.contains_key(dep) {
                pending_files.push_back(dep.clone());
            }
        }
        collected.insert(name, fdp);
    }
    Ok(())
}

#[derive(Clone)]
struct DynamicCodec {
    output_desc: prost_reflect::MessageDescriptor,
}

impl DynamicCodec {
    fn new(method: MethodDescriptor) -> Self {
        Self {
            output_desc: method.output(),
        }
    }
}

impl Codec for DynamicCodec {
    type Encode = DynamicMessage;
    type Decode = DynamicMessage;
    type Encoder = DynamicEncoder;
    type Decoder = DynamicDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        DynamicEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        DynamicDecoder {
            output_desc: self.output_desc.clone(),
        }
    }
}

#[derive(Default)]
struct DynamicEncoder;

impl Encoder for DynamicEncoder {
    type Item = DynamicMessage;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        item.encode(dst)
            .map_err(|e| Status::internal(format!("Protobuf encode error: {}", e)))
    }
}

struct DynamicDecoder {
    output_desc: prost_reflect::MessageDescriptor,
}

impl Decoder for DynamicDecoder {
    type Item = DynamicMessage;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        let msg = DynamicMessage::decode(self.output_desc.clone(), src)
            .map_err(|e| Status::internal(format!("Protobuf decode error: {}", e)))?;
        Ok(Some(msg))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost_reflect::Value as ReflectValue;

    #[test]
    fn dynamic_message_to_json_respects_preserve_proto_field_names() {
        let dir = tempfile::tempdir().unwrap();
        let proto_path = dir.path().join("fields.proto");
        std::fs::write(
            &proto_path,
            r#"syntax = "proto3";
package atlasuri.unit.v1;

message NestedMeta {
  string zip_code = 1;
  string display_city = 2;
}

message SampleReply {
  string first_name = 1;
  int64 total_count = 2;
  NestedMeta shipping_meta = 3;
  repeated NestedMeta extra_items = 4;
}
"#,
        )
        .unwrap();

        let fds = protox::compile([&proto_path], [dir.path()]).unwrap();
        let pool = DescriptorPool::decode(fds.encode_to_vec().as_slice()).unwrap();
        let reply_desc = pool
            .get_message_by_name("atlasuri.unit.v1.SampleReply")
            .unwrap();
        let nested_desc = pool
            .get_message_by_name("atlasuri.unit.v1.NestedMeta")
            .unwrap();

        let mut nested = DynamicMessage::new(nested_desc.clone());
        nested.set_field_by_name("zip_code", ReflectValue::String("02101".to_string()));
        nested.set_field_by_name("display_city", ReflectValue::String("東京 café".to_string()));

        let mut extra = DynamicMessage::new(nested_desc);
        extra.set_field_by_name("zip_code", ReflectValue::String("00042".to_string()));
        extra.set_field_by_name("display_city", ReflectValue::String("Boston".to_string()));

        let mut reply = DynamicMessage::new(reply_desc);
        reply.set_field_by_name("first_name", ReflectValue::String("Alice".to_string()));
        reply.set_field_by_name("total_count", ReflectValue::I64(42));
        reply.set_field_by_name("shipping_meta", ReflectValue::Message(nested));
        reply.set_field_by_name(
            "extra_items",
            ReflectValue::List(vec![ReflectValue::Message(extra)]),
        );

        // Default (false): canonical Protobuf camelCase JSON
        let camel = dynamic_message_to_json(&reply, false).unwrap();
        assert_eq!(camel["firstName"], "Alice");
        assert_eq!(camel["totalCount"], "42");
        assert_eq!(camel["shippingMeta"]["zipCode"], "02101");
        assert_eq!(camel["shippingMeta"]["displayCity"], "東京 café");
        assert_eq!(camel["extraItems"][0]["zipCode"], "00042");
        assert!(camel.get("first_name").is_none());

        // preserve_proto_field_names = true: exact .proto snake_case keys
        let snake = dynamic_message_to_json(&reply, true).unwrap();
        assert_eq!(snake["first_name"], "Alice");
        assert_eq!(snake["total_count"], "42");
        assert_eq!(snake["shipping_meta"]["zip_code"], "02101");
        assert_eq!(snake["shipping_meta"]["display_city"], "東京 café");
        assert_eq!(snake["extra_items"][0]["zip_code"], "00042");
        assert!(snake.get("firstName").is_none());
        assert!(snake.get("shippingMeta").is_none());
    }
}
