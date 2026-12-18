use crate::dsl::dsl_parser::Step;
use crate::engine::context::VuContext;
use crate::engine::error::{ConnectorError, ConnectorResult, classify_anyhow_error};
use crate::engine::protocol::{ProtocolExecutor, ProtocolResponse};
use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use prost::Message;
use prost_reflect::{
    DescriptorPool, DynamicMessage, MethodDescriptor, prost_types::FileDescriptorProto,
    prost_types::FileDescriptorSet,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{OnceLock, RwLock};
use std::time::Instant;
use tonic::Status;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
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

#[async_trait]
impl ProtocolExecutor for GrpcExecutor {
    #[tracing::instrument(level = "debug", name = "evento.protocol.grpc", skip_all, fields(step_name = %step.name))]
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> ConnectorResult<ProtocolResponse> {
        let pm_opt = ctx.pool_manager.clone();
        let eff_opt = match &pm_opt {
            Some(pm) => Some(
                pm.resolve_step_profiles(step, &ctx.profile_defaults)
                    .map_err(|e| classify_anyhow_error("grpc", e))?,
            ),
            None => None,
        };
        let conn_prof = eff_opt.as_ref().and_then(|e| e.connection.as_ref());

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

        let raw_service = step.service.as_deref().ok_or_else(|| {
            ConnectorError::config(format!(
                "gRPC step '{}' requires a 'service' field",
                step.name
            ))
        })?;
        let service_interpolated = ctx.interpolate(raw_service);
        let (service_name, method_name) = parse_service_method(&service_interpolated)
            .map_err(|e| ConnectorError::config(e.to_string()))?;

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

        let channel = if let Some(pm) = &pm_opt {
            let tls_prof = if step.tls.is_some() {
                None
            } else {
                eff_opt.as_ref().and_then(|e| e.tls.as_ref())
            };
            let pool_cfg = conn_prof.and_then(|c| c.spec.pool.as_ref());
            pm.get_grpc_channel(
                &endpoint,
                tls_prof,
                interpolated_inline_tls.as_ref(),
                pool_cfg,
            )
            .await
            .map_err(|e| classify_anyhow_error("grpc", e))?
        } else {
            ctx.get_grpc_channel(&endpoint, interpolated_inline_tls.as_ref())
                .await
                .map_err(|e| classify_anyhow_error("grpc", e))?
        };
        let pool = resolve_descriptor_pool(
            step,
            ctx,
            conn_prof.map(|c| &c.spec),
            &endpoint,
            &channel,
            &service_name,
        )
        .await
        .map_err(|e| classify_anyhow_error("grpc", e))?;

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
        if let (Some(pm), Some(eff)) = (&pm_opt, &eff_opt)
            && let Some(auth_src) = &eff.auth
        {
            let (k, v) = pm
                .resolve_grpc_auth_header(auth_src, &eff.env)
                .await
                .map_err(|e| classify_anyhow_error("grpc", e))?;
            merged_meta.insert(k, v);
        }
        if let Some(step_meta) = step.metadata.as_ref().or(step.headers.as_ref()) {
            for (k, v) in step_meta {
                merged_meta.insert(k.trim().to_ascii_lowercase(), ctx.interpolate(v));
            }
        }

        let mut req = tonic::Request::new(input_msg);
        for (k, val_str) in merged_meta {
            let key = AsciiMetadataKey::from_bytes(k.as_bytes()).map_err(|e| {
                ConnectorError::config(format!("Invalid gRPC metadata key '{}': {}", k, e))
            })?;
            let val: MetadataValue<tonic::metadata::Ascii> = val_str.parse().map_err(|e| {
                ConnectorError::config(format!("Invalid gRPC metadata value for '{}': {}", k, e))
            })?;
            req.metadata_mut().insert(key, val);
        }

        let path_str = format!("/{}/{}", service_name, method_name);
        let path: tonic::codegen::http::uri::PathAndQuery = path_str.parse().map_err(|e| {
            ConnectorError::config(format!("Invalid gRPC method path '{}': {}", path_str, e))
        })?;

        let mut grpc = tonic::client::Grpc::new(channel);
        grpc.ready().await.map_err(|e| {
            ConnectorError::transport(
                "grpc",
                format!("gRPC channel not ready: {}", e),
                Some(anyhow::Error::new(e)),
            )
        })?;

        let is_server_streaming = method_desc.is_server_streaming();
        let codec = DynamicCodec::new(method_desc);
        let start = Instant::now();

        if is_server_streaming {
            match grpc.server_streaming(req, path, codec).await {
                Ok(resp) => {
                    let mut headers = extract_metadata_headers(resp.metadata());
                    let mut stream = resp.into_inner();
                    let mut messages = Vec::new();
                    loop {
                        match stream.message().await {
                            Ok(Some(msg)) => {
                                let val = serde_json::to_value(&msg).map_err(|e| {
                                    ConnectorError::protocol(
                                        "grpc",
                                        None,
                                        format!("Failed to serialize streamed gRPC response to JSON: {e}"),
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
                                    &pool,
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
                    Ok(grpc_error_response(&status, latency_ms, &pool, None))
                }
            }
        } else {
            let call_res = grpc.unary(req, path, codec).await;
            let latency_ms = start.elapsed().as_millis() as u64;

            match call_res {
                Ok(resp) => {
                    let headers = extract_metadata_headers(resp.metadata());
                    let out_msg = resp.into_inner();
                    let body_json = serde_json::to_value(&out_msg).map_err(|e| {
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
                Err(status) => Ok(grpc_error_response(&status, latency_ms, &pool, None)),
            }
        }
    }
}

fn grpc_error_response(
    status: &Status,
    latency_ms: u64,
    pool: &DescriptorPool,
    partial_messages: Option<Vec<serde_json::Value>>,
) -> ProtocolResponse {
    let headers = extract_metadata_headers(status.metadata());
    let code = status.code() as i32 as u16;
    let grpc_status = format!("{:?}", status.code());
    let msg = status.message().to_string();
    let details = decode_status_details(status, pool);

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

fn decode_status_details(status: &Status, pool: &DescriptorPool) -> Vec<serde_json::Value> {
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
                && let Ok(val) = serde_json::to_value(&dyn_msg)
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

async fn resolve_descriptor_pool(
    step: &Step,
    ctx: &VuContext,
    conn_prof: Option<&crate::profiles::ConnectionProfile>,
    endpoint: &str,
    channel: &Channel,
    service_name: &str,
) -> Result<DescriptorPool> {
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
        let bytes = std::fs::read(&desc_path)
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

        let fds = protox::compile(&paths, &includes)
            .map_err(|e| anyhow!("Failed to compile .proto files: {}", e))?;
        let bytes = fds.encode_to_vec();
        let pool = DescriptorPool::decode(bytes.as_slice())
            .map_err(|e| anyhow!("Failed to load compiled proto descriptors: {}", e))?;
        if let Ok(mut cache) = descriptor_cache().write() {
            cache.insert(cache_key, pool.clone());
        }
        return Ok(pool);
    }

    let cache_key = format!("reflection:{}|{}", endpoint, service_name);
    if let Ok(cache) = descriptor_cache().read()
        && let Some(pool) = cache.get(&cache_key)
    {
        return Ok(pool.clone());
    }
    let pool = resolve_pool_via_reflection(channel, service_name).await?;
    if let Ok(mut cache) = descriptor_cache().write() {
        cache.insert(cache_key, pool.clone());
    }
    Ok(pool)
}

async fn resolve_pool_via_reflection(
    channel: &Channel,
    service_name: &str,
) -> Result<DescriptorPool> {
    match fetch_descriptors_v1(channel, service_name).await {
        Ok(fds) => {
            let bytes = fds.encode_to_vec();
            DescriptorPool::decode(bytes.as_slice())
                .map_err(|e| anyhow!("Failed to decode reflected v1 descriptors: {}", e))
        }
        Err(v1_err) => {
            let fds = fetch_descriptors_v1alpha(channel, service_name)
                .await
                .map_err(|alpha_err| {
                    anyhow!(
                        "gRPC reflection failed for '{}' (v1: {}; v1alpha: {}). Provide 'proto' or 'descriptor_set' if reflection is disabled.",
                        service_name,
                        v1_err,
                        alpha_err
                    )
                })?;
            let bytes = fds.encode_to_vec();
            DescriptorPool::decode(bytes.as_slice())
                .map_err(|e| anyhow!("Failed to decode reflected v1alpha descriptors: {}", e))
        }
    }
}

async fn fetch_descriptors_v1(channel: &Channel, symbol: &str) -> Result<FileDescriptorSet> {
    use tonic_reflection::pb::v1::ServerReflectionRequest;
    use tonic_reflection::pb::v1::server_reflection_client::ServerReflectionClient;
    use tonic_reflection::pb::v1::server_reflection_request::MessageRequest;
    use tonic_reflection::pb::v1::server_reflection_response::MessageResponse;

    let mut client = ServerReflectionClient::new(channel.clone());
    let mut collected: HashMap<String, FileDescriptorProto> = HashMap::new();
    let mut pending_files: VecDeque<String> = VecDeque::new();

    let init_req = ServerReflectionRequest {
        host: String::new(),
        message_request: Some(MessageRequest::FileContainingSymbol(symbol.to_string())),
    };
    let mut stream = client
        .server_reflection_info(tokio_stream::iter(vec![init_req]))
        .await?
        .into_inner();

    if let Some(resp) = stream.message().await?
        && let Some(MessageResponse::FileDescriptorResponse(fd_resp)) = resp.message_response
    {
        ingest_raw_file_descriptors(
            &fd_resp.file_descriptor_proto,
            &mut collected,
            &mut pending_files,
        )?;
    }

    while let Some(dep_name) = pending_files.pop_front() {
        if collected.contains_key(&dep_name) {
            continue;
        }
        let dep_req = ServerReflectionRequest {
            host: String::new(),
            message_request: Some(MessageRequest::FileByFilename(dep_name)),
        };
        let mut dep_stream = client
            .server_reflection_info(tokio_stream::iter(vec![dep_req]))
            .await?
            .into_inner();
        if let Some(resp) = dep_stream.message().await?
            && let Some(MessageResponse::FileDescriptorResponse(fd_resp)) = resp.message_response
        {
            ingest_raw_file_descriptors(
                &fd_resp.file_descriptor_proto,
                &mut collected,
                &mut pending_files,
            )?;
        }
    }

    if collected.is_empty() {
        return Err(anyhow!("No file descriptors returned for '{}'", symbol));
    }

    Ok(FileDescriptorSet {
        file: collected.into_values().collect(),
    })
}

async fn fetch_descriptors_v1alpha(channel: &Channel, symbol: &str) -> Result<FileDescriptorSet> {
    use tonic_reflection::pb::v1alpha::ServerReflectionRequest;
    use tonic_reflection::pb::v1alpha::server_reflection_client::ServerReflectionClient;
    use tonic_reflection::pb::v1alpha::server_reflection_request::MessageRequest;
    use tonic_reflection::pb::v1alpha::server_reflection_response::MessageResponse;

    let mut client = ServerReflectionClient::new(channel.clone());
    let mut collected: HashMap<String, FileDescriptorProto> = HashMap::new();
    let mut pending_files: VecDeque<String> = VecDeque::new();

    let init_req = ServerReflectionRequest {
        host: String::new(),
        message_request: Some(MessageRequest::FileContainingSymbol(symbol.to_string())),
    };
    let mut stream = client
        .server_reflection_info(tokio_stream::iter(vec![init_req]))
        .await?
        .into_inner();

    if let Some(resp) = stream.message().await?
        && let Some(MessageResponse::FileDescriptorResponse(fd_resp)) = resp.message_response
    {
        ingest_raw_file_descriptors(
            &fd_resp.file_descriptor_proto,
            &mut collected,
            &mut pending_files,
        )?;
    }

    while let Some(dep_name) = pending_files.pop_front() {
        if collected.contains_key(&dep_name) {
            continue;
        }
        let dep_req = ServerReflectionRequest {
            host: String::new(),
            message_request: Some(MessageRequest::FileByFilename(dep_name)),
        };
        let mut dep_stream = client
            .server_reflection_info(tokio_stream::iter(vec![dep_req]))
            .await?
            .into_inner();
        if let Some(resp) = dep_stream.message().await?
            && let Some(MessageResponse::FileDescriptorResponse(fd_resp)) = resp.message_response
        {
            ingest_raw_file_descriptors(
                &fd_resp.file_descriptor_proto,
                &mut collected,
                &mut pending_files,
            )?;
        }
    }

    if collected.is_empty() {
        return Err(anyhow!("No file descriptors returned for '{}'", symbol));
    }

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
