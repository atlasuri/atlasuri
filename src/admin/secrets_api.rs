//! Admin HTTP endpoints for inspecting and invalidating the runtime secret cache.

use crate::profiles::AzureKeyVaultSecretResolver;
use actix_web::{HttpResponse, Responder, get, post, web};
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Deserialize)]
pub struct InvalidateSecretRequest {
    #[serde(default, rename = "ref")]
    pub secret_ref: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct InvalidateSecretResponse {
    pub evicted: usize,
    pub scope: String,
}

#[get("/api/v1/secrets/cache/stats")]
async fn get_secret_cache_stats() -> impl Responder {
    let stats = AzureKeyVaultSecretResolver::global().stats();
    HttpResponse::Ok().json(stats)
}

#[post("/api/v1/secrets/cache/invalidate")]
async fn invalidate_secret_cache(
    body: Option<web::Json<InvalidateSecretRequest>>,
) -> impl Responder {
    let target = body
        .as_ref()
        .and_then(|b| b.secret_ref.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    match AzureKeyVaultSecretResolver::global().invalidate(target) {
        Ok(evicted) => HttpResponse::Ok().json(InvalidateSecretResponse {
            evicted,
            scope: target.map_or_else(|| "all".to_string(), ToString::to_string),
        }),
        Err(e) => HttpResponse::BadRequest().json(serde_json::json!({
            "error": e.to_string(),
        })),
    }
}

/// Renders Prometheus text output including Azure Key Vault secret cache metrics.
#[must_use]
pub fn render_metrics(
    prometheus: &crate::admin::metrics::PrometheusMetrics,
    limiter: &crate::admin::server::RunLimiter,
) -> String {
    let mut body = prometheus.render(limiter);
    AzureKeyVaultSecretResolver::global().render_prometheus_metrics(&mut body);
    body
}

/// Registers `/api/v1/secrets/cache/*` admin endpoints.
pub fn configure_secret_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(get_secret_cache_stats)
        .service(invalidate_secret_cache);
}
