use crate::admin::server::AppState;
use crate::cluster::topology::build_cluster_topology;
use crate::engine::storage::ControlPlaneStore;
use actix_web::{HttpResponse, Responder, get, web};
use chrono::Utc;

#[get("/api/v1/cluster/topology")]
async fn cluster_topology(data: web::Data<AppState>) -> impl Responder {
    match build_cluster_topology(&data.store, Utc::now()).await {
        Ok(topo) => HttpResponse::Ok().json(topo),
        Err(e) => HttpResponse::InternalServerError()
            .body(format!("Failed to build cluster topology: {e:#}")),
    }
}

#[get("/api/v1/tests/runs/{run_id}/shards")]
async fn run_shards(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let run_id = path.into_inner();
    match data.store.get_run_async(&run_id).await {
        Ok(Some(_)) => {}
        Ok(None) => return HttpResponse::NotFound().body("Run not found"),
        Err(e) => return HttpResponse::InternalServerError().body(format!("Storage error: {e}")),
    }
    match data.store.list_run_shards(&run_id).await {
        Ok(shards) => HttpResponse::Ok().json(shards),
        Err(e) => HttpResponse::InternalServerError().body(format!("Storage error: {e}")),
    }
}

pub fn configure_cluster_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(cluster_topology).service(run_shards);
    crate::admin::secrets_api::configure_secret_routes(cfg);
}
