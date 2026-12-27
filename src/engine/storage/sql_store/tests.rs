use super::*;
use crate::admin::metrics::PrometheusMetrics;
use crate::engine::storage::{
    ArtifactStore, ControlPlaneStore, DataFeedBatchClaim, DataFeedLeaseRecord, DataSourceRecord,
    ManagerRecord, MetricBucketRecord, MetricsStore, RunShardRecord, WorkerRecord,
};
use tempfile::tempdir;

fn seed_test_run(
    store: &SqlStore,
    run_id: &str,
    namespace: &str,
    env: &str,
    state_json: &str,
    started_at: DateTime<Utc>,
    completed_at: Option<DateTime<Utc>>,
) {
    let plan_json = serde_json::json!({
        "run_id": run_id,
        "namespace": namespace,
        "config": { "env": env },
        "metadata": { "submitted_at": started_at.to_rfc3339() }
    })
    .to_string();
    store.store_run(run_id, &plan_json).unwrap();
    store.set_run_state(run_id, state_json).unwrap();
    let meta_json = serde_json::json!({
        "started_at": started_at.to_rfc3339(),
        "completed_at": completed_at.map(|t| t.to_rfc3339()),
        "elapsed_ms": 42
    })
    .to_string();
    store.set_run_meta(run_id, &meta_json).unwrap();
    store.set_vu_context(run_id, 0, "step1", "ok").unwrap();
    store.store_run_yaml(run_id, "test: seeded\n").unwrap();
}

async fn verify_store_parity(store: &SqlStore) {
    let now = Utc::now();
    let day = chrono::Duration::days(1);

    // 1. Basic run lifecycle + KV isolation
    store
        .set_run_state("run-life", r#"{"status":"running"}"#)
        .unwrap();
    assert_eq!(
        store.get_run_state("run-life").unwrap().unwrap(),
        r#"{"status":"running"}"#
    );
    store
        .set_vu_context("run-life", 42, "auth_token", "secret123")
        .unwrap();
    assert_eq!(
        store
            .get_vu_context("run-life", 42, "auth_token")
            .unwrap()
            .unwrap(),
        "secret123"
    );
    store
        .store_run("run-life", r#"{"run_id":"run-life","namespace":"smoke"}"#)
        .unwrap();
    store
        .set_run_summary("run-life", r#"{"total_steps":1}"#)
        .unwrap();
    assert_eq!(
        store.get_run_summary("run-life").unwrap().unwrap(),
        r#"{"total_steps":1}"#
    );
    store.store_run_yaml("run-life", "test: smoke\n").unwrap();
    assert_eq!(
        store.get_run_yaml("run-life").unwrap().unwrap(),
        "test: smoke\n"
    );
    assert!(store.delete_run("run-life").unwrap());
    assert!(!store.delete_run("missing-run").unwrap());

    // 2. Delete isolation preserves profiles & catalog records
    seed_test_run(
        store,
        "run-a",
        "orders/read",
        "dev",
        "\"Completed\"",
        now - day * 10,
        Some(now - day * 10),
    );
    seed_test_run(
        store,
        "run-b",
        "orders/write",
        "stage",
        "\"Completed\"",
        now - day * 2,
        Some(now - day * 2),
    );
    seed_test_run(
        store,
        "run-active",
        "orders/pay",
        "stage",
        "\"Running\"",
        now - day * 60,
        None,
    );
    store
        .put_raw("profile:dev:auth:orders_oauth", b"enc:v1:abc")
        .unwrap();
    store.put_raw("tc:item:tc-1", br#"{"id":"tc-1"}"#).unwrap();

    assert!(store.delete_run("run-a").unwrap());
    assert!(store.get_run("run-a").unwrap().is_none());
    assert!(store.get_run("run-b").unwrap().is_some());
    assert_eq!(
        store
            .get_raw("profile:dev:auth:orders_oauth")
            .unwrap()
            .unwrap(),
        b"enc:v1:abc"
    );
    assert_eq!(
        store.get_raw("tc:item:tc-1").unwrap().unwrap(),
        br#"{"id":"tc-1"}"#
    );

    // 3. Pagination & filtering
    let page = store
        .list_runs_paginated(&RunListFilter {
            namespace: Some("orders".to_string()),
            state: Some("active".to_string()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.items[0].run_id, "run-active");

    // 4. Prune protects active runs and deletes expired/excess
    seed_test_run(
        store,
        "run-expired",
        "orders/old",
        "dev",
        "\"Completed\"",
        now - day * 40,
        Some(now - day * 40),
    );
    let report = store
        .prune_runs(Some(Duration::from_secs(30 * 86_400)), Some(0), now)
        .unwrap();
    assert_eq!(report.deleted, 2);
    assert_eq!(report.skipped_active, 1);
    assert!(store.get_run("run-active").unwrap().is_some());
    assert!(
        store
            .get_raw("profile:dev:auth:orders_oauth")
            .unwrap()
            .is_some()
    );

    // 5. Artifacts gzip round-trip & 25MB guard
    let csv_bytes = b"user_id,tier\nu1,gold\nu2,silver\n";
    store
        .put_run_artifact("run-active", "users.csv", "text/csv", csv_bytes)
        .await
        .unwrap();
    let loaded_art = store
        .get_run_artifact("run-active", "users.csv")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded_art.bytes, csv_bytes);
    let oversized = vec![b'a'; MAX_ARTIFACT_UNCOMPRESSED_BYTES + 1];
    assert!(
        store
            .put_run_artifact("run-active", "too_big.csv", "text/csv", &oversized)
            .await
            .is_err()
    );

    // 6. Metric buckets, leases, managers, workers, shards
    store
        .insert_metric_bucket(&MetricBucketRecord {
            run_id: "run-active".to_string(),
            shard_id: "s0".to_string(),
            worker_id: "w1".to_string(),
            bucket_start: now,
            step_name: "checkout".to_string(),
            protocol: "http".to_string(),
            passed_count: 10,
            failed_count: 1,
            unrecovered_failures: 1,
            min_latency_ms: 2,
            max_latency_ms: 50,
            sum_latency_ms: 120,
            histogram_bytes: vec![1, 2, 3],
            custom_metrics_json: "[]".to_string(),
            vu_stats_json: "[]".to_string(),
            shard_epoch: 1,
        })
        .await
        .unwrap();
    assert_eq!(
        store.list_metric_buckets("run-active").await.unwrap().len(),
        1
    );

    assert!(
        store
            .try_acquire_lease("scheduler", "mgr-1", 30, now)
            .await
            .unwrap()
    );
    assert!(
        !store
            .try_acquire_lease("scheduler", "mgr-2", 30, now + chrono::Duration::seconds(5))
            .await
            .unwrap()
    );
    assert!(
        store
            .try_acquire_lease(
                "scheduler",
                "mgr-2",
                30,
                now + chrono::Duration::seconds(31)
            )
            .await
            .unwrap()
    );

    store
        .upsert_manager(&ManagerRecord {
            manager_id: "mgr-1".to_string(),
            hostname: "host-1".to_string(),
            http_addr: "0.0.0.0:8080".to_string(),
            grpc_addr: "0.0.0.0:50051".to_string(),
            mode: "manager-only".to_string(),
            version: "0.4.4".to_string(),
            status: "Online".to_string(),
            is_scheduler_leader: true,
            cpu_pct: 5.0,
            rss_mb: 64.0,
            started_at: now,
            last_heartbeat_at: now,
        })
        .await
        .unwrap();
    assert_eq!(store.list_managers().await.unwrap().len(), 1);

    store
        .upsert_worker(&WorkerRecord {
            worker_id: "w-1".to_string(),
            manager_id: "mgr-1".to_string(),
            hostname: "worker-1".to_string(),
            kind: "remote".to_string(),
            version: "0.4.4".to_string(),
            status: "Online".to_string(),
            max_vus: 500,
            active_vus: 20,
            available_vus: 480,
            effective_available_vus: 480,
            active_shards: 1,
            cpu_pct: 12.0,
            mem_used_mb: 128.0,
            mem_total_mb: 1024.0,
            mem_pct: 12.5,
            accepting_work: true,
            tags_json: "{}".to_string(),
            started_at: now,
            last_heartbeat_at: now,
        })
        .await
        .unwrap();
    assert_eq!(store.list_workers().await.unwrap().len(), 1);

    store
        .create_shards(&[RunShardRecord {
            shard_id: "sh-1".to_string(),
            run_id: "run-active".to_string(),
            shard_index: 0,
            total_shards: 1,
            vu_start: 0,
            vu_end: 10,
            status: "Queued".to_string(),
            target_worker_id: Some("w-1".to_string()),
            worker_id: None,
            manager_id: None,
            lease_expires_at: None,
            error_message: None,
            created_at: now,
            started_at: None,
            completed_at: None,
            updated_at: now,
            shard_epoch: 1,
            reassignment_count: 0,
            reassigned_from_worker_id: None,
            requeue_deadline_at: None,
            is_elastic: false,
        }])
        .await
        .unwrap();
    assert_eq!(store.list_run_shards("run-active").await.unwrap().len(), 1);

    // 7. Data sources metadata + atomic data_feed_leases batch claims
    let ds_sha = "a".repeat(64);
    let ds_rec = DataSourceRecord {
        id: "ds-1".to_string(),
        name: "users_prod".to_string(),
        namespace: "orders".to_string(),
        format: "csv".to_string(),
        file_path: format!("{ds_sha}.data"),
        sha256: ds_sha.clone(),
        row_count: 1000,
        byte_size: 4096,
        headers_json: r#"["id","email"]"#.to_string(),
        tags_json: r#"["prod","pii"]"#.to_string(),
        index_format: "elias_fano".to_string(),
        index_byte_size: 256,
        created_at: now,
        updated_at: now,
    };
    store.insert_data_source(&ds_rec).await.unwrap();
    assert_eq!(
        store
            .get_data_source("users_prod")
            .await
            .unwrap()
            .unwrap()
            .id,
        "ds-1"
    );
    assert_eq!(
        store.get_data_source("ds-1").await.unwrap().unwrap().name,
        "users_prod"
    );
    assert_eq!(
        store
            .list_data_sources(Some("orders"), Some("pii"))
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        store
            .list_data_sources(Some("orders"), Some("missing"))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.count_data_sources_by_sha256(&ds_sha).await.unwrap(),
        1
    );

    store
        .upsert_data_feed_lease(&DataFeedLeaseRecord {
            run_id: "run-active".to_string(),
            source_name: "customers".to_string(),
            file_sha256: ds_sha.clone(),
            rng_seed: 0xDEAD_BEEF_CAFE_BABEu64,
            next_cursor: 0,
            total_scheduled: 10,
            updated_at: now,
        })
        .await
        .unwrap();
    assert!(store.is_data_source_in_active_run(&ds_sha).await.unwrap());

    let prom = PrometheusMetrics::new();
    let c1 = store
        .claim_data_feed_batch("run-active", "customers", 6, Some(&prom))
        .await
        .unwrap();
    assert_eq!(
        c1,
        DataFeedBatchClaim {
            start_cursor: 0,
            end_cursor: 6,
            total_scheduled: 10,
            exhausted: false,
        }
    );
    let c2 = store
        .claim_data_feed_batch("run-active", "customers", 6, Some(&prom))
        .await
        .unwrap();
    assert_eq!(
        c2,
        DataFeedBatchClaim {
            start_cursor: 6,
            end_cursor: 10,
            total_scheduled: 10,
            exhausted: true,
        }
    );
    let c3 = store
        .claim_data_feed_batch("run-active", "customers", 6, Some(&prom))
        .await
        .unwrap();
    assert_eq!(
        c3,
        DataFeedBatchClaim {
            start_cursor: 10,
            end_cursor: 10,
            total_scheduled: 10,
            exhausted: true,
        }
    );
    let lease_loaded = store
        .get_data_feed_lease("run-active", "customers")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease_loaded.rng_seed, 0xDEAD_BEEF_CAFE_BABEu64);
    assert_eq!(lease_loaded.next_cursor, 10);

    assert!(
        store
            .delete_data_source("users_prod")
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        store.count_data_sources_by_sha256(&ds_sha).await.unwrap(),
        0
    );

    // Cleanup
    assert!(store.delete_run("run-active").unwrap());
    assert!(store.delete_raw("profile:dev:auth:orders_oauth").unwrap());
    assert!(store.delete_raw("tc:item:tc-1").unwrap());
}

#[tokio::test]
async fn test_sqlite_sql_store_parity_and_sync_bridge() {
    let temp = tempdir().unwrap();
    let store = SqlStore::new(&StorageConfig {
        data_dir: temp.path().to_path_buf(),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(store.backend_kind(), StorageBackendKind::Sqlite);
    store.ping().unwrap();
    verify_store_parity(&store).await;
    store.flush().unwrap();
}

#[tokio::test]
async fn test_postgres_sql_store_parity_when_configured() {
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        return;
    };
    if url.trim().is_empty() {
        return;
    }
    let temp = tempdir().unwrap();
    let store = SqlStore::connect(&StorageConfig {
        data_dir: temp.path().to_path_buf(),
        database_url: Some(url),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(store.backend_kind(), StorageBackendKind::Postgres);
    store.ping_async().await.unwrap();
    verify_store_parity(&store).await;
}
