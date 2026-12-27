use anyhow::Result;
use sqlx::Row;
use sqlx::postgres::PgPool;
use sqlx::sqlite::SqlitePool;

pub(super) async fn init_sqlite_schema(pool: &SqlitePool) -> Result<()> {
    let stmts = [
        r#"
        CREATE TABLE IF NOT EXISTS runs (
            run_id TEXT PRIMARY KEY,
            namespace TEXT NOT NULL DEFAULT '',
            env TEXT NOT NULL DEFAULT 'default',
            state TEXT NOT NULL DEFAULT 'Submitted',
            state_reason TEXT,
            state_json TEXT NOT NULL DEFAULT '"Submitted"',
            trace_mode TEXT NOT NULL DEFAULT 'full',
            virtual_users INTEGER NOT NULL DEFAULT 1,
            plan_json TEXT,
            yaml_source TEXT,
            meta_json TEXT,
            summary_json TEXT,
            replayed_from_run_id TEXT,
            test_case_id TEXT,
            test_case_version INTEGER,
            suite_run_id TEXT,
            schedule_id TEXT,
            submitted_at TEXT,
            queued_at TEXT,
            started_at TEXT,
            completed_at TEXT,
            elapsed_ms INTEGER,
            updated_at TEXT NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_runs_started ON runs (started_at DESC, run_id DESC)",
        "CREATE INDEX IF NOT EXISTS idx_runs_state_queued ON runs (state, queued_at)",
        "CREATE INDEX IF NOT EXISTS idx_runs_namespace ON runs (namespace)",
        "CREATE INDEX IF NOT EXISTS idx_runs_env ON runs (env)",
        "CREATE INDEX IF NOT EXISTS idx_runs_test_case ON runs (test_case_id)",
        "CREATE INDEX IF NOT EXISTS idx_runs_suite_run ON runs (suite_run_id)",
        r#"
        CREATE TABLE IF NOT EXISTS run_shards (
            shard_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            shard_index INTEGER NOT NULL,
            total_shards INTEGER NOT NULL,
            vu_start INTEGER NOT NULL,
            vu_end INTEGER NOT NULL,
            status TEXT NOT NULL,
            target_worker_id TEXT,
            worker_id TEXT,
            manager_id TEXT,
            lease_expires_at TEXT,
            error_message TEXT,
            created_at TEXT NOT NULL,
            started_at TEXT,
            completed_at TEXT,
            updated_at TEXT NOT NULL,
            shard_epoch INTEGER NOT NULL DEFAULT 1,
            reassignment_count INTEGER NOT NULL DEFAULT 0,
            reassigned_from_worker_id TEXT,
            requeue_deadline_at TEXT,
            is_elastic INTEGER NOT NULL DEFAULT 0
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_shards_status_lease ON run_shards (status, lease_expires_at)",
        "CREATE INDEX IF NOT EXISTS idx_shards_run ON run_shards (run_id)",
        "CREATE INDEX IF NOT EXISTS idx_shards_worker ON run_shards (worker_id)",
        r#"
        CREATE TABLE IF NOT EXISTS run_metric_buckets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            shard_id TEXT NOT NULL,
            worker_id TEXT NOT NULL,
            bucket_start TEXT NOT NULL,
            step_name TEXT NOT NULL,
            protocol TEXT NOT NULL,
            passed_count INTEGER NOT NULL,
            failed_count INTEGER NOT NULL,
            unrecovered_failures INTEGER NOT NULL,
            min_latency_ms INTEGER NOT NULL,
            max_latency_ms INTEGER NOT NULL,
            sum_latency_ms INTEGER NOT NULL,
            histogram_bytes BLOB NOT NULL,
            custom_metrics_json TEXT NOT NULL,
            vu_stats_json TEXT NOT NULL,
            shard_epoch INTEGER NOT NULL DEFAULT 1
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_buckets_run_time ON run_metric_buckets (run_id, bucket_start)",
        r#"
        CREATE TABLE IF NOT EXISTS step_traces (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            trace_key TEXT NOT NULL,
            vu_id INTEGER NOT NULL,
            iteration INTEGER NOT NULL,
            task_id TEXT NOT NULL,
            step_name TEXT NOT NULL,
            retry_attempt INTEGER NOT NULL,
            status TEXT NOT NULL,
            latency_ms INTEGER NOT NULL,
            executed_at TEXT NOT NULL,
            result_json TEXT NOT NULL,
            shard_id TEXT NOT NULL DEFAULT '',
            shard_epoch INTEGER NOT NULL DEFAULT 1,
            UNIQUE (run_id, trace_key)
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_traces_run_id ON step_traces (run_id, id)",
        r#"
        CREATE TABLE IF NOT EXISTS run_artifacts (
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            artifact_name TEXT NOT NULL,
            content_type TEXT NOT NULL,
            compressed_bytes BLOB NOT NULL,
            uncompressed_size INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (run_id, artifact_name)
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS managers (
            manager_id TEXT PRIMARY KEY,
            hostname TEXT NOT NULL,
            http_addr TEXT NOT NULL,
            grpc_addr TEXT NOT NULL,
            mode TEXT NOT NULL,
            version TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'Online',
            is_scheduler_leader INTEGER NOT NULL DEFAULT 0,
            cpu_pct REAL NOT NULL DEFAULT 0.0,
            rss_mb REAL NOT NULL DEFAULT 0.0,
            started_at TEXT NOT NULL,
            last_heartbeat_at TEXT NOT NULL
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS workers (
            worker_id TEXT PRIMARY KEY,
            manager_id TEXT NOT NULL,
            hostname TEXT NOT NULL,
            kind TEXT NOT NULL,
            version TEXT NOT NULL,
            status TEXT NOT NULL,
            max_vus INTEGER NOT NULL,
            active_vus INTEGER NOT NULL,
            available_vus INTEGER NOT NULL,
            effective_available_vus INTEGER NOT NULL,
            active_shards INTEGER NOT NULL DEFAULT 0,
            cpu_pct REAL NOT NULL DEFAULT 0.0,
            mem_used_mb REAL NOT NULL DEFAULT 0.0,
            mem_total_mb REAL NOT NULL DEFAULT 0.0,
            mem_pct REAL NOT NULL DEFAULT 0.0,
            accepting_work INTEGER NOT NULL DEFAULT 1,
            tags_json TEXT NOT NULL DEFAULT '{}',
            started_at TEXT NOT NULL,
            last_heartbeat_at TEXT NOT NULL
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS cluster_leases (
            lease_name TEXT PRIMARY KEY,
            holder_id TEXT NOT NULL,
            expires_at TEXT NOT NULL
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS profiles (
            key_id TEXT PRIMARY KEY,
            env TEXT NOT NULL,
            kind TEXT NOT NULL,
            scope TEXT NOT NULL DEFAULT '',
            name TEXT NOT NULL,
            payload BLOB NOT NULL,
            updated_at TEXT NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_profiles_env_kind ON profiles (env, kind)",
        r#"
        CREATE TABLE IF NOT EXISTS catalog_records (
            key_id TEXT PRIMARY KEY,
            entity_type TEXT NOT NULL,
            payload BLOB NOT NULL,
            updated_at TEXT NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_catalog_entity ON catalog_records (entity_type, key_id)",
        r#"
        CREATE TABLE IF NOT EXISTS data_sources (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            namespace TEXT NOT NULL DEFAULT 'default',
            format TEXT NOT NULL,
            file_path TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            row_count INTEGER NOT NULL,
            byte_size INTEGER NOT NULL,
            headers_json TEXT NOT NULL DEFAULT '[]',
            tags_json TEXT NOT NULL DEFAULT '[]',
            index_format TEXT NOT NULL DEFAULT 'elias_fano',
            index_byte_size INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_data_sources_ns ON data_sources (namespace)",
        "CREATE INDEX IF NOT EXISTS idx_data_sources_sha ON data_sources (sha256)",
        r#"
        CREATE TABLE IF NOT EXISTS data_feed_leases (
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            source_name TEXT NOT NULL,
            file_sha256 TEXT NOT NULL,
            rng_seed INTEGER NOT NULL,
            next_cursor INTEGER NOT NULL DEFAULT 0,
            total_scheduled INTEGER NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (run_id, source_name)
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_feed_leases_sha ON data_feed_leases (file_sha256)",
        r#"
        CREATE TABLE IF NOT EXISTS run_live_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            captured_at TEXT NOT NULL,
            interval_label TEXT NOT NULL,
            summary_json TEXT NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_live_snapshots_run ON run_live_snapshots (run_id, captured_at DESC)",
        r#"
        CREATE TABLE IF NOT EXISTS server_settings (
            key TEXT PRIMARY KEY,
            value_json TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        "#,
    ];
    for sql in stmts {
        sqlx::query(sql).execute(pool).await?;
    }
    let ds_cols = sqlx::query("PRAGMA table_info(data_sources)")
        .fetch_all(pool)
        .await?;
    let has_idx_fmt = ds_cols
        .iter()
        .any(|r| r.get::<String, _>("name") == "index_format");
    if !has_idx_fmt {
        sqlx::query(
            "ALTER TABLE data_sources ADD COLUMN index_format TEXT NOT NULL DEFAULT 'elias_fano'",
        )
        .execute(pool)
        .await?;
    }
    let has_idx_size = ds_cols
        .iter()
        .any(|r| r.get::<String, _>("name") == "index_byte_size");
    if !has_idx_size {
        sqlx::query(
            "ALTER TABLE data_sources ADD COLUMN index_byte_size INTEGER NOT NULL DEFAULT 0",
        )
        .execute(pool)
        .await?;
    }
    let mgr_cols = sqlx::query("PRAGMA table_info(managers)")
        .fetch_all(pool)
        .await?;
    let has_mgr_status = mgr_cols
        .iter()
        .any(|r| r.get::<String, _>("name") == "status");
    if !has_mgr_status {
        sqlx::query("ALTER TABLE managers ADD COLUMN status TEXT NOT NULL DEFAULT 'Online'")
            .execute(pool)
            .await?;
    }
    let shard_cols = sqlx::query("PRAGMA table_info(run_shards)")
        .fetch_all(pool)
        .await?;
    for (col, ddl) in [
        ("shard_epoch", "ALTER TABLE run_shards ADD COLUMN shard_epoch INTEGER NOT NULL DEFAULT 1"),
        ("reassignment_count", "ALTER TABLE run_shards ADD COLUMN reassignment_count INTEGER NOT NULL DEFAULT 0"),
        ("reassigned_from_worker_id", "ALTER TABLE run_shards ADD COLUMN reassigned_from_worker_id TEXT"),
        ("requeue_deadline_at", "ALTER TABLE run_shards ADD COLUMN requeue_deadline_at TEXT"),
        ("is_elastic", "ALTER TABLE run_shards ADD COLUMN is_elastic INTEGER NOT NULL DEFAULT 0"),
    ] {
        if !shard_cols.iter().any(|r| r.get::<String, _>("name") == col) {
            sqlx::query(ddl).execute(pool).await?;
        }
    }
    let bkt_cols = sqlx::query("PRAGMA table_info(run_metric_buckets)")
        .fetch_all(pool)
        .await?;
    if !bkt_cols.iter().any(|r| r.get::<String, _>("name") == "shard_epoch") {
        sqlx::query("ALTER TABLE run_metric_buckets ADD COLUMN shard_epoch INTEGER NOT NULL DEFAULT 1")
            .execute(pool)
            .await?;
    }
    let tr_cols = sqlx::query("PRAGMA table_info(step_traces)")
        .fetch_all(pool)
        .await?;
    for (col, ddl) in [
        ("shard_id", "ALTER TABLE step_traces ADD COLUMN shard_id TEXT NOT NULL DEFAULT ''"),
        ("shard_epoch", "ALTER TABLE step_traces ADD COLUMN shard_epoch INTEGER NOT NULL DEFAULT 1"),
    ] {
        if !tr_cols.iter().any(|r| r.get::<String, _>("name") == col) {
            sqlx::query(ddl).execute(pool).await?;
        }
    }
    Ok(())
}

pub(super) async fn init_postgres_schema(pool: &PgPool) -> Result<()> {
    let stmts = [
        r#"
        CREATE TABLE IF NOT EXISTS runs (
            run_id TEXT PRIMARY KEY,
            namespace TEXT NOT NULL DEFAULT '',
            env TEXT NOT NULL DEFAULT 'default',
            state TEXT NOT NULL DEFAULT 'Submitted',
            state_reason TEXT,
            state_json TEXT NOT NULL DEFAULT '"Submitted"',
            trace_mode TEXT NOT NULL DEFAULT 'full',
            virtual_users INTEGER NOT NULL DEFAULT 1,
            plan_json TEXT,
            yaml_source TEXT,
            meta_json TEXT,
            summary_json TEXT,
            replayed_from_run_id TEXT,
            test_case_id TEXT,
            test_case_version INTEGER,
            suite_run_id TEXT,
            schedule_id TEXT,
            submitted_at TIMESTAMPTZ,
            queued_at TIMESTAMPTZ,
            started_at TIMESTAMPTZ,
            completed_at TIMESTAMPTZ,
            elapsed_ms BIGINT,
            updated_at TIMESTAMPTZ NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_runs_started ON runs (started_at DESC, run_id DESC)",
        "CREATE INDEX IF NOT EXISTS idx_runs_state_queued ON runs (state, queued_at)",
        "CREATE INDEX IF NOT EXISTS idx_runs_namespace ON runs (namespace)",
        "CREATE INDEX IF NOT EXISTS idx_runs_env ON runs (env)",
        "CREATE INDEX IF NOT EXISTS idx_runs_test_case ON runs (test_case_id)",
        "CREATE INDEX IF NOT EXISTS idx_runs_suite_run ON runs (suite_run_id)",
        r#"
        CREATE TABLE IF NOT EXISTS run_shards (
            shard_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            shard_index INTEGER NOT NULL,
            total_shards INTEGER NOT NULL,
            vu_start INTEGER NOT NULL,
            vu_end INTEGER NOT NULL,
            status TEXT NOT NULL,
            target_worker_id TEXT,
            worker_id TEXT,
            manager_id TEXT,
            lease_expires_at TIMESTAMPTZ,
            error_message TEXT,
            created_at TIMESTAMPTZ NOT NULL,
            started_at TIMESTAMPTZ,
            completed_at TIMESTAMPTZ,
            updated_at TIMESTAMPTZ NOT NULL,
            shard_epoch INTEGER NOT NULL DEFAULT 1,
            reassignment_count INTEGER NOT NULL DEFAULT 0,
            reassigned_from_worker_id TEXT,
            requeue_deadline_at TIMESTAMPTZ,
            is_elastic BOOLEAN NOT NULL DEFAULT FALSE
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_shards_status_lease ON run_shards (status, lease_expires_at)",
        "CREATE INDEX IF NOT EXISTS idx_shards_run ON run_shards (run_id)",
        "CREATE INDEX IF NOT EXISTS idx_shards_worker ON run_shards (worker_id)",
        r#"
        CREATE TABLE IF NOT EXISTS run_metric_buckets (
            id BIGSERIAL PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            shard_id TEXT NOT NULL,
            worker_id TEXT NOT NULL,
            bucket_start TIMESTAMPTZ NOT NULL,
            step_name TEXT NOT NULL,
            protocol TEXT NOT NULL,
            passed_count BIGINT NOT NULL,
            failed_count BIGINT NOT NULL,
            unrecovered_failures BIGINT NOT NULL,
            min_latency_ms BIGINT NOT NULL,
            max_latency_ms BIGINT NOT NULL,
            sum_latency_ms BIGINT NOT NULL,
            histogram_bytes BYTEA NOT NULL,
            custom_metrics_json TEXT NOT NULL,
            vu_stats_json TEXT NOT NULL,
            shard_epoch INTEGER NOT NULL DEFAULT 1
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_buckets_run_time ON run_metric_buckets (run_id, bucket_start)",
        r#"
        CREATE TABLE IF NOT EXISTS step_traces (
            id BIGSERIAL PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            trace_key TEXT NOT NULL,
            vu_id INTEGER NOT NULL,
            iteration BIGINT NOT NULL,
            task_id TEXT NOT NULL,
            step_name TEXT NOT NULL,
            retry_attempt INTEGER NOT NULL,
            status TEXT NOT NULL,
            latency_ms BIGINT NOT NULL,
            executed_at TIMESTAMPTZ NOT NULL,
            result_json TEXT NOT NULL,
            shard_id TEXT NOT NULL DEFAULT '',
            shard_epoch INTEGER NOT NULL DEFAULT 1,
            UNIQUE (run_id, trace_key)
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_traces_run_id ON step_traces (run_id, id)",
        r#"
        CREATE TABLE IF NOT EXISTS run_artifacts (
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            artifact_name TEXT NOT NULL,
            content_type TEXT NOT NULL,
            compressed_bytes BYTEA NOT NULL,
            uncompressed_size BIGINT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (run_id, artifact_name)
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS managers (
            manager_id TEXT PRIMARY KEY,
            hostname TEXT NOT NULL,
            http_addr TEXT NOT NULL,
            grpc_addr TEXT NOT NULL,
            mode TEXT NOT NULL,
            version TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'Online',
            is_scheduler_leader BOOLEAN NOT NULL DEFAULT FALSE,
            cpu_pct DOUBLE PRECISION NOT NULL DEFAULT 0.0,
            rss_mb DOUBLE PRECISION NOT NULL DEFAULT 0.0,
            started_at TIMESTAMPTZ NOT NULL,
            last_heartbeat_at TIMESTAMPTZ NOT NULL
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS workers (
            worker_id TEXT PRIMARY KEY,
            manager_id TEXT NOT NULL,
            hostname TEXT NOT NULL,
            kind TEXT NOT NULL,
            version TEXT NOT NULL,
            status TEXT NOT NULL,
            max_vus INTEGER NOT NULL,
            active_vus INTEGER NOT NULL,
            available_vus INTEGER NOT NULL,
            effective_available_vus INTEGER NOT NULL,
            active_shards INTEGER NOT NULL DEFAULT 0,
            cpu_pct DOUBLE PRECISION NOT NULL DEFAULT 0.0,
            mem_used_mb DOUBLE PRECISION NOT NULL DEFAULT 0.0,
            mem_total_mb DOUBLE PRECISION NOT NULL DEFAULT 0.0,
            mem_pct DOUBLE PRECISION NOT NULL DEFAULT 0.0,
            accepting_work BOOLEAN NOT NULL DEFAULT TRUE,
            tags_json TEXT NOT NULL DEFAULT '{}',
            started_at TIMESTAMPTZ NOT NULL,
            last_heartbeat_at TIMESTAMPTZ NOT NULL
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS cluster_leases (
            lease_name TEXT PRIMARY KEY,
            holder_id TEXT NOT NULL,
            expires_at TIMESTAMPTZ NOT NULL
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS profiles (
            key_id TEXT PRIMARY KEY,
            env TEXT NOT NULL,
            kind TEXT NOT NULL,
            scope TEXT NOT NULL DEFAULT '',
            name TEXT NOT NULL,
            payload BYTEA NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_profiles_env_kind ON profiles (env, kind)",
        r#"
        CREATE TABLE IF NOT EXISTS catalog_records (
            key_id TEXT PRIMARY KEY,
            entity_type TEXT NOT NULL,
            payload BYTEA NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_catalog_entity ON catalog_records (entity_type, key_id)",
        r#"
        CREATE TABLE IF NOT EXISTS data_sources (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            namespace TEXT NOT NULL DEFAULT 'default',
            format TEXT NOT NULL,
            file_path TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            row_count BIGINT NOT NULL,
            byte_size BIGINT NOT NULL,
            headers_json TEXT NOT NULL DEFAULT '[]',
            tags_json TEXT NOT NULL DEFAULT '[]',
            index_format TEXT NOT NULL DEFAULT 'elias_fano',
            index_byte_size BIGINT NOT NULL DEFAULT 0,
            created_at TIMESTAMPTZ NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_data_sources_ns ON data_sources (namespace)",
        "CREATE INDEX IF NOT EXISTS idx_data_sources_sha ON data_sources (sha256)",
        r#"
        CREATE TABLE IF NOT EXISTS data_feed_leases (
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            source_name TEXT NOT NULL,
            file_sha256 TEXT NOT NULL,
            rng_seed BIGINT NOT NULL,
            next_cursor BIGINT NOT NULL DEFAULT 0,
            total_scheduled BIGINT NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (run_id, source_name)
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_feed_leases_sha ON data_feed_leases (file_sha256)",
        r#"
        CREATE TABLE IF NOT EXISTS run_live_snapshots (
            id BIGSERIAL PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            captured_at TIMESTAMPTZ NOT NULL,
            interval_label TEXT NOT NULL,
            summary_json TEXT NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_live_snapshots_run ON run_live_snapshots (run_id, captured_at DESC)",
        r#"
        CREATE TABLE IF NOT EXISTS server_settings (
            key TEXT PRIMARY KEY,
            value_json TEXT NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        )
        "#,
    ];
    for sql in stmts {
        sqlx::query(sql).execute(pool).await?;
    }
    sqlx::query(
        "ALTER TABLE data_sources ADD COLUMN IF NOT EXISTS index_format TEXT NOT NULL DEFAULT 'elias_fano'",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "ALTER TABLE data_sources ADD COLUMN IF NOT EXISTS index_byte_size BIGINT NOT NULL DEFAULT 0",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "ALTER TABLE managers ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'Online'",
    )
    .execute(pool)
    .await?;
    for ddl in [
        "ALTER TABLE run_shards ADD COLUMN IF NOT EXISTS shard_epoch INTEGER NOT NULL DEFAULT 1",
        "ALTER TABLE run_shards ADD COLUMN IF NOT EXISTS reassignment_count INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE run_shards ADD COLUMN IF NOT EXISTS reassigned_from_worker_id TEXT",
        "ALTER TABLE run_shards ADD COLUMN IF NOT EXISTS requeue_deadline_at TIMESTAMPTZ",
        "ALTER TABLE run_shards ADD COLUMN IF NOT EXISTS is_elastic BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE run_metric_buckets ADD COLUMN IF NOT EXISTS shard_epoch INTEGER NOT NULL DEFAULT 1",
        "ALTER TABLE step_traces ADD COLUMN IF NOT EXISTS shard_id TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE step_traces ADD COLUMN IF NOT EXISTS shard_epoch INTEGER NOT NULL DEFAULT 1",
    ] {
        sqlx::query(ddl).execute(pool).await?;
    }
    Ok(())
}
