use clap::{Parser, Subcommand, ValueEnum};
use std::path::PathBuf;

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
pub enum OutputFormat {
    Pretty,
    Json,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
pub enum McpTransportArg {
    StreamableHttp,
    Sse,
    Stdio,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
pub enum LogFormatArg {
    Text,
    Json,
}

#[derive(Parser, Debug)]
#[command(author, version, about = "atlasuri — AI-first multi-protocol integration, chaos, and load testing platform", long_about = None)]
pub struct Cli {
    /// Log output format: text or json (overrides ATLASURI_LOG_FORMAT)
    #[arg(long, global = true, value_enum)]
    pub log_format: Option<LogFormatArg>,

    /// Optional OpenTelemetry OTLP gRPC endpoint (overrides OTEL_EXPORTER_OTLP_ENDPOINT)
    #[arg(long, global = true, value_name = "URL")]
    pub otlp_endpoint: Option<String>,

    /// Enable tokio-console task instrumentation server (requires --features tokio-console and --cfg tokio_unstable)
    #[arg(long, global = true, default_value_t = false)]
    pub tokio_console: bool,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Execute a YAML test plan locally
    Run {
        /// Path to the YAML test plan
        #[arg(short, long, value_name = "FILE")]
        plan: PathBuf,

        /// Output format: pretty or json
        #[arg(short, long, value_enum, default_value_t = OutputFormat::Pretty)]
        format: OutputFormat,

        /// Persistent data directory (defaults to an ephemeral temp directory per local run)
        #[arg(long, value_name = "DIR")]
        data_dir: Option<PathBuf>,

        /// Fail steps cleanly when any ${...} interpolation variable is unresolved
        #[arg(long, default_value_t = false)]
        strict_vars: bool,

        /// Path to YAML profiles file (defaults to ~/.atlasuri/profiles.yaml if present)
        #[arg(long, value_name = "FILE")]
        profiles: Option<PathBuf>,

        /// Environment namespace override (e.g. dev, stage, prod)
        #[arg(long, value_name = "ENV")]
        env: Option<String>,
    },
    /// Validate a YAML test plan and optionally check live connections
    Validate {
        /// Check live connections and authentication without running scenario operations
        #[arg(long)]
        probe: bool,

        /// Timeout for each live check, including credential resolution (default 5s)
        #[arg(long, requires = "probe", value_name = "DURATION")]
        probe_timeout: Option<String>,

        /// Path to the YAML test plan
        #[arg(short, long, value_name = "FILE")]
        plan: PathBuf,

        /// Path to YAML profiles file (defaults to ~/.atlasuri/profiles.yaml if present)
        #[arg(long, value_name = "FILE")]
        profiles: Option<PathBuf>,

        /// Environment namespace override for profile reference validation
        #[arg(long, value_name = "ENV")]
        env: Option<String>,
    },
    /// Start the Atlasuri MCP Server for AI agent workflows
    Mcp {
        /// Transport mode: streamable-http, sse (legacy alias), or stdio
        #[arg(short, long, value_enum, default_value_t = McpTransportArg::StreamableHttp)]
        transport: McpTransportArg,

        /// Host interface for HTTP transports
        #[arg(long, default_value = "0.0.0.0")]
        host: String,

        /// Port for HTTP transports
        #[arg(short, long, default_value_t = 8090)]
        port: u16,

        /// Optional remote Atlasuri server URL (e.g. http://localhost:8080)
        #[arg(short, long, value_name = "URL")]
        server: Option<String>,

        /// Local data directory when running standalone embedded MCP
        #[arg(long, value_name = "DIR")]
        data_dir: Option<PathBuf>,

        /// Bearer auth token for remote server or authenticated HTTP mode (overrides ATLASURI_AUTH_TOKEN)
        #[arg(long, value_name = "TOKEN")]
        auth_token: Option<String>,
    },
    /// Start the Atlasuri Server (Admin UI, REST API, Simulator, and optional MCP HTTP)
    Server {
        /// Host address to bind
        #[arg(long, default_value = "0.0.0.0")]
        host: String,

        /// Port to run the REST API and Admin UI on (Simulator runs on port + 1)
        #[arg(short, long, default_value_t = 8080)]
        port: u16,

        /// Port to run the embedded MCP HTTP server on
        #[arg(long, default_value_t = 8090)]
        mcp_port: u16,

        /// Disable the embedded MCP HTTP server
        #[arg(long, default_value_t = false)]
        no_mcp: bool,

        /// Optional database connection URL (PostgreSQL or SQLite; defaults to local SQLite)
        #[arg(long, alias = "postgres-url", value_name = "URL")]
        database_url: Option<String>,

        /// Maximum PostgreSQL storage connection pool size per Manager (1..=1000; default: 20; overrides ATLASURI_DB_MAX_CONNECTIONS)
        #[arg(long, value_name = "N")]
        db_max_connections: Option<u32>,

        /// Persistent data directory (SQLite database and encryption master key)
        #[arg(long, value_name = "DIR")]
        data_dir: Option<PathBuf>,

        /// Maximum concurrent test runs
        #[arg(long)]
        max_concurrent_runs: Option<usize>,

        /// Maximum concurrent active Virtual Users
        #[arg(long)]
        max_active_vus: Option<u32>,

        /// Optional YAML profiles file to seed on startup
        #[arg(long, value_name = "FILE")]
        profiles: Option<PathBuf>,

        /// Opt-in Bearer token(s), comma-separated for rotation (overrides ATLASURI_AUTH_TOKEN)
        #[arg(long, value_name = "TOKEN")]
        auth_token: Option<String>,

        /// Opt-in OIDC issuer base URL for RS256/ES256 JWT validation (overrides ATLASURI_OIDC_ISSUER)
        #[arg(long, value_name = "URL")]
        oidc_issuer: Option<String>,

        /// Expected OIDC JWT audience claim (overrides ATLASURI_OIDC_AUDIENCE)
        #[arg(long, value_name = "AUD")]
        oidc_audience: Option<String>,

        /// Run retention TTL (e.g. '30d', '72h', or '0' to disable; overrides ATLASURI_RETENTION_TTL)
        #[arg(long, value_name = "DURATION")]
        retention_ttl: Option<String>,

        /// Optional maximum completed runs kept (overrides ATLASURI_RETENTION_MAX_RUNS)
        #[arg(long, value_name = "COUNT")]
        retention_max_runs: Option<usize>,

        /// Background retention sweep interval (e.g. '10m'; overrides ATLASURI_RETENTION_SWEEP_INTERVAL)
        #[arg(long, value_name = "DURATION")]
        retention_sweep_interval: Option<String>,

        /// Default live telemetry snapshot interval: '1m', '5m', or '10m' (overrides ATLASURI_LIVE_STATS_INTERVAL)
        #[arg(long, value_name = "INTERVAL")]
        live_stats_interval: Option<String>,

        /// Run as stateless API/gRPC control-plane manager without an embedded VU worker pool
        #[arg(long, default_value_t = false)]
        manager_only: bool,

        /// gRPC cluster service port for worker registration and shard streaming
        #[arg(long, default_value_t = 50051, value_name = "PORT")]
        grpc_port: u16,

        /// Shared bearer token required on Worker gRPC RPCs (overrides ATLASURI_WORKER_TOKEN)
        #[arg(long, value_name = "TOKEN")]
        worker_token: Option<String>,

        /// Explicit manager node identifier (overrides ATLASURI_MANAGER_ID; defaults to hostname-uuid)
        #[arg(long, value_name = "ID")]
        manager_id: Option<String>,
    },
    /// Start a stateless distributed VU Worker agent connecting to a Manager over gRPC
    Worker {
        /// Manager gRPC endpoint URL (e.g. http://atlasuri-manager:50051; overrides ATLASURI_MANAGER_URL)
        #[arg(long, value_name = "URL")]
        manager: Option<String>,

        /// Maximum concurrent Virtual Users this worker will execute (overrides ATLASURI_WORKER_MAX_VUS)
        #[arg(long, value_name = "N")]
        max_vus: Option<u32>,

        /// Shared bearer token matching the Manager's --worker-token (overrides ATLASURI_WORKER_TOKEN)
        #[arg(long, value_name = "TOKEN")]
        worker_token: Option<String>,

        /// Explicit worker node identifier (overrides ATLASURI_WORKER_ID; defaults to hostname-worker-uuid)
        #[arg(long, value_name = "ID")]
        worker_id: Option<String>,

        /// Opt-in HTTP debug/metrics port on the worker exposing /metrics and /debug/pprof/* (overrides ATLASURI_WORKER_DEBUG_PORT)
        #[arg(long, value_name = "PORT")]
        debug_port: Option<u16>,

        /// Bind host for worker --debug-port listener (overrides ATLASURI_WORKER_DEBUG_HOST)
        #[arg(long, default_value = "127.0.0.1", value_name = "HOST")]
        debug_host: String,

        /// Worker capability/pool tags as KEY=VALUE (repeatable; overrides ATLASURI_WORKER_TAGS)
        #[arg(long = "tags", value_name = "KEY=VALUE")]
        tags: Vec<String>,
    },
    /// Run a standalone webhook-driven elastic worker provisioner (local subprocesses or Podman containers)
    Provisioner {
        #[command(subcommand)]
        mode: ProvisionerCommands,
    },
    /// Manage environment-namespaced auth, TLS, and connection profiles
    Profiles {
        /// Optional remote Atlasuri server URL (e.g. http://localhost:8080)
        #[arg(short, long, global = true, value_name = "URL")]
        server: Option<String>,

        /// Local data directory when operating without --server
        #[arg(long, global = true, value_name = "DIR")]
        data_dir: Option<PathBuf>,

        /// Bearer auth token when operating against an authenticated --server (overrides ATLASURI_AUTH_TOKEN)
        #[arg(long, global = true, value_name = "TOKEN")]
        auth_token: Option<String>,

        #[command(subcommand)]
        action: ProfileCommands,
    },
    /// Manage persistent test cases, versions, and batch YAML import/export
    Testcases {
        #[arg(short, long, global = true, value_name = "URL")]
        server: Option<String>,
        #[arg(long, global = true, value_name = "DIR")]
        data_dir: Option<PathBuf>,
        #[arg(long, global = true, value_name = "TOKEN")]
        auth_token: Option<String>,
        #[command(subcommand)]
        action: TestcaseCommands,
    },
    /// Manage named test suites and suite runs
    Suites {
        #[arg(short, long, global = true, value_name = "URL")]
        server: Option<String>,
        #[arg(long, global = true, value_name = "DIR")]
        data_dir: Option<PathBuf>,
        #[arg(long, global = true, value_name = "TOKEN")]
        auth_token: Option<String>,
        #[command(subcommand)]
        action: SuiteCommands,
    },
    /// Manage recurring cron and one-time execution schedules
    Schedules {
        #[arg(short, long, global = true, value_name = "URL")]
        server: Option<String>,
        #[arg(long, global = true, value_name = "DIR")]
        data_dir: Option<PathBuf>,
        #[arg(long, global = true, value_name = "TOKEN")]
        auth_token: Option<String>,
        #[command(subcommand)]
        action: ScheduleCommands,
    },
}

#[derive(Subcommand, Debug)]
pub enum ProvisionerCommands {
    /// Spawn and stop local `atlasuri worker` subprocesses on demand via signed scale webhooks
    Local {
        /// Bind address for the webhook HTTP server (e.g. 127.0.0.1:8095)
        #[arg(long, default_value = "127.0.0.1:8095", value_name = "HOST:PORT")]
        listen: String,

        /// Manager gRPC endpoint URL passed to spawned workers
        #[arg(long, value_name = "URL")]
        manager: String,

        /// Max VUs passed to each spawned worker
        #[arg(long, default_value_t = 100, value_name = "N")]
        worker_max_vus: u32,

        /// Minimum number of managed workers kept running
        #[arg(long, default_value_t = 0, value_name = "N")]
        min_workers: u32,

        /// Maximum number of managed workers allowed
        #[arg(long, default_value_t = 4, value_name = "N")]
        max_workers: u32,

        /// Shared HMAC-SHA256 secret matching Manager's ATLASURI_SCALE_WEBHOOK_SECRET
        #[arg(long, value_name = "SECRET")]
        webhook_secret: Option<String>,

        /// Shared bearer token passed to spawned workers
        #[arg(long, value_name = "TOKEN")]
        worker_token: Option<String>,

        /// Optional worker pool tag (`pool=<value>`) attached to spawned workers
        #[arg(long, value_name = "POOL")]
        pool: Option<String>,

        /// Allow evicting busy workers during scale-down when no idle workers remain
        #[arg(long, default_value_t = false)]
        allow_active_eviction: bool,
    },
    /// Spawn and stop `atlasuri worker` Podman containers on demand via signed scale webhooks
    Podman {
        /// Bind address for the webhook HTTP server (e.g. 127.0.0.1:8095)
        #[arg(long, default_value = "127.0.0.1:8095", value_name = "HOST:PORT")]
        listen: String,

        /// Manager gRPC endpoint URL passed to spawned worker containers
        #[arg(long, value_name = "URL")]
        manager: String,

        /// Container image to launch for each worker
        #[arg(long, value_name = "IMAGE")]
        image: String,

        /// Optional Podman network name to attach spawned containers to
        #[arg(long, value_name = "NETWORK")]
        network: Option<String>,

        /// Optional Podman `--cpus` limit per worker container
        #[arg(long, value_name = "CPUS")]
        cpu_limit: Option<String>,

        /// Optional Podman `--memory` limit per worker container (e.g. 1g)
        #[arg(long, value_name = "MEMORY")]
        memory_limit: Option<String>,

        /// Max VUs passed to each spawned worker container
        #[arg(long, default_value_t = 100, value_name = "N")]
        worker_max_vus: u32,

        /// Minimum number of managed workers kept running
        #[arg(long, default_value_t = 0, value_name = "N")]
        min_workers: u32,

        /// Maximum number of managed workers allowed
        #[arg(long, default_value_t = 4, value_name = "N")]
        max_workers: u32,

        /// Shared HMAC-SHA256 secret matching Manager's ATLASURI_SCALE_WEBHOOK_SECRET
        #[arg(long, value_name = "SECRET")]
        webhook_secret: Option<String>,

        /// Shared bearer token passed to spawned workers
        #[arg(long, value_name = "TOKEN")]
        worker_token: Option<String>,

        /// Optional worker pool tag (`pool=<value>`) attached to spawned workers
        #[arg(long, value_name = "POOL")]
        pool: Option<String>,

        /// Allow evicting busy workers during scale-down when no idle workers remain
        #[arg(long, default_value_t = false)]
        allow_active_eviction: bool,
    },
}

#[derive(Subcommand, Debug)]
pub enum ProfileCommands {
    /// List profiles (filtered optionally by environment, kind, and variable scope)
    List {
        #[arg(long, value_name = "ENV")]
        env: Option<String>,
        #[arg(long, value_name = "KIND")]
        kind: Option<String>,
        #[arg(long, value_name = "SCOPE")]
        scope: Option<String>,
    },
    /// Fetch a single masked profile by environment, kind, and name
    Get {
        #[arg(long, default_value = "default", value_name = "ENV")]
        env: String,
        #[arg(long, value_name = "KIND")]
        kind: String,
        #[arg(long, value_name = "SCOPE")]
        scope: Option<String>,
        name: String,
    },
    /// Create a new profile from a YAML/JSON definition file or CLI flags (for variables)
    Create {
        #[arg(long, default_value = "default", value_name = "ENV")]
        env: String,
        #[arg(long, value_name = "KIND")]
        kind: String,
        name: String,
        #[arg(short, long, value_name = "FILE")]
        file: Option<PathBuf>,
        #[arg(long, default_value = "*", value_name = "SCOPE")]
        scope: String,
        #[arg(long = "type", default_value = "string", value_name = "TYPE")]
        var_type: String,
        #[arg(long, value_name = "VALUE")]
        value: Option<String>,
        #[arg(long, default_value_t = false)]
        secret: bool,
        #[arg(long, value_name = "TEXT")]
        description: Option<String>,
    },
    /// Update an existing profile from a YAML/JSON definition file or CLI flags (for variables)
    Update {
        #[arg(long, default_value = "default", value_name = "ENV")]
        env: String,
        #[arg(long, value_name = "KIND")]
        kind: String,
        name: String,
        #[arg(short, long, value_name = "FILE")]
        file: Option<PathBuf>,
        #[arg(long, default_value = "*", value_name = "SCOPE")]
        scope: String,
        #[arg(long = "type", default_value = "string", value_name = "TYPE")]
        var_type: String,
        #[arg(long, value_name = "VALUE")]
        value: Option<String>,
        #[arg(long, default_value_t = false)]
        secret: bool,
        #[arg(long, value_name = "TEXT")]
        description: Option<String>,
    },
    /// Delete a profile (fails with conflict if referenced unless --force is passed)
    Delete {
        #[arg(long, default_value = "default", value_name = "ENV")]
        env: String,
        #[arg(long, value_name = "KIND")]
        kind: String,
        #[arg(long, value_name = "SCOPE")]
        scope: Option<String>,
        name: String,
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    /// Validate TLS/mTLS certificates, private key match, and X.509 expiry metadata
    ValidateTls {
        #[arg(short, long, value_name = "FILE")]
        file: Option<PathBuf>,
        #[arg(long, value_name = "PATH")]
        ca_cert: Option<String>,
        #[arg(long, value_name = "PATH")]
        client_cert: Option<String>,
        #[arg(long, value_name = "PATH")]
        client_key: Option<String>,
        #[arg(long, value_name = "HOST")]
        domain_name: Option<String>,
        #[arg(long, default_value_t = false)]
        insecure_skip_verify: bool,
    },
}

/// Manage persistent test cases, versions, and batch import/export
#[derive(Subcommand, Debug)]
pub enum TestcaseCommands {
    /// List managed test cases
    List {
        #[arg(long)]
        namespace_prefix: Option<String>,
        #[arg(long)]
        tag: Option<String>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        story_ref: Option<String>,
        #[arg(long)]
        owner: Option<String>,
        #[arg(long)]
        env: Option<String>,
        #[arg(long)]
        search: Option<String>,
    },
    /// Fetch a single managed test case by id
    Get { id: String },
    /// Create a managed test case from a YAML plan file
    Create {
        #[arg(short, long, value_name = "FILE")]
        file: PathBuf,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        description: Option<String>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        env: Option<String>,
        #[arg(long = "tag")]
        tags: Vec<String>,
        #[arg(long)]
        owner: Option<String>,
        #[arg(long)]
        story_ref: Option<String>,
    },
    /// Update an existing managed test case (creates a new immutable version)
    Update {
        id: String,
        #[arg(short, long, value_name = "FILE")]
        file: Option<PathBuf>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        env: Option<String>,
        #[arg(long = "tag")]
        tags: Vec<String>,
        #[arg(long)]
        story_ref: Option<String>,
        #[arg(long)]
        change_note: Option<String>,
    },
    /// Delete a managed test case
    Delete {
        id: String,
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    /// List immutable versions for a test case
    Versions { id: String },
    /// Run a managed test case on-demand
    Run {
        id: String,
        #[arg(long)]
        version: Option<u32>,
        #[arg(long)]
        env: Option<String>,
        #[arg(long, default_value_t = false)]
        wait: bool,
    },
    /// List run history linked to a test case
    History { id: String },
    /// Verify acceptance-criteria pass/fail across a story_ref or tag
    Verify {
        #[arg(long)]
        story_ref: Option<String>,
        #[arg(long)]
        tag: Option<String>,
    },
    /// Import YAML test plans recursively from a folder into managed test cases
    Import {
        dir: PathBuf,
        #[arg(long = "tag")]
        tags: Vec<String>,
        #[arg(long)]
        env: Option<String>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        owner: Option<String>,
        #[arg(long)]
        story_ref: Option<String>,
        #[arg(long, default_value_t = false)]
        upsert: bool,
    },
    /// Export managed test case YAMLs into a directory tree
    Export {
        dir: PathBuf,
        #[arg(long)]
        tag: Option<String>,
    },
}

/// Manage named test suites and suite runs
#[derive(Subcommand, Debug)]
pub enum SuiteCommands {
    /// List configured suites
    List,
    /// Create a suite targeting test case IDs and/or tags
    Create {
        #[arg(long)]
        name: String,
        #[arg(long = "tc")]
        test_case_ids: Vec<String>,
        #[arg(long = "tag")]
        tag_filter: Vec<String>,
        #[arg(long)]
        env: Option<String>,
        #[arg(long)]
        concurrency: Option<u32>,
        #[arg(long, default_value_t = false)]
        fail_fast: bool,
        #[arg(long)]
        description: Option<String>,
    },
    /// Fetch a suite by id
    Get { id: String },
    /// Delete a suite
    Delete {
        id: String,
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    /// Execute a suite
    Run {
        id: String,
        #[arg(long)]
        env: Option<String>,
        #[arg(long, default_value_t = false)]
        wait: bool,
    },
    /// List suite runs
    Runs {
        #[arg(long)]
        suite_id: Option<String>,
    },
}

/// Manage cron and one-time execution schedules
#[derive(Subcommand, Debug)]
pub enum ScheduleCommands {
    /// List configured schedules
    List,
    /// Create a cron or one-time schedule targeting a test case or suite
    Create {
        #[arg(long)]
        name: String,
        #[arg(long)]
        test_case_id: Option<String>,
        #[arg(long)]
        suite_id: Option<String>,
        #[arg(long)]
        cron: Option<String>,
        #[arg(long)]
        run_at: Option<String>,
        #[arg(long, default_value = "UTC")]
        timezone: String,
        #[arg(long)]
        env: Option<String>,
        #[arg(long, default_value_t = false)]
        disabled: bool,
    },
    /// Fetch a schedule by id
    Get { id: String },
    /// Update an existing schedule's name, target, cadence, timezone, env, or enabled state
    Update {
        id: String,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        test_case_id: Option<String>,
        #[arg(long)]
        suite_id: Option<String>,
        #[arg(long)]
        cron: Option<String>,
        #[arg(long)]
        run_at: Option<String>,
        #[arg(long)]
        timezone: Option<String>,
        #[arg(long)]
        env: Option<String>,
        #[arg(long)]
        enabled: Option<bool>,
    },
    /// Pause an enabled schedule
    Pause { id: String },
    /// Resume a paused schedule
    Resume { id: String },
    /// Delete a schedule
    Delete { id: String },
    /// Show execution trigger history for a schedule
    History { id: String },
}
