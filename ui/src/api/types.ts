export type LiveStatsInterval = '1m' | '5m' | '10m';

export interface SystemStatus {
  atlasuri_core: string;
  storage_backend?: string;
  storage_status?: string;
  cluster_mode?: string;
  managers_online?: number;
  workers_online?: number;
  sled_store?: string;
  postgres_store?: string;
  mcp_server: string;
  uptime_seconds: number;
  version?: string;
  live_stats_interval?: LiveStatsInterval;
}

export interface SystemMetricSnapshot {
  timestamp: number;
  cpu_usage: number;
  memory_used: number;
  memory_total: number;
  network_rx: number;
  network_tx: number;
  tasks_created: number;
  tasks_completed: number;
}

export type RunState =
  | 'Submitted'
  | 'Compiling'
  | 'Pending'
  | 'Queued'
  | 'Running'
  | 'Completed'
  | 'Cancelled'
  | { Failed: string };

export interface PlanMetadata {
  submitted_at: string;
  description?: string | null;
  replayed_from_run_id?: string | null;
  test_case_id?: string | null;
  test_case_version?: number | null;
  suite_run_id?: string | null;
  schedule_id?: string | null;
}

export interface ExecutionConfig {
  env?: string;
  connection?: string | null;
  auth_profile?: string | null;
  tls_profile?: string | null;
  virtual_users: number;
  timeout_ms: number;
  run_duration_ms?: number | null;
  ramp_up?: {
    strategy: string;
    duration_ms: number;
    steps?: number | null;
  } | null;
  step_timeout_ms: number;
  mock_strategy: string;
  trace_mode: string;
  fail_on_http_error: boolean;
  strict_variables: boolean;
  grpc?: Record<string, unknown> | null;
  ldap?: Record<string, unknown> | null;
}

export interface ExecutionTask {
  task_id: string;
  step_name: string;
  dependencies: string[];
  step_definition: Record<string, unknown>;
}

export type DataSource = Record<string, unknown>;

export interface ExecutionPlan {
  run_id: string;
  namespace: string;
  config: ExecutionConfig;
  data_sources?: DataSource[];
  initial_variables?: Record<string, string>;
  plan_variables?: Record<string, unknown>;
  tasks?: ExecutionTask[];
  warnings?: { code: string; step: string; message: string }[];
  validation?: Record<string, unknown> | null;
  metadata?: PlanMetadata;
}

export interface ResourceUsageStats {
  avg_cpu_pct: number;
  peak_cpu_pct: number;
  avg_rss_mb: number;
  peak_rss_mb: number;
  net_rx_bytes: number;
  net_tx_bytes: number;
  samples: number;
}

export interface VuStats {
  vu_id: number;
  state: string;
  started_at: string;
  completed_at?: string | null;
  elapsed_ms: number;
  steps_passed: number;
  steps_failed: number;
  avg_latency_ms: number;
}

export interface BusinessRuleResult {
  name: string;
  actual_expr: string;
  actual_value?: number | null;
  threshold?: number | null;
  operator?: string | null;
  passed: boolean;
  error?: string | null;
}

export interface CustomMetricDimensionSummary {
  dimensions: Record<string, string>;
  count: number;
  sum: number;
  avg: number;
  rate?: number | null;
  min: number;
  max: number;
}

export interface CustomMetricSummary {
  name: string;
  is_boolean: boolean;
  count: number;
  sum: number;
  avg: number;
  rate?: number | null;
  min: number;
  max: number;
  by_dimension?: CustomMetricDimensionSummary[];
}

export type PollObservedState = 'value' | 'null' | 'missing' | 'no_response';

export type PollTerminationLimit =
  | 'max_attempts'
  | 'within_timeout'
  | 'max_attempts_and_within_timeout'
  | 'run_deadline'
  | 'cancelled';

export interface PollTimeoutDiagnostic {
  step_name: string;
  failed_assertion: string;
  target_path?: string | null;
  observed_state: PollObservedState;
  last_observed_value?: string | null;
  last_error?: string | null;
  last_status_code?: number | null;
  attempts: number;
  max_attempts: number;
  elapsed_ms: number;
  within_ms: number;
  within: string;
  terminated_by: PollTerminationLimit;
}

export interface FailureDetail {
  step_name: string;
  task_id: string;
  vu_id: number;
  retry_attempt: number;
  reason: string;
  failure_class?: string | null;
  error_kind?: string | null;
  poll_diagnostics?: PollTimeoutDiagnostic | null;
  context_before: Record<string, string>;
  context_after: Record<string, string>;
}

export interface FailureGroup {
  signature: string;
  step_name?: string | null;
  count: number;
  affected_vu_count: number;
  sample_vu_ids?: number[];
  first_seen?: string | null;
  last_seen?: string | null;
  sample_message?: string | null;
}

export interface DataFeedProgress {
  source_name: string;
  rows_used: number;
  rows_total?: number | null;
  rows_remaining?: number | null;
  percent_complete?: number | null;
  exhausted: boolean;
}

export interface DurationProgress {
  elapsed_ms: number;
  target_duration_ms: number;
  ramp_up_ms: number;
  steady_state_ms: number;
  remaining_ms: number;
  percent_complete: number;
}

export interface VuProgress {
  total: number;
  pending: number;
  active: number;
  completed: number;
  failed: number;
  stopped: number;
  cancelled: number;
  skipped_cb?: number;
  aborted_cb?: number;
}

export interface CircuitBreakerThresholdConfig {
  window_ms: number;
  min_samples: number;
  failure_rate_threshold: number;
  consecutive_failures?: number | null;
}

export interface CircuitBreakerTripInfo {
  tripped: boolean;
  tripped_at?: string | null;
  reason?: string | null;
  tripped_vu_id?: number | null;
  threshold_config?: CircuitBreakerThresholdConfig | null;
  skipped_vu_count: number;
  aborted_vu_count: number;
}

export interface RunProgress {
  phase: string;
  overall_percent?: number | null;
  eta_ms?: number | null;
  limiting_factor?: string | null;
  duration?: DurationProgress | null;
  data_feeds?: DataFeedProgress[];
  vus: VuProgress;
}

export interface RunSummary {
  total_steps: number;
  passed_steps: number;
  skipped_steps?: number;
  skip_reasons?: Record<string, number>;
  failed_steps: number;
  unrecovered_failures: number;
  error_rate: number;
  min_latency_ms: number;
  avg_latency_ms: number;
  p50_latency_ms: number;
  p95_latency_ms: number;
  p99_latency_ms: number;
  max_latency_ms: number;
  failures: FailureDetail[];
  failure_groups?: FailureGroup[];
  poll_diagnostics?: PollTimeoutDiagnostic[];
  started_at?: string | null;
  completed_at?: string | null;
  elapsed_ms?: number | null;
  throughput_steps_per_sec?: number | null;
  resources?: ResourceUsageStats | null;
  vu_stats?: VuStats[];
  custom_metrics?: CustomMetricSummary[];
  business_rules?: BusinessRuleResult[];
  replayed_from_run_id?: string | null;
  resolved_global_variables?: Record<string, unknown>;
  secret_variable_names?: string[];
  step_traces_truncated?: boolean;
  is_live?: boolean;
  snapshot_at?: string | null;
  live_interval?: LiveStatsInterval | string | null;
  rolling_throughput_steps_per_sec?: number | null;
  progress?: RunProgress | null;
  circuit_breaker?: CircuitBreakerTripInfo | null;
}

export type StepStatus = 'Success' | { Failed: string } | { Skipped: string };

export interface StepRequestTrace {
  protocol: string;
  mocked: boolean;
  method?: string | null;
  target?: string | null;
  headers: Record<string, string>;
  body?: unknown;
}

export interface StepResponseTrace {
  status_code: number;
  headers: Record<string, string>;
  body?: unknown;
}

export type ContextChange =
  | { change: 'added'; value: string }
  | { change: 'modified'; before: string; after: string }
  | { change: 'removed'; before: string };

export interface ValidationResult {
  rule: string;
  passed: boolean;
}

export interface TrackedMetricSample {
  name: string;
  value: number;
  is_boolean: boolean;
  dimensions?: Record<string, string>;
}

export interface StepResult {
  run_id: string;
  vu_id: number;
  iteration?: number;
  task_id: string;
  step_name: string;
  retry_attempt: number;
  status: StepStatus;
  failure_class?: string | null;
  error_kind?: string | null;
  poll_diagnostics?: PollTimeoutDiagnostic | null;
  latency_ms: number;
  executed_at: string;
  request?: StepRequestTrace | null;
  response?: StepResponseTrace | null;
  context_diff: Record<string, ContextChange>;
  validations: ValidationResult[];
  tracked_metric?: TrackedMetricSample | null;
  context_before: Record<string, string>;
  context_after: Record<string, string>;
}

export interface RunDetail {
  run_id: string;
  plan?: ExecutionPlan | null;
  state: RunState | string;
  started_at?: string | null;
  completed_at?: string | null;
  elapsed_ms?: number | null;
  resources?: ResourceUsageStats | null;
  vu_stats?: VuStats[];
  business_rules?: BusinessRuleResult[];
  replayed_from_run_id?: string | null;
  test_case_id?: string | null;
  test_case_version?: number | null;
  suite_run_id?: string | null;
  schedule_id?: string | null;
  replayable?: boolean;
  resolved_global_variables?: Record<string, unknown>;
  secret_variable_names?: string[];
  step_traces_truncated?: boolean;
  progress?: RunProgress | null;
  poll_diagnostics?: PollTimeoutDiagnostic[];
}

export interface ReplayConfigOverrides {
  env?: string;
  virtual_users?: number;
  mock_strategy?: string;
  trace_mode?: string;
  strict_variables?: boolean;
  fail_on_http_error?: boolean;
  timeout_ms?: number;
  step_timeout_ms?: number;
}

export interface HttpRequestOverride {
  endpoint?: string;
  path?: string;
  params?: Record<string, string>;
  remove_params?: string[];
  headers?: Record<string, string>;
  remove_headers?: string[];
  auth_profile?: string;
  clear_auth_profile?: boolean;
  body?: RequestBodyOverride;
  clear_body?: boolean;
}

export type RequestBodyOverride = { format: 'raw'; value: string } | { format: 'json'; value: unknown };

export interface ReplayRequest {
  request_bodies?: Record<string, RequestBodyOverride>;
  requests?: Record<string, HttpRequestOverride>;
  config?: ReplayConfigOverrides;
  variables?: Record<string, string>;
}

export interface ReplayRunResponse {
  run_id: string;
  replayed_from_run_id: string;
  namespace: string;
  status: string;
}

export interface BatchReplayRequest {
  run_ids: string[];
  config?: ReplayConfigOverrides;
  variables?: Record<string, string>;
}

export interface BatchReplayItemResult {
  source_run_id: string;
  status: string;
  run_id?: string | null;
  replayed_from_run_id?: string | null;
  namespace?: string | null;
  error?: string | null;
  code?: string | null;
  http_status: number;
}

export interface BatchReplayResponse {
  total: number;
  succeeded: number;
  failed: number;
  results: BatchReplayItemResult[];
}

export type ProfileKind = 'auth' | 'tls' | 'connections' | 'variables';

export type VariableValueType = 'string' | 'integer' | 'float' | 'bool';

export type VariableValue =
  | { type: 'string'; value: string }
  | { type: 'integer'; value: number }
  | { type: 'float'; value: number }
  | { type: 'bool'; value: boolean };

export interface VariableProfileView {
  name: string;
  env: string;
  version: number;
  updated_at: string;
  has_secret: boolean;
  value: VariableValue;
  scope: string;
  secret: boolean;
  description?: string | null;
}

export interface EnvironmentSummary {
  name: string;
  auth_count: number;
  tls_count: number;
  connection_count: number;
  variable_count?: number;
}

export interface TlsCertMetadata {
  subject?: string | null;
  issuer?: string | null;
  not_after?: string | null;
  expired: boolean;
  cert_count: number;
  client_subject?: string | null;
  client_not_after?: string | null;
  client_expired?: boolean | null;
  warnings?: string[];
}

export interface TlsValidationResult {
  valid: boolean;
  metadata?: TlsCertMetadata;
  error?: string;
}

export type AuthProfileType =
  | 'bearer'
  | 'basic'
  | 'api_key'
  | 'credentials'
  | 'oauth2_client_credentials'
  | 'token_endpoint'
  | 'azure_entra';

export interface AuthProfileView {
  name: string;
  env: string;
  version: number;
  updated_at: string;
  has_secret: boolean;
  type: AuthProfileType;
  token?: string;
  username?: string;
  password?: string;
  key?: string;
  header?: string | null;
  query_param?: string | null;
  prefix?: string | null;
  token_url?: string;
  client_id?: string;
  client_secret?: string;
  scope?: string | null;
  audience?: string | null;
  auth_method?: 'client_secret_basic' | 'client_secret_post' | null;
  refresh_margin_secs?: number | null;
  tls_profile?: string | null;
  retry_on_401?: boolean | null;
  method?: string | null;
  headers?: Record<string, string> | null;
  body?: unknown;
  token_json_path?: string;
  expires_in_json_path?: string | null;
  default_ttl_secs?: number | null;
  token_prefix?: string | null;
  credential?: string;
  tenant_id?: string | null;
  certificate_path?: string | null;
  certificate_password?: string | null;
  token_file_path?: string | null;
}

export interface TlsProfileView {
  name: string;
  env: string;
  version: number;
  updated_at: string;
  has_secret: boolean;
  tls_metadata?: TlsCertMetadata | null;
  ca_cert_path?: string | null;
  ca_cert_pem?: string | null;
  client_cert_path?: string | null;
  client_cert_pem?: string | null;
  client_key_path?: string | null;
  client_key_pem?: string | null;
  domain_name?: string | null;
  insecure_skip_verify?: boolean | null;
  starttls?: boolean | null;
}

export type ConnectionProtocol =
  | 'http'
  | 'grpc'
  | 'postgres'
  | 'ldap'
  | 'kafka'
  | 'eventhub'
  | 'cassandra'
  | 'arrow_flight'
  | 'cosmos'
  | 'solr';

export interface PoolConfig {
  max_connections?: number | null;
  acquire_timeout?: string | null;
  idle_timeout?: string | null;
  max_idle_per_host?: number | null;
  cookie_mode?: 'per_vu' | 'none' | null;
  channels?: number | null;
}

export interface ConnectionProfileView {
  name: string;
  env: string;
  version: number;
  updated_at: string;
  has_secret: boolean;
  protocol: ConnectionProtocol;
  auth_profile?: string | null;
  tls_profile?: string | null;
  pool?: PoolConfig | null;
  base_url?: string | null;
  headers?: Record<string, string> | null;
  timeout?: string | null;
  endpoint?: string | null;
  proto?: string | string[] | null;
  proto_includes?: string[] | null;
  descriptor_set?: string | null;
  metadata?: Record<string, string> | null;
  url?: string | null;
  host?: string | null;
  port?: number | null;
  database?: string | null;
  bind_dn?: string | null;
  base_dn?: string | null;
  brokers?: string[] | null;
  security_protocol?: string;
  sasl?: Record<string, unknown>;
  namespace?: string;
  connection_string?: string;
  azure_entra?: Record<string, unknown>;
  pkcs12_path?: string;
  pkcs12_password?: string;
  topic?: string | null;
  nodes?: string[] | null;
  keyspace?: string | null;
  container?: string | null;
  region?: string | null;
  preferred_regions?: string[] | null;
  endpoints?: string[] | null;
  collection?: string | null;
}

export type TestCaseStatus = 'draft' | 'active' | 'archived';

export interface TestCaseRecord {
  id: string;
  namespace: string;
  name: string;
  description?: string | null;
  yaml_content: string;
  status: TestCaseStatus;
  env?: string | null;
  tags: string[];
  owner?: string | null;
  story_ref?: string | null;
  version: number;
  created_at: string;
  updated_at: string;
  last_run_id?: string | null;
  last_run_state?: string | null;
  last_run_at?: string | null;
}

export interface TestCaseVersion {
  test_case_id: string;
  version: number;
  yaml_content: string;
  status: TestCaseStatus;
  env?: string | null;
  tags: string[];
  description?: string | null;
  change_note?: string | null;
  updated_by?: string | null;
  created_at: string;
}

export interface SuiteRecord {
  id: string;
  name: string;
  description?: string | null;
  test_case_ids: string[];
  tag_filter?: string[] | null;
  env?: string | null;
  concurrency: number;
  fail_fast: boolean;
  owner?: string | null;
  created_at: string;
  updated_at: string;
  last_suite_run_id?: string | null;
  last_suite_run_state?: string | null;
}

export type SuiteRunState = 'running' | 'passed' | 'failed' | 'cancelled';

export interface SuiteRunMember {
  test_case_id: string;
  test_case_version: number;
  namespace: string;
  run_id?: string | null;
  state: string;
  error?: string | null;
  elapsed_ms?: number | null;
}

export interface SuiteRunRecord {
  suite_run_id: string;
  suite_id?: string | null;
  suite_name: string;
  env?: string | null;
  schedule_id?: string | null;
  state: SuiteRunState;
  fail_fast: boolean;
  concurrency: number;
  total: number;
  passed: number;
  failed: number;
  skipped: number;
  members: SuiteRunMember[];
  started_at: string;
  completed_at?: string | null;
}

export type ScheduleTarget =
  | { type: 'test_case'; test_case_id: string }
  | { type: 'suite'; suite_id: string };

export type ScheduleKind =
  | { type: 'once'; run_at: string }
  | { type: 'cron'; expression: string };

export interface ScheduleRecord {
  id: string;
  name: string;
  target: ScheduleTarget;
  kind: ScheduleKind;
  timezone: string;
  env_override?: string | null;
  enabled: boolean;
  next_run_at?: string | null;
  last_run_at?: string | null;
  last_outcome?: string | null;
  last_run_id?: string | null;
  last_suite_run_id?: string | null;
  active_run_id?: string | null;
  created_at: string;
  updated_at: string;
}

export interface ScheduleExecutionRecord {
  exec_id: string;
  schedule_id: string;
  fired_at: string;
  outcome: string;
  run_id?: string | null;
  suite_run_id?: string | null;
  detail?: string | null;
}

export type NodeLiveness = 'online' | 'stale' | 'offline';

export type WorkerAvailabilityState = 'available' | 'busy' | 'saturated' | 'offline';

export interface ClusterSummary {
  managers_online: number;
  managers_total: number;
  workers_online: number;
  workers_total: number;
  total_vu_capacity: number;
  effective_available_vus: number;
  active_vus: number;
  queued_runs: number;
  queued_vus: number;
  active_shards: number;
}

export interface WorkerTopologyItem {
  worker_id: string;
  manager_id: string;
  hostname: string;
  kind: string;
  version: string;
  status: string;
  liveness: NodeLiveness;
  availability_state: WorkerAvailabilityState;
  heartbeat_age_secs: number;
  max_vus: number;
  active_vus: number;
  available_vus: number;
  effective_available_vus: number;
  active_shards: number;
  cpu_pct: number;
  mem_used_mb: number;
  mem_total_mb: number;
  mem_pct: number;
  accepting_work: boolean;
  started_at: string;
  last_heartbeat_at: string;
}

export interface ManagerTopologyItem {
  manager_id: string;
  hostname: string;
  http_addr: string;
  grpc_addr: string;
  mode: string;
  version: string;
  status?: string;
  is_scheduler_leader: boolean;
  liveness: NodeLiveness;
  heartbeat_age_secs: number;
  cpu_pct: number;
  rss_mb: number;
  started_at: string;
  last_heartbeat_at: string;
  workers: WorkerTopologyItem[];
}

export interface ActiveShardItem {
  shard_id: string;
  run_id: string;
  shard_index: number;
  total_shards: number;
  vu_start: number;
  vu_end: number;
  status: string;
  target_worker_id?: string | null;
  worker_id?: string | null;
  manager_id?: string | null;
  lease_expires_at?: string | null;
  error_message?: string | null;
}

export interface ClusterTopologyResponse {
  generated_at: string;
  storage_backend: string;
  summary: ClusterSummary;
  managers: ManagerTopologyItem[];
  unassigned_workers: WorkerTopologyItem[];
  active_shards: ActiveShardItem[];
}

export interface RunShardRecord {
  shard_id: string;
  run_id: string;
  shard_index: number;
  total_shards: number;
  vu_start: number;
  vu_end: number;
  status: string;
  target_worker_id?: string | null;
  worker_id?: string | null;
  manager_id?: string | null;
  lease_expires_at?: string | null;
  error_message?: string | null;
  created_at: string;
  started_at?: string | null;
  completed_at?: string | null;
  updated_at: string;
}

export interface DataSourceItem {
  id: string;
  name: string;
  namespace: string;
  format: string;
  sha256: string;
  row_count: number;
  byte_size: number;
  headers: string[];
  tags: string[];
  index_format?: string;
  index_byte_size?: number;
  created_at: string;
  updated_at: string;
}

export interface DataSourceListResponse {
  data_sources: DataSourceItem[];
  total: number;
}

export interface DataSourceInspectResponse {
  data_source: DataSourceItem;
  headers: string[];
  index_format?: string;
  index_byte_size?: number;
  inferred_schema: Record<string, string>;
  sample_rows: Array<Record<string, unknown>>;
  sampled_count: number;
  capped: boolean;
  notice?: string;
}

export interface ConcurrencySettings {
  max_concurrent_runs: number;
  max_active_vus: number;
  active_runs: number;
  active_vus: number;
  max_concurrent_runs_cap: number;
  max_active_vus_cap: number;
  over_limit: boolean;
  updated_at?: string | null;
  source: string;
}

export interface UpdateConcurrencySettingsRequest {
  max_concurrent_runs?: number;
  max_active_vus?: number;
}

export interface StoragePoolSettings {
  backend: string;
  active_max_connections: number;
  configured_max_connections: number;
  default_max_connections: number;
  max_connections_cap: number;
  restart_required: boolean;
  source: string;
  cli_or_env_override: boolean;
  updated_at?: string | null;
  pool_size: number;
  pool_idle: number;
}

export interface UpdateStoragePoolSettingsRequest {
  db_max_connections: number;
}

export interface FlightLimitsSettings {
  max_bytes: number;
  max_rows?: number | null;
  default_max_bytes: number;
  min_max_bytes: number;
  max_bytes_cap: number;
  max_rows_cap: number;
  source: string;
  updated_at?: string | null;
}

export interface UpdateFlightLimitsRequest {
  max_bytes?: number;
  max_rows?: number;
  clear_max_rows?: boolean;
}

export type ComparisonKind = 'run' | 'test_case' | 'suite';
export type MetricClassification = 'improved' | 'regressed' | 'unchanged' | 'neutral';
export type AiProviderMode = 'disabled' | 'local' | 'external';

export interface ComparisonThresholds {
  p95_regression_pct: number;
  p99_regression_pct: number;
  throughput_regression_pct: number;
  latency_improvement_pct: number;
  throughput_improvement_pct: number;
  error_rate_regression_abs: number;
}

export interface MetricDelta {
  key: string;
  label: string;
  unit?: string | null;
  left?: number | null;
  right?: number | null;
  delta?: number | null;
  percent_change?: number | null;
  classification: MetricClassification;
}

export interface ComparisonTargetMeta {
  kind: ComparisonKind;
  target_id: string;
  label: string;
  resolved_run_id?: string | null;
  test_case_id?: string | null;
  test_case_version?: number | null;
  suite_run_id?: string | null;
  namespace?: string | null;
  env?: string | null;
  state: string;
  is_live?: boolean;
  started_at?: string | null;
  completed_at?: string | null;
}

export interface ConfigDiffEntry {
  field: string;
  left?: string | null;
  right?: string | null;
}

export interface CustomMetricDimensionDiff {
  dimensions: Record<string, string>;
  left_value?: number | null;
  right_value?: number | null;
  delta?: number | null;
  percent_change?: number | null;
}

export interface CustomMetricDiff {
  name: string;
  is_boolean: boolean;
  left_value?: number | null;
  right_value?: number | null;
  delta?: number | null;
  percent_change?: number | null;
  classification: MetricClassification;
  by_dimension?: CustomMetricDimensionDiff[];
}

export interface BusinessRuleDiff {
  name: string;
  left_passed?: boolean | null;
  right_passed?: boolean | null;
  left_actual?: number | null;
  right_actual?: number | null;
  threshold?: number | null;
  operator?: string | null;
  classification: MetricClassification;
}

export interface VuComparisonSummary {
  left_total: number;
  right_total: number;
  left_failed: number;
  right_failed: number;
  left_stopped: number;
  right_stopped: number;
  left_avg_latency_ms?: number | null;
  right_avg_latency_ms?: number | null;
}

export interface SuiteMemberComparison {
  test_case_id: string;
  namespace: string;
  left_version?: number | null;
  right_version?: number | null;
  left_run_id?: string | null;
  right_run_id?: string | null;
  left_state?: string | null;
  right_state?: string | null;
  left_p95_ms?: number | null;
  right_p95_ms?: number | null;
  left_error_rate?: number | null;
  right_error_rate?: number | null;
  status: string;
}

export interface ComparisonInference {
  category: string;
  severity: string;
  title: string;
  detail: string;
  evidence?: string[];
}

export interface AiNarrativeSummary {
  status: string;
  provider_mode: string;
  model?: string | null;
  narrative: string;
  fallback_reason?: string | null;
  latency_ms?: number | null;
}

export interface RunComparisonReport {
  kind: ComparisonKind;
  generated_at: string;
  overall_verdict: string;
  left: ComparisonTargetMeta;
  right: ComparisonTargetMeta;
  thresholds: ComparisonThresholds;
  headline_metrics: MetricDelta[];
  latency_metrics: MetricDelta[];
  resource_metrics: MetricDelta[];
  vu_comparison: VuComparisonSummary;
  config_diffs: ConfigDiffEntry[];
  custom_metrics: CustomMetricDiff[];
  business_rules: BusinessRuleDiff[];
  suite_members?: SuiteMemberComparison[];
  warnings: string[];
  inferences: ComparisonInference[];
  ai_summary: AiNarrativeSummary;
}

export interface CompareRequestPayload {
  kind: ComparisonKind;
  left_id: string;
  right_id: string;
  left_version?: number;
  right_version?: number;
  left_run_id?: string;
  right_run_id?: string;
  include_ai_summary?: boolean;
}

export interface AiProviderSettingsView {
  mode: AiProviderMode;
  endpoint: string;
  model: string;
  has_api_key: boolean;
  api_key_masked?: string | null;
  timeout_ms: number;
  temperature: number;
  max_tokens: number;
  updated_at?: string | null;
  source: string;
}

export interface UpdateAiProviderSettingsRequest {
  mode: AiProviderMode;
  endpoint?: string;
  model?: string;
  api_key?: string;
  clear_api_key?: boolean;
  timeout_ms?: number;
  temperature?: number;
  max_tokens?: number;
}

export interface AiProviderTestResult {
  ok: boolean;
  mode: AiProviderMode;
  endpoint: string;
  model: string;
  latency_ms: number;
  reply_preview?: string | null;
  error?: string | null;
}
