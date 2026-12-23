import type {
  AiProviderSettingsView,
  AiProviderTestResult,
  AuthProfileView,
  BatchReplayRequest,
  BatchReplayResponse,
  ClusterTopologyResponse,
  CompareRequestPayload,
  ConcurrencySettings,
  ConnectionProfileView,
  DataSourceInspectResponse,
  DataSourceItem,
  DataSourceListResponse,
  EnvironmentSummary,
  LiveStatsInterval,
  ProfileKind,
  ReplayRequest,
  ReplayRunResponse,
  RunComparisonReport,
  RunDetail,
  RunShardRecord,
  RunSummary,
  ScheduleExecutionRecord,
  ScheduleKind,
  ScheduleRecord,
  ScheduleTarget,
  StepResult,
  StoragePoolSettings,
  SuiteRecord,
  SuiteRunRecord,
  SystemMetricSnapshot,
  SystemStatus,
  TestCaseRecord,
  TestCaseStatus,
  TestCaseVersion,
  TlsProfileView,
  TlsValidationResult,
  UpdateAiProviderSettingsRequest,
  UpdateConcurrencySettingsRequest,
  UpdateFlightLimitsRequest,
  UpdateStoragePoolSettingsRequest,
  FlightLimitsSettings,
} from './types';

export class ApiError extends Error {
  status: number;
  code?: string;
  referencingConnections?: string[];

  constructor(
    status: number,
    message: string,
    code?: string,
    referencingConnections?: string[],
  ) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
    this.referencingConnections = referencingConnections;
  }
}

async function fetchJson<T>(url: string, init?: RequestInit): Promise<T> {
  const response = await fetch(url, init);
  if (!response.ok) {
    const text = await response.text().catch(() => '');
    throw new ApiError(
      response.status,
      text || `Request failed with status ${response.status}`,
    );
  }
  return (await response.json()) as T;
}

export function fetchSystemStatus(signal?: AbortSignal): Promise<SystemStatus> {
  return fetchJson<SystemStatus>('/api/status', { signal });
}

export function fetchMetricsHistory(
  signal?: AbortSignal,
): Promise<SystemMetricSnapshot[]> {
  return fetchJson<SystemMetricSnapshot[]>('/api/v1/system/metrics/history', {
    signal,
  });
}

export function fetchRunIds(signal?: AbortSignal): Promise<string[]> {
  return fetchJson<string[]>('/api/v1/tests/runs', { signal });
}

export function fetchRun(runId: string, signal?: AbortSignal): Promise<RunDetail> {
  return fetchJson<RunDetail>(
    `/api/v1/tests/runs/${encodeURIComponent(runId)}`,
    { signal },
  );
}

export async function fetchAllRuns(signal?: AbortSignal): Promise<RunDetail[]> {
  const runIds = await fetchRunIds(signal);
  if (runIds.length === 0) {
    return [];
  }

  const results: RunDetail[] = [];
  const batchSize = 10;

  for (let i = 0; i < runIds.length; i += batchSize) {
    if (signal?.aborted) {
      throw new DOMException('Aborted', 'AbortError');
    }
    const batch = runIds.slice(i, i + batchSize);
    const settled = await Promise.allSettled(
      batch.map((id) => fetchRun(id, signal)),
    );
    for (const entry of settled) {
      if (entry.status === 'fulfilled') {
        results.push(entry.value);
      }
    }
  }

  results.sort((a, b) => {
    const timeA = a.plan?.metadata?.submitted_at ?? a.started_at ?? '';
    const timeB = b.plan?.metadata?.submitted_at ?? b.started_at ?? '';
    return timeB.localeCompare(timeA);
  });

  return results;
}

export function fetchRunSummary(
  runId: string,
  signal?: AbortSignal,
  opts?: { live?: boolean; interval?: LiveStatsInterval },
): Promise<RunSummary> {
  const params = new URLSearchParams();
  if (opts?.live) {
    params.set('live', 'true');
  }
  if (opts?.interval) {
    params.set('interval', opts.interval);
  }
  const qs = params.toString();
  const suffix = qs ? `?${qs}` : '';
  return fetchJson<RunSummary>(
    `/api/v1/tests/runs/${encodeURIComponent(runId)}/summary${suffix}`,
    { signal },
  );
}

export function buildRunStreamUrl(
  runId: string,
  interval?: LiveStatsInterval,
): string {
  const qs = interval ? `?interval=${encodeURIComponent(interval)}` : '';
  return `/api/v1/tests/runs/${encodeURIComponent(runId)}/stream${qs}`;
}

export function fetchRunResults(
  runId: string,
  signal?: AbortSignal,
): Promise<StepResult[]> {
  return fetchJson<StepResult[]>(
    `/api/v1/tests/runs/${encodeURIComponent(runId)}/results`,
    { signal },
  );
}

export function cancelRun(
  runId: string,
): Promise<{ run_id: string; status: string }> {
  return fetchJson<{ run_id: string; status: string }>(
    `/api/v1/tests/runs/${encodeURIComponent(runId)}`,
    { method: 'DELETE' },
  );
}

async function parseErrorMessage(response: Response): Promise<string> {
  const text = await response.text().catch(() => '');
  if (!text) return `Request failed with status ${response.status}`;
  try {
    const parsed = JSON.parse(text) as { error?: string; details?: string };
    if (parsed.error && parsed.details) {
      return `${parsed.error}: ${parsed.details}`;
    }
    if (parsed.error) return parsed.error;
  } catch {
    // Fallback to raw text
  }
  return text;
}

export async function replayRun(
  runId: string,
  request?: ReplayRequest,
): Promise<ReplayRunResponse> {
  const response = await fetch(
    `/api/v1/tests/runs/${encodeURIComponent(runId)}/replay`,
    {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(request ?? {}),
    },
  );
  if (!response.ok) {
    throw new ApiError(response.status, await parseErrorMessage(response));
  }
  return (await response.json()) as ReplayRunResponse;
}

export async function batchReplayRuns(
  request: BatchReplayRequest,
): Promise<BatchReplayResponse> {
  const response = await fetch('/api/v1/tests/runs/replay', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(request),
  });
  const text = await response.text().catch(() => '');
  if (text) {
    try {
      const parsed = JSON.parse(text) as Partial<BatchReplayResponse> & {
        error?: string;
        details?: string;
      };
      if (Array.isArray(parsed.results)) {
        return parsed as BatchReplayResponse;
      }
      if (!response.ok) {
        const msg = parsed.details
          ? `${parsed.error ?? 'Batch replay failed'}: ${parsed.details}`
          : parsed.error ?? `Request failed with status ${response.status}`;
        throw new ApiError(response.status, msg);
      }
    } catch (err) {
      if (err instanceof ApiError) throw err;
    }
  }
  if (!response.ok) {
    throw new ApiError(
      response.status,
      text || `Request failed with status ${response.status}`,
    );
  }
  throw new ApiError(response.status, 'Invalid response from batch replay');
}

async function fetchProfileJson<T>(url: string, init?: RequestInit): Promise<T> {
  const response = await fetch(url, init);
  const text = await response.text().catch(() => '');
  if (!response.ok) {
    let message = text || `Request failed with status ${response.status}`;
    let code: string | undefined;
    let refs: string[] | undefined;
    try {
      const parsed = JSON.parse(text) as {
        error?: string;
        code?: string;
        referencing_connections?: string[];
        references?: string[];
      };
      if (parsed.error) message = parsed.error;
      code = parsed.code;
      refs = parsed.referencing_connections ?? parsed.references;
    } catch {
      // keep raw text
    }
    throw new ApiError(response.status, message, code, refs);
  }
  return (text ? JSON.parse(text) : {}) as T;
}

export function fetchEnvironments(signal?: AbortSignal): Promise<EnvironmentSummary[]> {
  return fetchProfileJson<EnvironmentSummary[]>('/api/v1/environments', { signal });
}

export async function deleteEnvironment(env: string): Promise<void> {
  await fetchProfileJson<unknown>(`/api/v1/environments/${encodeURIComponent(env)}`, {
    method: 'DELETE',
  });
}

export function fetchProfiles<
  T = AuthProfileView | TlsProfileView | ConnectionProfileView | import('./types').VariableProfileView,
>(
  env: string,
  kind: ProfileKind,
  signal?: AbortSignal,
  scope?: string,
): Promise<T[]> {
  const qs = scope ? `?scope=${encodeURIComponent(scope)}` : '';
  return fetchProfileJson<T[]>(
    `/api/v1/environments/${encodeURIComponent(env)}/${encodeURIComponent(kind)}${qs}`,
    { signal },
  );
}

export function createProfile<T>(
  env: string,
  kind: ProfileKind,
  payload: Record<string, unknown>,
): Promise<T> {
  return fetchProfileJson<T>(
    `/api/v1/environments/${encodeURIComponent(env)}/${encodeURIComponent(kind)}`,
    {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    },
  );
}

export function updateProfile<T>(
  env: string,
  kind: ProfileKind,
  name: string,
  payload: Record<string, unknown>,
  scope?: string,
): Promise<T> {
  const qs = scope ? `?scope=${encodeURIComponent(scope)}` : '';
  return fetchProfileJson<T>(
    `/api/v1/environments/${encodeURIComponent(env)}/${encodeURIComponent(kind)}/${encodeURIComponent(name)}${qs}`,
    {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    },
  );
}

export function deleteProfile(
  env: string,
  kind: ProfileKind,
  name: string,
  force = false,
  scope?: string,
): Promise<{ deleted: boolean }> {
  const scopeParam = scope ? `&scope=${encodeURIComponent(scope)}` : '';
  return fetchProfileJson<{ deleted: boolean }>(
    `/api/v1/environments/${encodeURIComponent(env)}/${encodeURIComponent(kind)}/${encodeURIComponent(name)}?force=${force}${scopeParam}`,
    { method: 'DELETE' },
  );
}

export async function validateTlsProfile(
  payload: Record<string, unknown>,
): Promise<TlsValidationResult> {
  const response = await fetch('/api/v1/profiles/validate-tls', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  const text = await response.text().catch(() => '');
  if (text) {
    try {
      return JSON.parse(text) as TlsValidationResult;
    } catch {
      // fall through
    }
  }
  return {
    valid: response.ok,
    error: response.ok ? undefined : `TLS validation failed with status ${response.status}`,
  };
}

export function fetchTestCases(
  filters?: {
    search?: string;
    tag?: string;
    status?: TestCaseStatus;
    story_ref?: string;
    env?: string;
  },
  signal?: AbortSignal,
): Promise<TestCaseRecord[]> {
  const params = new URLSearchParams();
  if (filters?.search) params.set('search', filters.search);
  if (filters?.tag) params.set('tag', filters.tag);
  if (filters?.status) params.set('status', filters.status);
  if (filters?.story_ref) params.set('story_ref', filters.story_ref);
  if (filters?.env) params.set('env', filters.env);
  const qs = params.toString();
  return fetchProfileJson<TestCaseRecord[]>(
    `/api/v1/testcases${qs ? `?${qs}` : ''}`,
    { signal },
  );
}

export function createTestCase(payload: {
  yaml_content: string;
  name?: string;
  description?: string;
  status?: TestCaseStatus;
  env?: string;
  tags?: string[];
  owner?: string;
  story_ref?: string;
  change_note?: string;
}): Promise<TestCaseRecord> {
  return fetchProfileJson<TestCaseRecord>('/api/v1/testcases', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
}

export function updateTestCase(
  id: string,
  payload: {
    yaml_content?: string;
    name?: string;
    description?: string;
    status?: TestCaseStatus;
    env?: string;
    tags?: string[];
    owner?: string;
    story_ref?: string;
    change_note?: string;
  },
): Promise<TestCaseRecord> {
  return fetchProfileJson<TestCaseRecord>(
    `/api/v1/testcases/${encodeURIComponent(id)}`,
    {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    },
  );
}

export function deleteTestCase(
  id: string,
  force = false,
): Promise<{ deleted: boolean; id: string }> {
  return fetchProfileJson<{ deleted: boolean; id: string }>(
    `/api/v1/testcases/${encodeURIComponent(id)}?force=${force}`,
    { method: 'DELETE' },
  );
}

export function fetchTestCaseVersions(
  id: string,
  signal?: AbortSignal,
): Promise<TestCaseVersion[]> {
  return fetchProfileJson<TestCaseVersion[]>(
    `/api/v1/testcases/${encodeURIComponent(id)}/versions`,
    { signal },
  );
}

export function runTestCase(
  id: string,
  payload?: { version?: number; env?: string; variables?: Record<string, string>; requests?: Record<string, import('./types').HttpRequestOverride> },
): Promise<{
  run_id: string;
  namespace: string;
  test_case_id: string;
  test_case_version: number;
  status: string;
}> {
  return fetchProfileJson(
    `/api/v1/testcases/${encodeURIComponent(id)}/run`,
    {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload ?? {}),
    },
  );
}

export function fetchSuites(signal?: AbortSignal): Promise<SuiteRecord[]> {
  return fetchProfileJson<SuiteRecord[]>('/api/v1/suites', { signal });
}

export function createSuite(payload: {
  name: string;
  description?: string;
  test_case_ids: string[];
  tag_filter?: string[];
  env?: string;
  concurrency?: number;
  fail_fast?: boolean;
}): Promise<SuiteRecord> {
  return fetchProfileJson<SuiteRecord>('/api/v1/suites', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
}

export function deleteSuite(
  id: string,
  force = false,
): Promise<{ deleted: boolean; id: string }> {
  return fetchProfileJson<{ deleted: boolean; id: string }>(
    `/api/v1/suites/${encodeURIComponent(id)}?force=${force}`,
    { method: 'DELETE' },
  );
}

export function runSuite(
  id: string,
  payload?: { env?: string },
): Promise<SuiteRunRecord> {
  return fetchProfileJson<SuiteRunRecord>(
    `/api/v1/suites/${encodeURIComponent(id)}/run`,
    {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload ?? {}),
    },
  );
}

export function fetchSuiteRuns(
  suiteId?: string,
  signal?: AbortSignal,
): Promise<SuiteRunRecord[]> {
  const qs = suiteId ? `?suite_id=${encodeURIComponent(suiteId)}` : '';
  return fetchProfileJson<SuiteRunRecord[]>(`/api/v1/suite-runs${qs}`, {
    signal,
  });
}

export function fetchSchedules(signal?: AbortSignal): Promise<ScheduleRecord[]> {
  return fetchProfileJson<ScheduleRecord[]>('/api/v1/schedules', { signal });
}

export function createSchedule(payload: {
  name: string;
  target: ScheduleTarget;
  kind: ScheduleKind;
  timezone?: string;
  env_override?: string;
  enabled?: boolean;
}): Promise<ScheduleRecord> {
  return fetchProfileJson<ScheduleRecord>('/api/v1/schedules', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
}

export function updateSchedule(
  id: string,
  payload: {
    name?: string;
    target?: ScheduleTarget;
    kind?: ScheduleKind;
    timezone?: string;
    env_override?: string;
    enabled?: boolean;
  },
): Promise<ScheduleRecord> {
  return fetchProfileJson<ScheduleRecord>(
    `/api/v1/schedules/${encodeURIComponent(id)}`,
    {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    },
  );
}

export function toggleSchedule(
  id: string,
  enabled?: boolean,
): Promise<ScheduleRecord> {
  return fetchProfileJson<ScheduleRecord>(
    `/api/v1/schedules/${encodeURIComponent(id)}/toggle`,
    {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ enabled }),
    },
  );
}

export function deleteSchedule(id: string): Promise<{ deleted: boolean }> {
  return fetchProfileJson<{ deleted: boolean }>(
    `/api/v1/schedules/${encodeURIComponent(id)}`,
    { method: 'DELETE' },
  );
}

export function fetchScheduleHistory(
  id: string,
  signal?: AbortSignal,
): Promise<ScheduleExecutionRecord[]> {
  return fetchProfileJson<ScheduleExecutionRecord[]>(
    `/api/v1/schedules/${encodeURIComponent(id)}/history`,
    { signal },
  );
}

export function fetchClusterTopology(
  signal?: AbortSignal,
): Promise<ClusterTopologyResponse> {
  return fetchJson<ClusterTopologyResponse>('/api/v1/cluster/topology', {
    signal,
  });
}

export function fetchRunShards(
  runId: string,
  signal?: AbortSignal,
): Promise<RunShardRecord[]> {
  return fetchJson<RunShardRecord[]>(
    `/api/v1/tests/runs/${encodeURIComponent(runId)}/shards`,
    { signal },
  );
}

export function fetchDataSources(
  params?: { namespace?: string; tag?: string },
  signal?: AbortSignal,
): Promise<DataSourceListResponse> {
  const qs = new URLSearchParams();
  if (params?.namespace?.trim()) qs.set('namespace', params.namespace.trim());
  if (params?.tag?.trim()) qs.set('tag', params.tag.trim());
  const suffix = qs.toString() ? `?${qs.toString()}` : '';
  return fetchJson<DataSourceListResponse>(`/api/v1/data-sources${suffix}`, {
    signal,
  });
}

export function inspectDataSource(
  idOrName: string,
  sampleRows = 5,
  signal?: AbortSignal,
): Promise<DataSourceInspectResponse> {
  return fetchJson<DataSourceInspectResponse>(
    `/api/v1/data-sources/${encodeURIComponent(idOrName)}?sample_rows=${sampleRows}`,
    { signal },
  );
}

export async function uploadDataSource(input: {
  file: File;
  name: string;
  namespace?: string;
  format?: string;
  tags?: string;
}): Promise<DataSourceItem> {
  const formData = new FormData();
  formData.append('name', input.name);
  if (input.namespace?.trim()) formData.append('namespace', input.namespace.trim());
  if (input.format?.trim()) formData.append('format', input.format.trim());
  if (input.tags?.trim()) formData.append('tags', input.tags.trim());
  formData.append('file', input.file);

  const response = await fetch('/api/v1/data-sources', {
    method: 'POST',
    body: formData,
  });
  if (!response.ok) {
    const text = await response.text().catch(() => '');
    let message = text || `Upload failed with status ${response.status}`;
    let code: string | undefined;
    try {
      const parsed = JSON.parse(text) as { error?: string; code?: string };
      if (parsed.error) message = parsed.error;
      code = parsed.code;
    } catch {
      // Keep raw error text
    }
    throw new ApiError(response.status, message, code);
  }
  return (await response.json()) as DataSourceItem;
}

export async function deleteDataSource(
  idOrName: string,
): Promise<{ deleted: boolean; id: string; name: string }> {
  const response = await fetch(
    `/api/v1/data-sources/${encodeURIComponent(idOrName)}`,
    { method: 'DELETE' },
  );
  if (!response.ok) {
    const text = await response.text().catch(() => '');
    let message = text || `Delete failed with status ${response.status}`;
    let code: string | undefined;
    try {
      const parsed = JSON.parse(text) as { error?: string; code?: string };
      if (parsed.error) message = parsed.error;
      code = parsed.code;
    } catch {
      // Keep raw error text
    }
    throw new ApiError(response.status, message, code);
  }
  return (await response.json()) as { deleted: boolean; id: string; name: string };
}

export function fetchConcurrencySettings(
  signal?: AbortSignal,
): Promise<ConcurrencySettings> {
  return fetchJson<ConcurrencySettings>('/api/v1/admin/settings/concurrency', {
    signal,
  });
}

export async function updateConcurrencySettings(
  payload: UpdateConcurrencySettingsRequest,
): Promise<ConcurrencySettings> {
  const response = await fetch('/api/v1/admin/settings/concurrency', {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  if (!response.ok) {
    return parseErrorAndThrow(response, 'Failed to update concurrency limits');
  }
  return (await response.json()) as ConcurrencySettings;
}

export function fetchStorageSettings(
  signal?: AbortSignal,
): Promise<StoragePoolSettings> {
  return fetchJson<StoragePoolSettings>('/api/v1/admin/settings/storage', {
    signal,
  });
}

export async function updateStorageSettings(
  payload: UpdateStoragePoolSettingsRequest,
): Promise<StoragePoolSettings> {
  const response = await fetch('/api/v1/admin/settings/storage', {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  if (!response.ok) {
    return parseErrorAndThrow(response, 'Failed to update storage pool settings');
  }
  return (await response.json()) as StoragePoolSettings;
}

export function fetchFlightLimits(
  signal?: AbortSignal,
): Promise<FlightLimitsSettings> {
  return fetchJson<FlightLimitsSettings>('/api/v1/admin/settings/flight', {
    signal,
  });
}

export async function updateFlightLimits(
  payload: UpdateFlightLimitsRequest,
): Promise<FlightLimitsSettings> {
  const response = await fetch('/api/v1/admin/settings/flight', {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  if (!response.ok) {
    return parseErrorAndThrow(response, 'Failed to update Arrow Flight limits');
  }
  return (await response.json()) as FlightLimitsSettings;
}

async function parseErrorAndThrow(
  response: Response,
  fallbackPrefix: string,
): Promise<never> {
  const text = await response.text().catch(() => '');
  let message = text || `${fallbackPrefix} (${response.status})`;
  let code: string | undefined;
  try {
    const parsed = JSON.parse(text) as { error?: string; code?: string };
    if (parsed.error) message = parsed.error;
    code = parsed.code;
  } catch {
    // Keep raw text
  }
  throw new ApiError(response.status, message, code);
}

export async function compareResults(
  payload: CompareRequestPayload,
): Promise<RunComparisonReport> {
  const response = await fetch('/api/v1/tests/compare', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  if (!response.ok) {
    return parseErrorAndThrow(response, 'Comparison failed');
  }
  return (await response.json()) as RunComparisonReport;
}

export function fetchAiProviderSettings(
  signal?: AbortSignal,
): Promise<AiProviderSettingsView> {
  return fetchJson<AiProviderSettingsView>('/api/v1/admin/settings/ai-provider', {
    signal,
  });
}

export async function updateAiProviderSettings(
  payload: UpdateAiProviderSettingsRequest,
): Promise<AiProviderSettingsView> {
  const response = await fetch('/api/v1/admin/settings/ai-provider', {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  if (!response.ok) {
    return parseErrorAndThrow(response, 'Failed to save AI provider settings');
  }
  return (await response.json()) as AiProviderSettingsView;
}

export async function testAiProviderSettings(
  payload?: UpdateAiProviderSettingsRequest,
): Promise<AiProviderTestResult> {
  const response = await fetch('/api/v1/admin/settings/ai-provider/test', {
    method: 'POST',
    headers: payload ? { 'Content-Type': 'application/json' } : undefined,
    body: payload ? JSON.stringify(payload) : undefined,
  });
  if (!response.ok) {
    return parseErrorAndThrow(response, 'AI provider test failed');
  }
  return (await response.json()) as AiProviderTestResult;
}
