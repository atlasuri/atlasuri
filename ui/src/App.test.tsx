import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { App } from '@/App';
import { TooltipProvider } from '@/components/ui/tooltip';

const mockStatus = {
  atlasuri_core: 'Active',
  storage_backend: 'sqlite',
  storage_status: 'Healthy',
  cluster_mode: 'standalone',
  managers_online: 1,
  workers_online: 1,
  sled_store: 'Green',
  postgres_store: 'Disabled (SQLite)',
  mcp_server: 'Green (:8090)',
  uptime_seconds: 125,
  version: '0.4.0',
};

const mockClusterTopology = {
  generated_at: '2026-12-09T02:00:00Z',
  storage_backend: 'sqlite',
  summary: {
    managers_online: 2,
    managers_total: 2,
    workers_online: 3,
    workers_total: 5,
    total_vu_capacity: 70,
    effective_available_vus: 33,
    active_vus: 17,
    queued_runs: 1,
    queued_vus: 10,
    active_shards: 2,
  },
  managers: [
    {
      manager_id: 'mgr-leader',
      hostname: 'mgr-1.cluster',
      http_addr: 'http://127.0.0.1:8080',
      grpc_addr: 'http://127.0.0.1:50051',
      mode: 'manager_only',
      version: '0.4.4',
      is_scheduler_leader: true,
      liveness: 'online',
      heartbeat_age_secs: 2,
      cpu_pct: 12.5,
      rss_mb: 96.0,
      started_at: '2026-12-09T01:50:00Z',
      last_heartbeat_at: '2026-12-09T01:59:58Z',
      workers: [
        {
          worker_id: 'w-avail',
          manager_id: 'mgr-leader',
          hostname: 'w-avail.cluster',
          kind: 'remote',
          version: '0.4.4',
          status: 'Online',
          liveness: 'online',
          availability_state: 'available',
          heartbeat_age_secs: 1,
          max_vus: 20,
          active_vus: 2,
          available_vus: 18,
          effective_available_vus: 18,
          active_shards: 1,
          cpu_pct: 22.0,
          mem_used_mb: 250.0,
          mem_total_mb: 1000.0,
          mem_pct: 25.0,
          accepting_work: true,
          started_at: '2026-12-09T01:50:00Z',
          last_heartbeat_at: '2026-12-09T01:59:59Z',
        },
        {
          worker_id: 'w-busy',
          manager_id: 'mgr-leader',
          hostname: 'w-busy.cluster',
          kind: 'embedded',
          version: '0.4.4',
          status: 'Online',
          liveness: 'online',
          availability_state: 'busy',
          heartbeat_age_secs: 3,
          max_vus: 20,
          active_vus: 5,
          available_vus: 15,
          effective_available_vus: 4,
          active_shards: 1,
          cpu_pct: 75.0,
          mem_used_mb: 300.0,
          mem_total_mb: 1000.0,
          mem_pct: 30.0,
          accepting_work: true,
          started_at: '2026-12-09T01:50:00Z',
          last_heartbeat_at: '2026-12-09T01:59:57Z',
        },
      ],
    },
    {
      manager_id: 'mgr-standby',
      hostname: 'mgr-2.cluster',
      http_addr: 'http://127.0.0.1:8082',
      grpc_addr: 'http://127.0.0.1:50052',
      mode: 'manager_only',
      version: '0.4.4',
      is_scheduler_leader: false,
      liveness: 'online',
      heartbeat_age_secs: 4,
      cpu_pct: 14.0,
      rss_mb: 88.0,
      started_at: '2026-12-09T01:52:00Z',
      last_heartbeat_at: '2026-12-09T01:59:56Z',
      workers: [
        {
          worker_id: 'w-sat',
          manager_id: 'mgr-standby',
          hostname: 'w-sat.cluster',
          kind: 'remote',
          version: '0.4.4',
          status: 'Saturated',
          liveness: 'online',
          availability_state: 'saturated',
          heartbeat_age_secs: 2,
          max_vus: 20,
          active_vus: 10,
          available_vus: 10,
          effective_available_vus: 0,
          active_shards: 1,
          cpu_pct: 91.0,
          mem_used_mb: 400.0,
          mem_total_mb: 1000.0,
          mem_pct: 40.0,
          accepting_work: false,
          started_at: '2026-12-09T01:52:00Z',
          last_heartbeat_at: '2026-12-09T01:59:58Z',
        },
        {
          worker_id: 'w-off',
          manager_id: 'mgr-standby',
          hostname: 'w-off.cluster',
          kind: 'remote',
          version: '0.4.4',
          status: 'Offline',
          liveness: 'offline',
          availability_state: 'offline',
          heartbeat_age_secs: 45,
          max_vus: 20,
          active_vus: 0,
          available_vus: 20,
          effective_available_vus: 0,
          active_shards: 0,
          cpu_pct: 5.0,
          mem_used_mb: 100.0,
          mem_total_mb: 1000.0,
          mem_pct: 10.0,
          accepting_work: false,
          started_at: '2026-12-09T01:40:00Z',
          last_heartbeat_at: '2026-12-09T01:59:15Z',
        },
      ],
    },
  ],
  unassigned_workers: [
    {
      worker_id: 'w-orphan',
      manager_id: 'mgr-dead',
      hostname: 'w-orphan.cluster',
      kind: 'remote',
      version: '0.4.4',
      status: 'Offline',
      liveness: 'offline',
      availability_state: 'offline',
      heartbeat_age_secs: 60,
      max_vus: 10,
      active_vus: 0,
      available_vus: 10,
      effective_available_vus: 0,
      active_shards: 0,
      cpu_pct: 2.0,
      mem_used_mb: 50.0,
      mem_total_mb: 1000.0,
      mem_pct: 5.0,
      accepting_work: false,
      started_at: '2026-12-09T01:30:00Z',
      last_heartbeat_at: '2026-12-09T01:59:00Z',
    },
  ],
  active_shards: [
    {
      shard_id: 'shard-1111',
      run_id: 'run-active-2222',
      shard_index: 0,
      total_shards: 1,
      vu_start: 0,
      vu_end: 2,
      status: 'Running',
      target_worker_id: 'w-avail',
      worker_id: 'w-avail',
      manager_id: 'mgr-leader',
      lease_expires_at: '2026-12-09T02:00:30Z',
    },
  ],
};

const mockMetrics = [
  {
    timestamp: 1700000000,
    cpu_usage: 15.2,
    memory_used: 256 * 1024 * 1024,
    memory_total: 4096 * 1024 * 1024,
    network_rx: 10240,
    network_tx: 5120,
    tasks_created: 2,
    tasks_completed: 1,
  },
  {
    timestamp: 1700000010,
    cpu_usage: 22.8,
    memory_used: 268 * 1024 * 1024,
    memory_total: 4096 * 1024 * 1024,
    network_rx: 30720,
    network_tx: 15360,
    tasks_created: 2,
    tasks_completed: 2,
  },
];

const mockRuns: Record<string, unknown> = {
  'run-completed-1111': {
    run_id: 'run-completed-1111',
    state: 'Completed',
    replayable: true,
    started_at: '2026-12-04T19:00:00Z',
    completed_at: '2026-12-04T19:00:02Z',
    elapsed_ms: 2000,
    resources: {
      avg_cpu_pct: 12.5,
      peak_cpu_pct: 24.0,
      avg_rss_mb: 48.0,
      peak_rss_mb: 52.3,
      net_rx_bytes: 2048,
      net_tx_bytes: 1024,
      samples: 3,
    },
    plan: {
      run_id: 'run-completed-1111',
      namespace: 'payments/checkout',
      config: {
        virtual_users: 1,
        timeout_ms: 60000,
        step_timeout_ms: 10000,
        mock_strategy: 'required',
        trace_mode: 'full',
        fail_on_http_error: true,
        strict_variables: false,
      },
      data_sources: [],
      tasks: [{ task_id: 't1', step_name: 'charge_card', dependencies: [], step_definition: {} }],
      metadata: { submitted_at: '2026-12-04T19:00:00Z' },
    },
  },
  'run-active-2222': {
    run_id: 'run-active-2222',
    state: 'Running',
    replayable: true,
    started_at: '2026-12-04T19:05:00Z',
    elapsed_ms: 1500,
    plan: {
      run_id: 'run-active-2222',
      namespace: 'auth/login',
      config: {
        virtual_users: 2,
        timeout_ms: 60000,
        step_timeout_ms: 10000,
        mock_strategy: 'auto',
        trace_mode: 'full',
        fail_on_http_error: true,
        strict_variables: true,
      },
      data_sources: [],
      tasks: [],
      metadata: { submitted_at: '2026-12-04T19:05:00Z' },
    },
  },
  'run-legacy-3333': {
    run_id: 'run-legacy-3333',
    state: 'Completed',
    replayable: false,
    started_at: '2026-12-04T18:50:00Z',
    completed_at: '2026-12-04T18:50:01Z',
    elapsed_ms: 1000,
    plan: {
      run_id: 'run-legacy-3333',
      namespace: 'legacy/smoke',
      config: {
        virtual_users: 1,
        timeout_ms: 60000,
        step_timeout_ms: 10000,
        mock_strategy: 'required',
        trace_mode: 'full',
        fail_on_http_error: true,
        strict_variables: false,
      },
      data_sources: [],
      tasks: [],
      metadata: { submitted_at: '2026-12-04T18:50:00Z' },
    },
  },
  'run-replayed-4444': {
    run_id: 'run-replayed-4444',
    state: 'Completed',
    replayable: true,
    replayed_from_run_id: 'run-completed-1111',
    started_at: '2026-12-04T19:10:00Z',
    completed_at: '2026-12-04T19:10:01Z',
    elapsed_ms: 900,
    plan: {
      run_id: 'run-replayed-4444',
      namespace: 'payments/checkout',
      config: {
        virtual_users: 1,
        timeout_ms: 60000,
        step_timeout_ms: 10000,
        mock_strategy: 'required',
        trace_mode: 'full',
        fail_on_http_error: true,
        strict_variables: false,
      },
      data_sources: [],
      tasks: [{ task_id: 't1', step_name: 'charge_card', dependencies: [], step_definition: {} }],
      metadata: {
        submitted_at: '2026-12-04T19:10:00Z',
        replayed_from_run_id: 'run-completed-1111',
      },
    },
  },
  'run-failed-7777': {
    run_id: 'run-failed-7777',
    state: { Failed: 'Step 2 timed out' },
    replayable: true,
    started_at: '2026-12-04T19:12:00Z',
    completed_at: '2026-12-04T19:12:02Z',
    elapsed_ms: 2000,
    vu_stats: [
      {
        vu_id: 0,
        state: 'Failed',
        started_at: '2026-12-04T19:12:00Z',
        completed_at: '2026-12-04T19:12:02Z',
        elapsed_ms: 2000,
        steps_passed: 2,
        steps_failed: 2,
        avg_latency_ms: 25,
      },
    ],
    plan: {
      run_id: 'run-failed-7777',
      namespace: 'orders/timeout',
      config: {
        virtual_users: 1,
        timeout_ms: 60000,
        step_timeout_ms: 10000,
        mock_strategy: 'required',
        trace_mode: 'full',
        fail_on_http_error: true,
        strict_variables: false,
      },
      data_sources: [],
      tasks: [],
      metadata: { submitted_at: '2026-12-04T19:12:00Z' },
    },
  },
};

const mockSummaryCompleted = {
  total_steps: 1,
  passed_steps: 1,
  failed_steps: 0,
  unrecovered_failures: 0,
  error_rate: 0,
  min_latency_ms: 18,
  avg_latency_ms: 18,
  p50_latency_ms: 18,
  p95_latency_ms: 18,
  p99_latency_ms: 18,
  max_latency_ms: 18,
  failures: [],
  started_at: '2026-12-04T19:00:00Z',
  completed_at: '2026-12-04T19:00:02Z',
  elapsed_ms: 2000,
  throughput_steps_per_sec: 0.5,
  resources: (mockRuns['run-completed-1111'] as { resources: unknown }).resources,
  vu_stats: [
    {
      vu_id: 0,
      state: 'Completed',
      started_at: '2026-12-04T19:00:00Z',
      completed_at: '2026-12-04T19:00:02Z',
      elapsed_ms: 2000,
      steps_passed: 1,
      steps_failed: 0,
      avg_latency_ms: 18,
    },
  ],
  custom_metrics: [
    {
      name: 'approval_rate',
      is_boolean: true,
      count: 1,
      sum: 1,
      avg: 1,
      rate: 1,
      min: 1,
      max: 1,
      by_dimension: [
        {
          dimensions: { payment_method: 'card' },
          count: 1,
          sum: 1,
          avg: 1,
          rate: 1,
          min: 1,
          max: 1,
        },
      ],
    },
  ],
  business_rules: [
    {
      name: 'min_approval',
      actual_expr: '${$metrics.approval_rate}',
      actual_value: 1,
      threshold: 0.9,
      operator: '>=',
      passed: true,
    },
  ],
};

const mockResultsCompleted = [
  {
    run_id: 'run-completed-1111',
    vu_id: 0,
    iteration: 0,
    task_id: 't1',
    step_name: 'charge_card',
    retry_attempt: 1,
    status: 'Success',
    latency_ms: 18,
    executed_at: '2026-12-04T19:00:01Z',
    request: {
      protocol: 'https',
      mocked: true,
      method: 'POST',
      target: '/api/charge',
      headers: { 'X-Trace': 't-1' },
      body: { amount: 120 },
    },
    response: {
      status_code: 200,
      headers: { 'Content-Type': 'application/json' },
      body: { status: 'approved' },
    },
    context_diff: {
      tx_id: { change: 'added', value: 'tx_99' },
    },
    validations: [{ rule: 'response.status == 200', passed: true }],
    context_before: { seed_user: 'alice' },
    context_after: { seed_user: 'alice', tx_id: 'tx_99' },
  },
];

function jsonResponse(data: unknown, status = 200) {
  return Promise.resolve(
    new Response(JSON.stringify(data), {
      status,
      headers: { 'Content-Type': 'application/json' },
    }),
  );
}

describe('Atlasuri Admin UI App', () => {
  let fetchMock: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    window.localStorage.clear();
    window.history.replaceState(null, '', '/');
    fetchMock = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url === '/api/status') return jsonResponse(mockStatus);
      if (url === '/api/v1/admin/settings/concurrency') {
        return jsonResponse({
          max_concurrent_runs: 10,
          max_active_vus: 500,
          active_runs: 1,
          active_vus: 2,
          max_concurrent_runs_cap: 10000,
          max_active_vus_cap: 100000,
          over_limit: false,
          source: 'default',
        });
      }
      if (url === '/api/v1/admin/settings/storage') {
        return jsonResponse({
          backend: 'SQLite',
          active_max_connections: 8,
          configured_max_connections: 8,
          default_max_connections: 8,
          max_connections_cap: 1000,
          restart_required: false,
          source: 'default',
          cli_or_env_override: false,
          pool_size: 1,
          pool_idle: 1,
        });
      }
      if (url === '/api/v1/admin/settings/flight') {
        return jsonResponse({
          max_bytes: 10 * 1024 * 1024,
          max_rows: null,
          default_max_bytes: 10 * 1024 * 1024,
          min_max_bytes: 1024,
          max_bytes_cap: 1024 * 1024 * 1024,
          max_rows_cap: 10000000,
          source: 'default',
          updated_at: null,
        });
      }
      if (url === '/api/v1/system/metrics/history') return jsonResponse(mockMetrics);
      if (url === '/api/v1/cluster/topology') return jsonResponse(mockClusterTopology);
      if (url === '/api/v1/environments') {
        return jsonResponse([
          { name: 'default', auth_count: 1, tls_count: 1, connection_count: 1 },
          { name: 'dev', auth_count: 1, tls_count: 0, connection_count: 1 },
        ]);
      }
      if (url === '/api/v1/tests/runs') {
        return jsonResponse([
          'run-completed-1111',
          'run-active-2222',
          'run-legacy-3333',
          'run-replayed-4444',
          'run-failed-7777',
        ]);
      }
      if (url === '/api/v1/tests/runs/run-completed-1111' && (!init || init.method !== 'DELETE')) {
        return jsonResponse(mockRuns['run-completed-1111']);
      }
      if (url === '/api/v1/tests/runs/run-active-2222' && (!init || init.method !== 'DELETE')) {
        return jsonResponse(mockRuns['run-active-2222']);
      }
      if (url === '/api/v1/tests/runs/run-legacy-3333') {
        return jsonResponse(mockRuns['run-legacy-3333']);
      }
      if (url === '/api/v1/tests/runs/run-replayed-4444') {
        return jsonResponse(mockRuns['run-replayed-4444']);
      }
      if (url === '/api/v1/tests/runs/run-failed-7777') {
        return jsonResponse(mockRuns['run-failed-7777']);
      }
      if (url === '/api/v1/tests/runs/run-completed-1111/replay' && init?.method === 'POST') {
        return jsonResponse(
          {
            run_id: 'run-new-replay-5555',
            replayed_from_run_id: 'run-completed-1111',
            namespace: 'payments/checkout',
            status: 'Submitted',
          },
          202,
        );
      }
      if (url === '/api/v1/tests/runs/replay' && init?.method === 'POST') {
        return jsonResponse(
          {
            total: 2,
            succeeded: 1,
            failed: 1,
            results: [
              {
                source_run_id: 'run-completed-1111',
                status: 'Submitted',
                run_id: 'run-batch-6666',
                replayed_from_run_id: 'run-completed-1111',
                namespace: 'payments/checkout',
                http_status: 202,
              },
              {
                source_run_id: 'run-legacy-3333',
                status: 'Failed',
                error: 'Legacy run has no persisted YAML script and cannot be replayed',
                code: 'missing_persisted_yaml',
                http_status: 422,
              },
            ],
          },
          207,
        );
      }
      if (url === '/api/v1/tests/runs/run-active-2222' && init?.method === 'DELETE') {
        return jsonResponse({ run_id: 'run-active-2222', status: 'Cancelled' });
      }
      if (url === '/api/v1/tests/runs/run-completed-1111/summary') {
        return jsonResponse(mockSummaryCompleted);
      }
      if (url === '/api/v1/tests/runs/run-completed-1111/results') {
        return jsonResponse(mockResultsCompleted);
      }
      if (url === '/api/v1/tests/runs/run-replayed-4444/summary') {
        return jsonResponse({
          ...mockSummaryCompleted,
          replayed_from_run_id: 'run-completed-1111',
        });
      }
      if (url === '/api/v1/tests/runs/run-replayed-4444/results') {
        return jsonResponse(mockResultsCompleted);
      }
      if (
        url.startsWith('/api/v1/tests/runs/run-active-2222/summary') ||
        url === '/api/v1/tests/runs/run-legacy-3333/summary' ||
        url === '/api/v1/tests/runs/run-failed-7777/summary'
      ) {
        return jsonResponse({ ...mockSummaryCompleted, vu_stats: [], custom_metrics: [], business_rules: [] });
      }
      if (
        url === '/api/v1/tests/runs/run-active-2222/results' ||
        url === '/api/v1/tests/runs/run-legacy-3333/results' ||
        url === '/api/v1/tests/runs/run-failed-7777/results' ||
        url.endsWith('/shards')
      ) {
        return jsonResponse([]);
      }
      return jsonResponse({ error: 'not found' }, 404);
    });
    vi.stubGlobal('fetch', fetchMock);
  });

  function renderApp() {
    return render(
      <TooltipProvider>
        <App />
      </TooltipProvider>,
    );
  }

  it('renders System Health cards, version, sidebar collapse, metrics, and recent runs on Dashboard', async () => {
    const user = userEvent.setup();
    renderApp();

    expect(await screen.findByText('Green (:8090)')).toBeInTheDocument();
    expect(document.querySelector('#card-atlasuri')).toBeInTheDocument();
    expect(document.querySelector('#card-storage')).toBeInTheDocument();
    expect(document.querySelector('#card-cluster')).toBeInTheDocument();
    expect(document.querySelector('#card-mcp')).toBeInTheDocument();
    expect(screen.getByText('SQLite')).toBeInTheDocument();
    expect(screen.getByText('1 Mgr · 1 Wkr')).toBeInTheDocument();
    expect(screen.getByText('2m 5s')).toBeInTheDocument();
    expect(screen.getByText('CPU Consumption (%)')).toBeInTheDocument();
    expect((await screen.findAllByText('payments/checkout')).length).toBeGreaterThan(0);

    // Version badge appears in bottom-left menu and sidebar collapses to icon-only mode
    expect(screen.getByTestId('atlasuri-version')).toHaveTextContent('v0.4.0');
    const aside = document.querySelector('aside') as HTMLElement;
    expect(aside).toHaveAttribute('data-collapsed', 'false');
    const collapseBtn = screen.getByRole('button', { name: 'Collapse sidebar' });
    const headerRow = collapseBtn.parentElement as HTMLElement;
    await user.click(collapseBtn);
    expect(aside).toHaveAttribute('data-collapsed', 'true');
    expect(screen.getByTestId('atlasuri-version')).toHaveTextContent('v0.4.0');
    const expandBtn = screen.getByRole('button', { name: 'Expand sidebar' });
    expect(expandBtn.parentElement).toBe(headerRow);
    await user.click(expandBtn);
    expect(aside).toHaveAttribute('data-collapsed', 'false');

    // Failed run displays gradient status pill with step success percentage
    const failedPill = screen.getByTestId('failed-status-pill');
    expect(failedPill).toHaveTextContent('Failed · 50%');
    expect(failedPill.getAttribute('style')).toContain('linear-gradient');
    expect(failedPill).toHaveClass('rounded-[4px]');

    // Theme toggling syncs data-theme attribute on documentElement (#39)
    expect(document.documentElement).toHaveAttribute('data-theme', 'dark');
    await user.click(screen.getByRole('button', { name: 'Settings' }));
    await user.selectOptions(screen.getByRole('combobox', { name: 'Theme' }), 'light');
    await user.selectOptions(screen.getByRole('combobox', { name: 'Text size' }), '115');
    expect(document.documentElement.style.getPropertyValue('--ui-font-scale')).toBe('1.15');

    expect(document.documentElement).toHaveAttribute('data-theme', 'light');
    await user.click(screen.getByRole('button', { name: 'Reset to Defaults' }));
    expect(document.documentElement).toHaveAttribute('data-theme', 'dark');
  });

  it('shows degraded connection banner when /api/status fails', async () => {
    fetchMock.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url === '/api/status') {
        return Promise.reject(new Error('Network offline'));
      }
      if (url === '/api/v1/system/metrics/history') return jsonResponse([]);
      if (url === '/api/v1/tests/runs') return jsonResponse([]);
      return jsonResponse({}, 404);
    });

    renderApp();

    expect(await screen.findByText('Backend Connection Degraded')).toBeInTheDocument();
    expect(screen.getByText(/Network offline/)).toBeInTheDocument();
  });

  it('navigates to Test Runs, inspects run telemetry, rules, YAML, and cancels active run', async () => {
    const user = userEvent.setup();
    renderApp();

    await screen.findAllByText('payments/checkout');
    await user.click(screen.getByRole('button', { name: 'Test Runs' }));

    expect(document.querySelector('#runs')).toBeInTheDocument();

    // No redundant Inspect button in rows; clicking the row opens the detail view
    expect(screen.queryByRole('button', { name: 'Inspect' })).not.toBeInTheDocument();
    const runsBody = document.querySelector('#runs-table-body') as HTMLElement;
    const completedRow = within(runsBody).getAllByText('payments/checkout')[1];
    await user.click(completedRow);

    expect(await screen.findByText('Run run-comp')).toBeInTheDocument();
    expect(document.querySelector('#run-duration-card')).toBeInTheDocument();
    expect(document.querySelector('#run-throughput-card')).toBeInTheDocument();
    expect(document.querySelector('#run-resources-card')).toBeInTheDocument();
    expect(document.querySelector('#initial-inputs-panel')).toBeInTheDocument();

    expect(await screen.findByText('charge_card')).toBeInTheDocument();
    expect(screen.getByText('Context Changes')).toBeInTheDocument();
    expect(screen.getByText(/\+ tx_id = tx_99/)).toBeInTheDocument();
    expect(screen.getByText('Assertions')).toBeInTheDocument();
    expect(screen.getByText('response.status == 200')).toBeInTheDocument();

    // Toggle full context snapshot
    expect(screen.queryByText('Full Context Before')).not.toBeInTheDocument();
    await user.click(screen.getByRole('switch', { name: 'Show Full Context Snapshot' }));
    expect(screen.getByText('Full Context Before')).toBeInTheDocument();
    expect(screen.getByText('Full Context After')).toBeInTheDocument();

    // Switch to Business Rules & Metrics tab
    await user.click(screen.getByRole('tab', { name: /Business Rules & Metrics/ }));
    expect(await screen.findByText('min_approval')).toBeInTheDocument();
    expect(screen.getByText('approval_rate')).toBeInTheDocument();
    expect(screen.getByText('payment_method=card')).toBeInTheDocument();

    // Switch to Test Definition tab and verify YAML rendered via js-yaml
    await user.click(screen.getByRole('tab', { name: 'Test Definition' }));
    const defEl = document.querySelector('#yaml-content');
    expect(defEl?.textContent).toContain('namespace: payments/checkout');

    // Search filter and cancel active run
    const searchRuns = screen.getByLabelText('Search runs');
    expect(searchRuns).toHaveAttribute('id', 'search-runs');
    expect(searchRuns).toHaveAttribute('name', 'search-runs');
    await user.type(searchRuns, 'auth/login');
    expect(within(runsBody).queryByText('payments/checkout')).not.toBeInTheDocument();
    await user.click(within(runsBody).getByText('auth/login'));

    const cancelBtn = await screen.findByRole('button', { name: /Cancel Run/ });
    await user.click(cancelBtn);
    await user.click(screen.getByRole('button', { name: 'Confirm Cancel' }));

    await waitFor(() => {
      expect(fetchMock).toHaveBeenCalledWith(
        '/api/v1/tests/runs/run-active-2222',
        expect.objectContaining({ method: 'DELETE' }),
      );
    });
  });

  it('supports immediate replay, non-bubbling disabled replay, overrides dialog, lineage, and batch replay', async () => {
    const user = userEvent.setup();
    renderApp();

    await screen.findAllByText('payments/checkout');
    await user.click(screen.getByRole('button', { name: 'Test Runs' }));

    const runsBody = document.querySelector('#runs-table-body') as HTMLElement;

    // Legacy run disables replay button and clicking its cell must NOT open RunInspector
    const legacyReplayBtn = document.querySelector('#btn-replay-run-legacy-3333') as HTMLButtonElement;
    expect(legacyReplayBtn).toBeDisabled();
    await user.click(legacyReplayBtn.parentElement as HTMLElement);
    expect(document.querySelector('#run-inspector')).not.toBeInTheDocument();

    // Active row Replay button triggers immediate re-run without opening RunInspector
    const activeReplayBtn = document.querySelector('#btn-replay-run-completed-1111') as HTMLButtonElement;
    expect(activeReplayBtn).toBeEnabled();
    expect(activeReplayBtn).toHaveClass('opacity-70', 'hover:opacity-100', 'bg-transparent');
    expect(activeReplayBtn.closest('tr')).toHaveClass('h-[46px]');
    await user.click(activeReplayBtn);
    await waitFor(() => {
      expect(fetchMock).toHaveBeenCalledWith(
        '/api/v1/tests/runs/run-completed-1111/replay',
        expect.objectContaining({ method: 'POST', body: '{}' }),
      );
    });
    expect(await screen.findByText('run-new-replay-5555')).toBeInTheDocument();
    expect(document.querySelector('#run-inspector')).not.toBeInTheDocument();

    // Click replayed row to open RunInspector and follow lineage link to parent run
    await user.click(within(runsBody).getByText('run-repl...'));
    const parentLink = await screen.findByRole('button', { name: /Replayed from run-comp/ });
    await user.click(parentLink);
    expect(await screen.findByText('Run run-comp')).toBeInTheDocument();

    // Trigger single-run replay with overrides from RunInspector via Replay with overrides
    await user.click(screen.getByRole('button', { name: 'Replay with overrides' }));
    await user.type(screen.getByLabelText('Virtual Users'), '4');
    await user.click(screen.getByRole('button', { name: 'Add Variable' }));
    await user.type(screen.getByLabelText('Variable key'), 'env');
    await user.type(screen.getByLabelText('Variable value'), 'staging');
    await user.click(screen.getByRole('button', { name: 'Start Replay' }));

    await waitFor(() => {
      expect(fetchMock).toHaveBeenCalledWith(
        '/api/v1/tests/runs/run-completed-1111/replay',
        expect.objectContaining({
          method: 'POST',
          body: JSON.stringify({
            config: { virtual_users: 4 },
            variables: { env: 'staging' },
          }),
        }),
      );
    });
    expect(await screen.findByText('run-new-replay-5555')).toBeInTheDocument();

    // Multi-select checkboxes + batch replay with 207 Multi-Status partial failure
    await user.click(screen.getByLabelText('Select run run-completed-1111'));
    await user.click(screen.getByLabelText('Select run run-legacy-3333'));
    await user.click(screen.getByRole('button', { name: /Replay Selected \(2\)/ }));
    await user.click(screen.getByRole('button', { name: 'Replay 2 Runs' }));

    await waitFor(() => {
      expect(fetchMock).toHaveBeenCalledWith(
        '/api/v1/tests/runs/replay',
        expect.objectContaining({ method: 'POST' }),
      );
    });
    const dialog = screen.getByRole('dialog');
    expect(await within(dialog).findByText('Batch Replay Outcome')).toBeInTheDocument();
    expect(
      within(dialog).getByText(/Legacy run has no persisted YAML script and cannot be replayed/),
    ).toBeInTheDocument();
    expect(within(dialog).getByRole('button', { name: /Inspect run-batc/ })).toBeInTheDocument();
  });

  it('omits 0% on Failed status pill when all steps failed', async () => {
    const zeroPctFailedRun = {
      ...(mockRuns['run-failed-7777'] as object),
      run_id: 'run-zero-failed-9999',
      vu_stats: [
        {
          vu_id: 0,
          state: 'Failed',
          started_at: '2026-12-01T10:00:00Z',
          completed_at: '2026-12-01T10:00:01Z',
          elapsed_ms: 1000,
          steps_passed: 0,
          steps_failed: 4,
          avg_latency_ms: 50,
        },
      ],
    };

    fetchMock.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url === '/api/status') return jsonResponse(mockStatus);
      if (url === '/api/v1/system/metrics/history') return jsonResponse([]);
      if (url === '/api/v1/tests/runs') return jsonResponse(['run-zero-failed-9999']);
      if (url === '/api/v1/tests/runs/run-zero-failed-9999') return jsonResponse(zeroPctFailedRun);
      return jsonResponse({});
    });

    renderApp();
    const failedPill = await screen.findByTestId('failed-status-pill');
    expect(failedPill).toHaveTextContent(/^Failed$/);
    expect(failedPill).not.toHaveTextContent('0%');
  });

  it('manages environment profiles, validates TLS, and handles 409 delete conflict', async () => {
    const user = userEvent.setup();

    let authItems = [
      {
        name: 'orders_bearer',
        env: 'default',
        version: 1,
        updated_at: '2026-12-06T12:00:00Z',
        has_secret: true,
        type: 'bearer',
        token: '[REDACTED]',
      },
    ];
    let tlsItems = [
      {
        name: 'internal_mtls',
        env: 'default',
        version: 1,
        updated_at: '2026-12-06T12:00:00Z',
        has_secret: true,
        tls_metadata: {
          subject: 'CN=Atlasuri Test CA',
          not_after: '2027-01-01T00:00:00Z',
          expired: false,
          cert_count: 1,
          client_subject: 'CN=atlasuri-client',
          client_not_after: '2027-01-01T00:00:00Z',
          client_expired: false,
          warnings: [],
        },
      },
    ];
    const connItems = [
      {
        name: 'orders_api',
        env: 'default',
        version: 1,
        updated_at: '2026-12-06T12:00:00Z',
        has_secret: false,
        protocol: 'http',
        base_url: 'https://orders.default.local',
        auth_profile: 'orders_bearer',
        tls_profile: 'internal_mtls',
        pool: { max_connections: 10 },
      },
    ];

    fetchMock.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      const method = init?.method ?? 'GET';
      if (url === '/api/status') return jsonResponse(mockStatus);
      if (url === '/api/v1/admin/settings/concurrency') {
        return jsonResponse({
          max_concurrent_runs: 10,
          max_active_vus: 500,
          active_runs: 1,
          active_vus: 2,
          max_concurrent_runs_cap: 10000,
          max_active_vus_cap: 100000,
          over_limit: false,
          source: 'default',
        });
      }
      if (url === '/api/v1/admin/settings/storage') {
        return jsonResponse({
          backend: 'SQLite',
          active_max_connections: 8,
          configured_max_connections: 8,
          default_max_connections: 8,
          max_connections_cap: 1000,
          restart_required: false,
          source: 'default',
          cli_or_env_override: false,
          pool_size: 1,
          pool_idle: 1,
        });
      }
      if (url === '/api/v1/admin/settings/flight') {
        return jsonResponse({
          max_bytes: 10 * 1024 * 1024,
          max_rows: null,
          default_max_bytes: 10 * 1024 * 1024,
          min_max_bytes: 1024,
          max_bytes_cap: 1024 * 1024 * 1024,
          max_rows_cap: 10000000,
          source: 'default',
          updated_at: null,
        });
      }
      if (url === '/api/v1/system/metrics/history') return jsonResponse(mockMetrics);
      if (url === '/api/v1/cluster/topology') return jsonResponse(mockClusterTopology);
      if (url === '/api/v1/tests/runs') return jsonResponse([]);
      if (url === '/api/v1/environments') {
        return jsonResponse([
          {
            name: 'default',
            auth_count: authItems.length,
            tls_count: tlsItems.length,
            connection_count: connItems.length,
          },
          { name: 'stage', auth_count: 0, tls_count: 0, connection_count: 0 },
        ]);
      }
      if (url === '/api/v1/environments/default/connections') {
        return jsonResponse(connItems);
      }
      if (url === '/api/v1/environments/default/auth' && method === 'GET') {
        return jsonResponse(authItems);
      }
      if (url === '/api/v1/environments/default/tls' && method === 'GET') {
        return jsonResponse(tlsItems);
      }
      if (url === '/api/v1/environments/default/variables' && method === 'GET') {
        return jsonResponse([]);
      }
      if (url === '/api/v1/environments/default/auth/orders_bearer?force=false' && method === 'DELETE') {
        return jsonResponse(
          {
            error: "cannot delete auth profile 'default/orders_bearer': still referenced by default/orders_api",
            code: 'profile_in_use',
            referencing_connections: ['default/orders_api'],
          },
          409,
        );
      }
      if (url === '/api/v1/environments/default/auth/orders_bearer?force=true' && method === 'DELETE') {
        authItems = [];
        return jsonResponse({ deleted: true });
      }
      if (url === '/api/v1/profiles/validate-tls' && method === 'POST') {
        return jsonResponse({
          valid: true,
          metadata: {
            subject: 'CN=Demo Root CA',
            not_after: '2027-06-01T00:00:00Z',
            expired: false,
            cert_count: 1,
            warnings: [],
          },
        });
      }
      if (url === '/api/v1/environments/default/tls' && method === 'POST') {
        tlsItems = [
          ...tlsItems,
          {
            name: 'new_ca',
            env: 'default',
            version: 1,
            updated_at: '2026-12-06T12:05:00Z',
            has_secret: false,
            tls_metadata: {
              subject: 'CN=Demo Root CA',
              not_after: '2027-06-01T00:00:00Z',
              expired: false,
              cert_count: 1,
              client_subject: '',
              client_not_after: '',
              client_expired: false,
              warnings: [],
            },
          },
        ];
        return jsonResponse(tlsItems[1], 201);
      }
      return jsonResponse({});
    });

    renderApp();
    await user.click(screen.getByRole('button', { name: 'Profiles' }));
    expect(await screen.findByText('orders_api')).toBeInTheDocument();

    // Switch to Auth Profiles tab and test 409 Conflict -> Force Delete
    await user.click(screen.getByRole('tab', { name: /Auth Profiles/i }));
    expect(await screen.findByText('orders_bearer')).toBeInTheDocument();
    expect(screen.getByText('[REDACTED]')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Delete auth orders_bearer' }));
    await user.click(screen.getByRole('button', { name: 'Delete' }));
    expect(await screen.findByText(/Profile In Use \(409 Conflict\)/)).toBeInTheDocument();
    expect(screen.getByText(/Referenced by: default\/orders_api/)).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Force Delete' }));
    await waitFor(() => {
      expect(screen.queryByText('orders_bearer')).not.toBeInTheDocument();
    });

    // Switch to TLS Profiles tab, open New TLS Profile, run Validate TLS, and save
    await user.click(screen.getByRole('tab', { name: /TLS Profiles/i }));
    await user.click(screen.getByRole('button', { name: /New TLS Profile/i }));
    await user.type(screen.getByLabelText('TLS profile name'), 'new_ca');
    await user.type(screen.getByLabelText('CA Certificate PEM'), '-----BEGIN CERTIFICATE-----\nDEMO\n-----END CERTIFICATE-----');
    await user.click(screen.getByRole('button', { name: 'Validate TLS' }));
    expect(await screen.findByText('TLS Profile Valid')).toBeInTheDocument();
    expect(screen.getByText('CN=Demo Root CA')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Create' }));
    expect(await screen.findByText('new_ca')).toBeInTheDocument();
  });

  it('manages scoped global variables and renders resolved globals in RunInspector', async () => {
    const user = userEvent.setup();

    let variableItems = [
      {
        name: 'region',
        env: 'default',
        version: 1,
        updated_at: '2026-12-07T10:00:00Z',
        has_secret: false,
        value: { type: 'string', value: 'us-east-1' },
        scope: '*',
        secret: false,
        description: 'Default region',
      },
      {
        name: 'webhook_key',
        env: 'default',
        version: 1,
        updated_at: '2026-12-07T10:00:00Z',
        has_secret: true,
        value: { type: 'string', value: '[REDACTED]' },
        scope: 'payments',
        secret: true,
        description: 'Signing secret',
      },
    ];
    let lastUpdatePayload: Record<string, unknown> | null = null;
    let deletedUrl: string | null = null;

    const runWithGlobals = {
      ...(mockRuns['run-completed-1111'] as object),
      run_id: 'run-globals-3333',
      resolved_global_variables: {
        region: 'us-west-2',
        load_vus: 25,
      },
      secret_variable_names: ['webhook_key'],
    };

    fetchMock.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      const method = init?.method ?? 'GET';
      if (url === '/api/status') return jsonResponse(mockStatus);
      if (url === '/api/v1/admin/settings/concurrency') {
        return jsonResponse({
          max_concurrent_runs: 10,
          max_active_vus: 500,
          active_runs: 1,
          active_vus: 2,
          max_concurrent_runs_cap: 10000,
          max_active_vus_cap: 100000,
          over_limit: false,
          source: 'default',
        });
      }
      if (url === '/api/v1/admin/settings/storage') {
        return jsonResponse({
          backend: 'SQLite',
          active_max_connections: 8,
          configured_max_connections: 8,
          default_max_connections: 8,
          max_connections_cap: 1000,
          restart_required: false,
          source: 'default',
          cli_or_env_override: false,
          pool_size: 1,
          pool_idle: 1,
        });
      }
      if (url === '/api/v1/admin/settings/flight') {
        return jsonResponse({
          max_bytes: 10 * 1024 * 1024,
          max_rows: null,
          default_max_bytes: 10 * 1024 * 1024,
          min_max_bytes: 1024,
          max_bytes_cap: 1024 * 1024 * 1024,
          max_rows_cap: 10000000,
          source: 'default',
          updated_at: null,
        });
      }
      if (url === '/api/v1/system/metrics/history') return jsonResponse(mockMetrics);
      if (url === '/api/v1/cluster/topology') return jsonResponse(mockClusterTopology);
      if (url === '/api/v1/tests/runs') return jsonResponse(['run-globals-3333']);
      if (url === '/api/v1/tests/runs/run-globals-3333') return jsonResponse(runWithGlobals);
      if (url === '/api/v1/tests/runs/run-globals-3333/summary') {
        return jsonResponse({
          total_steps: 1,
          passed_steps: 1,
          failed_steps: 0,
          unrecovered_failures: 0,
          error_rate: 0,
          min_latency_ms: 10,
          avg_latency_ms: 10,
          p50_latency_ms: 10,
          p95_latency_ms: 10,
          p99_latency_ms: 10,
          max_latency_ms: 10,
          failures: [],
          resolved_global_variables: {
            region: 'us-west-2',
            load_vus: 25,
          },
          secret_variable_names: ['webhook_key'],
        });
      }
      if (url === '/api/v1/tests/runs/run-globals-3333/results') return jsonResponse([]);
      if (url === '/api/v1/environments') {
        return jsonResponse([
          {
            name: 'default',
            auth_count: 0,
            tls_count: 0,
            connection_count: 0,
            variable_count: variableItems.length,
          },
        ]);
      }
      if (url === '/api/v1/environments/default/connections') return jsonResponse([]);
      if (url === '/api/v1/environments/default/auth') return jsonResponse([]);
      if (url === '/api/v1/environments/default/tls') return jsonResponse([]);
      if (url === '/api/v1/environments/default/variables' && method === 'GET') {
        return jsonResponse(variableItems);
      }
      if (url === '/api/v1/environments/default/variables' && method === 'POST') {
        const body = JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>;
        const created = {
          name: String(body.name),
          env: 'default',
          version: 1,
          updated_at: '2026-12-07T10:05:00Z',
          has_secret: Boolean(body.secret),
          value: body.value,
          scope: String(body.scope ?? '*'),
          secret: Boolean(body.secret),
          description: body.description ? String(body.description) : undefined,
        };
        variableItems = [...variableItems, created as (typeof variableItems)[number]];
        return jsonResponse(created, 201);
      }
      if (
        url === '/api/v1/environments/default/variables/webhook_key?scope=payments' &&
        method === 'PUT'
      ) {
        lastUpdatePayload = JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>;
        variableItems = variableItems.map((item) =>
          item.name === 'webhook_key'
            ? {
                ...item,
                version: 2,
                description: String(lastUpdatePayload?.description ?? item.description),
              }
            : item,
        );
        return jsonResponse(variableItems[1]);
      }
      if (
        url === '/api/v1/environments/default/variables/region?force=false&scope=*' &&
        method === 'DELETE'
      ) {
        deletedUrl = url;
        variableItems = variableItems.filter((item) => item.name !== 'region');
        return jsonResponse({ deleted: true });
      }
      return jsonResponse({});
    });

    renderApp();

    // Navigate to Test Runs and inspect the run with Resolved Global Variables
    await screen.findAllByText('payments/checkout');
    await user.click(screen.getByRole('button', { name: 'Test Runs' }));
    const runsBody = document.querySelector('#runs-table-body') as HTMLElement;
    await user.click(within(runsBody).getAllByText('payments/checkout')[0]);

    // Verify RunInspector displays Resolved Global Variables card
    expect(await screen.findByText('Resolved Global Variables')).toBeInTheDocument();
    expect(screen.getByText('region=us-west-2')).toBeInTheDocument();
    expect(screen.getByText('load_vus=25')).toBeInTheDocument();
    expect(screen.getByText('webhook_key=[REDACTED]')).toBeInTheDocument();

    // Navigate to Profiles -> Variables tab
    await user.click(screen.getByRole('button', { name: 'Profiles' }));
    await user.click(screen.getByRole('tab', { name: /Variables/i }));
    expect(await screen.findByText('us-east-1')).toBeInTheDocument();
    expect(screen.getByText('payments')).toBeInTheDocument();

    // Filter by 'payments' scope hides '*' item
    await user.click(screen.getByLabelText('Filter variable scope'));
    await user.click(screen.getByRole('option', { name: 'payments' }));
    expect(screen.queryByText('us-east-1')).not.toBeInTheDocument();
    expect(screen.getByText('webhook_key')).toBeInTheDocument();

    // Edit secret variable leaving password blank -> sends [REDACTED] to preserve secret
    await user.click(screen.getByRole('button', { name: 'Edit variable webhook_key (payments)' }));
    const descInput = screen.getByLabelText('Variable description');
    await user.clear(descInput);
    await user.type(descInput, 'Updated secret description');
    await user.click(screen.getByRole('button', { name: 'Update' }));

    await waitFor(() => {
      expect(lastUpdatePayload).not.toBeNull();
    });
    const updated = lastUpdatePayload as Record<string, unknown> | null;
    expect(updated?.value).toEqual({ type: 'string', value: '[REDACTED]' });

    // Switch filter back to All scopes and delete '*' variable with scope=*
    await user.click(screen.getByLabelText('Filter variable scope'));
    await user.click(screen.getByRole('option', { name: 'All scopes' }));
    expect(await screen.findByText('region')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Delete variable region (*)' }));
    await user.click(screen.getByRole('button', { name: 'Delete' }));
    await waitFor(() => {
      expect(deletedUrl).toBe('/api/v1/environments/default/variables/region?force=false&scope=*');
    });
  });

  it('renders Cluster tab with Manager cards, Leader badge, all 4 color-coded Worker pills, detail panel, and orphaned workers alert', async () => {
    const user = userEvent.setup();
    renderApp();

    // Clicking Cluster Topology summary card on Dashboard opens Cluster tab
    const clusterCard = await screen.findByText('Cluster Topology');
    await user.click(clusterCard);

    expect(await screen.findByText('mgr-leader')).toBeInTheDocument();
    expect(screen.getByText('mgr-standby')).toBeInTheDocument();
    expect(screen.getByText('Leader')).toBeInTheDocument();
    expect(screen.getByText('2 / 2')).toBeInTheDocument();
    expect(screen.getByText('3 / 5')).toBeInTheDocument();
    expect(screen.getByText('33 / 70')).toBeInTheDocument();

    // All 4 color-coded Worker availability pills render with matching data-availability attributes
    const availPill = screen.getByRole('button', { name: 'Worker w-avail (Available)' });
    const busyPill = screen.getByRole('button', { name: 'Worker w-busy (Busy / Degraded)' });
    const satPill = screen.getByRole('button', { name: 'Worker w-sat (Saturated / Draining)' });
    const offPill = screen.getByRole('button', { name: 'Worker w-off (Offline)' });
    expect(availPill).toHaveAttribute('data-availability', 'available');
    expect(busyPill).toHaveAttribute('data-availability', 'busy');
    expect(satPill).toHaveAttribute('data-availability', 'saturated');
    expect(offPill).toHaveAttribute('data-availability', 'offline');

    // Orphaned/unassigned worker warning banner renders
    expect(screen.getByText(/Unassigned or Orphaned Workers \(1\)/)).toBeInTheDocument();
    expect(screen.getByText('w-orphan')).toBeInTheDocument();

    // Clicking a worker pill opens its detailed resource telemetry panel
    await user.click(availPill);
    expect(document.querySelector('#worker-detail-panel')).toBeInTheDocument();
    expect(screen.getByText('w-avail.cluster', { exact: false })).toBeInTheDocument();
    expect(screen.getByText('18 VUs')).toBeInTheDocument();
    expect(screen.getByText('22.0%')).toBeInTheDocument();
  });

  it('renders step_traces_truncated warning alert and Worker Shard Breakdown in RunInspector', async () => {
    const user = userEvent.setup();
    const baseImpl = fetchMock.getMockImplementation()!;
    fetchMock.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url === '/api/v1/tests/runs/run-completed-1111/summary') {
        return jsonResponse({ ...mockSummaryCompleted, step_traces_truncated: true });
      }
      if (url === '/api/v1/tests/runs/run-completed-1111/shards') {
        return jsonResponse([
          {
            shard_id: 'sh-1',
            run_id: 'run-completed-1111',
            shard_index: 0,
            total_shards: 2,
            vu_start: 0,
            vu_end: 5,
            status: 'Completed',
            worker_id: 'w-avail',
            created_at: '2026-12-09T01:59:00Z',
            updated_at: '2026-12-09T01:59:02Z',
          },
          {
            shard_id: 'sh-2',
            run_id: 'run-completed-1111',
            shard_index: 1,
            total_shards: 2,
            vu_start: 5,
            vu_end: 10,
            status: 'Completed',
            worker_id: 'w-busy',
            created_at: '2026-12-09T01:59:00Z',
            updated_at: '2026-12-09T01:59:02Z',
          },
        ]);
      }
      return baseImpl(input, init);
    });

    renderApp();
    await screen.findAllByText('payments/checkout');
    await user.click(screen.getByRole('button', { name: 'Test Runs' }));
    const runsBody = document.querySelector('#runs-table-body') as HTMLElement;
    await user.click(within(runsBody).getAllByText('payments/checkout')[1]);

    expect(
      await screen.findByText('Step Trace Cap Reached (10,000 Rows)'),
    ).toBeInTheDocument();
    expect(await screen.findByText('Worker Shard Breakdown (2)')).toBeInTheDocument();
    expect(screen.getByText('w-avail')).toBeInTheDocument();
    expect(screen.getByText('w-busy')).toBeInTheDocument();
    expect(screen.getByText('0..5')).toBeInTheDocument();
    expect(screen.getByText('5..10')).toBeInTheDocument();
  });

  it('navigates to Data Sources tab, inspects sample rows, and surfaces 409 delete conflict', async () => {
    const user = userEvent.setup();
    const baseImpl = fetchMock.getMockImplementation()!;
    const mockDs = {
      id: 'ds-123',
      name: 'users_prod',
      namespace: 'orders',
      format: 'csv',
      sha256: 'a'.repeat(64),
      row_count: 1500,
      byte_size: 4096,
      headers: ['id', 'email'],
      tags: ['prod'],
      created_at: '2026-12-13T00:00:00Z',
      updated_at: '2026-12-13T00:00:00Z',
    };
    fetchMock.mockImplementation((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.startsWith('/api/v1/data-sources?sample_rows') || url === '/api/v1/data-sources/users_prod?sample_rows=5') {
        return jsonResponse({
          data_source: mockDs,
          headers: ['id', 'email'],
          inferred_schema: { id: 'string', email: 'string' },
          sample_rows: [{ id: '00123', email: 'alice@example.com' }],
          sampled_count: 1,
          capped: false,
        });
      }
      if (url === '/api/v1/data-sources' && (!init?.method || init.method === 'GET')) {
        return jsonResponse({ data_sources: [mockDs], total: 1 });
      }
      if (url === '/api/v1/data-sources/ds-123' && init?.method === 'DELETE') {
        return new Response(
          JSON.stringify({
            error: "Data source 'users_prod' is referenced by an active run and cannot be deleted",
            code: 'data_source_in_use',
          }),
          { status: 409, headers: { 'Content-Type': 'application/json' } },
        );
      }
      return baseImpl(input, init);
    });

    renderApp();
    await screen.findAllByText('payments/checkout');
    await user.click(screen.getByRole('button', { name: 'Data Sources' }));

    expect(await screen.findByText('users_prod')).toBeInTheDocument();
    expect(screen.getByText('dataset://users_prod')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Inspect users_prod' }));
    expect(await screen.findByText(/Preview: users_prod/)).toBeInTheDocument();
    expect(screen.getByText(/alice@example\.com/)).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Delete users_prod' }));
    expect(
      await screen.findByText(/referenced by an active run and cannot be deleted/),
    ).toBeInTheDocument();
  });

  it('renders top-bar breadcrumbs, single global Refresh, and underline tabs across Compare, Test Cases, Data Sources, and Profiles (#39)', async () => {
    const user = userEvent.setup();
    renderApp();
    await screen.findAllByText('payments/checkout');

    // Compare breadcrumb + no duplicate body h2 title
    await user.click(screen.getByRole('button', { name: 'Compare' }));
    expect(document.querySelector('#topbar-page-title')).toHaveTextContent('atlas-uri / Compare');
    expect(screen.queryByRole('heading', { name: /Compare Runs/i })).not.toBeInTheDocument();

    // Test Cases breadcrumb, single global Refresh, underline tabs
    await user.click(screen.getByRole('button', { name: 'Test Cases' }));
    expect(document.querySelector('#topbar-page-title')).toHaveTextContent('atlas-uri / Test Cases');
    expect(screen.queryByRole('heading', { name: /Test Cases, Suites/i })).not.toBeInTheDocument();
    expect(screen.getAllByRole('button', { name: /Refresh/i })).toHaveLength(1);
    const tcTabsList = document.querySelector('[data-slot="tabs-list"]');
    expect(tcTabsList).toHaveAttribute('data-variant', 'underline');

    // Global Refresh triggers Test Cases reload
    const tcFetchesBefore = fetchMock.mock.calls.filter(([u]) => String(u) === '/api/v1/testcases').length;
    await user.click(screen.getByRole('button', { name: 'Refresh data' }));
    await waitFor(() => {
      const tcFetchesAfter = fetchMock.mock.calls.filter(([u]) => String(u) === '/api/v1/testcases').length;
      expect(tcFetchesAfter).toBeGreaterThan(tcFetchesBefore);
    });

    // Cluster breadcrumb
    await user.click(screen.getByRole('button', { name: 'Cluster' }));
    expect(document.querySelector('#topbar-page-title')).toHaveTextContent('atlas-uri / Cluster');
    expect(document.querySelector('#topbar-page-title')).not.toHaveTextContent('Test Executions');

    // Data Sources breadcrumb, single global Refresh, preserves dataset:// guidance
    await user.click(screen.getByRole('button', { name: 'Data Sources' }));
    expect(document.querySelector('#topbar-page-title')).toHaveTextContent('atlas-uri / Data Sources');
    expect(document.querySelector('#topbar-page-title')).not.toHaveTextContent('Test Executions');
    expect(screen.queryByRole('heading', { name: 'Data Sources' })).not.toBeInTheDocument();
    expect(screen.getAllByRole('button', { name: /Refresh/i })).toHaveLength(1);
    expect(screen.getAllByText(/dataset:\/\/<name>/).length).toBeGreaterThanOrEqual(1);

    // Global Refresh triggers Data Sources reload
    const dsFetchesBefore = fetchMock.mock.calls.filter(([u]) => String(u) === '/api/v1/data-sources').length;
    await user.click(screen.getByRole('button', { name: 'Refresh data' }));
    await waitFor(() => {
      const dsFetchesAfter = fetchMock.mock.calls.filter(([u]) => String(u) === '/api/v1/data-sources').length;
      expect(dsFetchesAfter).toBeGreaterThan(dsFetchesBefore);
    });

    // Profiles & Connections underline tabs
    await user.click(screen.getByRole('button', { name: 'Profiles' }));
    const profileTabsList = document.querySelector('[data-slot="tabs-list"]');
    expect(profileTabsList).toHaveAttribute('data-variant', 'underline');
  });
});
