import { act, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { RunDetail, RunSummary } from '@/api/types';
import { RunInspector } from '@/components/RunInspector';
import { TooltipProvider } from '@/components/ui/tooltip';
import { RunsPage } from '@/pages/RunsPage';

class MockEventSource {
  static instances: MockEventSource[] = [];
  readonly url: string;
  private listeners = new Map<string, Set<(ev: MessageEvent) => void>>();
  onerror: ((ev: Event) => void) | null = null;
  closed = false;

  constructor(url: string) {
    this.url = url;
    MockEventSource.instances.push(this);
  }

  addEventListener(type: string, cb: (ev: MessageEvent) => void) {
    let set = this.listeners.get(type);
    if (!set) {
      set = new Set();
      this.listeners.set(type, set);
    }
    set.add(cb);
  }

  removeEventListener(type: string, cb: (ev: MessageEvent) => void) {
    this.listeners.get(type)?.delete(cb);
  }

  emit(type: string, data: unknown) {
    const payload = typeof data === 'string' ? data : JSON.stringify(data);
    const ev = new MessageEvent(type, { data: payload });
    for (const cb of this.listeners.get(type) ?? []) {
      cb(ev);
    }
  }

  triggerError() {
    this.onerror?.(new Event('error'));
  }

  close() {
    this.closed = true;
  }
}

function jsonResponse(data: unknown, status = 200) {
  return Promise.resolve(
    new Response(JSON.stringify(data), {
      status,
      headers: { 'Content-Type': 'application/json' },
    }),
  );
}

const activeRunBase: RunDetail = {
  run_id: 'run-live-12345678',
  state: 'Running',
  replayable: true,
  started_at: '2026-12-14T10:00:00Z',
  elapsed_ms: 5000,
  progress: {
    phase: 'steady_state',
    overall_percent: 41.2,
    eta_ms: 120_000,
    limiting_factor: 'data_feed:users_csv',
    duration: {
      elapsed_ms: 5000,
      target_duration_ms: 60_000,
      ramp_up_ms: 1000,
      steady_state_ms: 59_000,
      remaining_ms: 55_000,
      percent_complete: 8.3,
    },
    data_feeds: [
      {
        source_name: 'users_csv',
        rows_used: 412,
        rows_total: 1000,
        rows_remaining: 588,
        percent_complete: 41.2,
        exhausted: false,
      },
    ],
    vus: {
      total: 4,
      pending: 0,
      active: 3,
      completed: 0,
      failed: 0,
      stopped: 1,
      cancelled: 0,
    },
  },
  plan: {
    run_id: 'run-live-12345678',
    namespace: 'checkout/load',
    config: {
      virtual_users: 4,
      timeout_ms: 120_000,
      step_timeout_ms: 5_000,
      mock_strategy: 'disabled',
      trace_mode: 'failures_only',
      fail_on_http_error: true,
      strict_variables: false,
      env: 'staging',
    },
    data_sources: [],
    tasks: [],
    metadata: { submitted_at: '2026-12-14T10:00:00Z' },
  },
};

const initialLiveSummary: RunSummary = {
  is_live: true,
  snapshot_at: new Date().toISOString(),
  live_interval: '1m',
  rolling_throughput_steps_per_sec: 12.5,
  total_steps: 50,
  passed_steps: 49,
  failed_steps: 1,
  unrecovered_failures: 1,
  error_rate: 0.02,
  min_latency_ms: 4,
  avg_latency_ms: 14.2,
  p50_latency_ms: 12,
  p95_latency_ms: 28,
  p99_latency_ms: 40,
  max_latency_ms: 45,
  failures: [],
  started_at: '2026-12-14T10:00:00Z',
  elapsed_ms: 5000,
  throughput_steps_per_sec: 10.0,
  resources: {
    avg_cpu_pct: 18.0,
    peak_cpu_pct: 25.0,
    avg_rss_mb: 64.0,
    peak_rss_mb: 72.5,
    net_rx_bytes: 4096,
    net_tx_bytes: 2048,
    samples: 5,
  },
  vu_stats: [
    {
      vu_id: 0,
      state: 'Running',
      started_at: '2026-12-14T10:00:00Z',
      elapsed_ms: 5000,
      steps_passed: 25,
      steps_failed: 0,
      avg_latency_ms: 11,
    },
    {
      vu_id: 1,
      state: 'Stopped',
      started_at: '2026-12-14T10:00:00Z',
      completed_at: '2026-12-14T10:00:04Z',
      elapsed_ms: 4000,
      steps_passed: 24,
      steps_failed: 1,
      avg_latency_ms: 16,
    },
  ],
  custom_metrics: [],
  business_rules: [],
  progress: activeRunBase.progress,
};

const finalCompletedSummary: RunSummary = {
  ...initialLiveSummary,
  is_live: false,
  rolling_throughput_steps_per_sec: null,
  total_steps: 1000,
  passed_steps: 998,
  failed_steps: 2,
  unrecovered_failures: 2,
  error_rate: 0.002,
  elapsed_ms: 18_500,
  completed_at: '2026-12-14T10:00:18Z',
  throughput_steps_per_sec: 54.05,
  resources: {
    avg_cpu_pct: 32.0,
    peak_cpu_pct: 48.0,
    avg_rss_mb: 80.0,
    peak_rss_mb: 96.4,
    net_rx_bytes: 16_384,
    net_tx_bytes: 8_192,
    samples: 18,
  },
  vu_stats: [
    {
      vu_id: 0,
      state: 'Stopped',
      started_at: '2026-12-14T10:00:00Z',
      completed_at: '2026-12-14T10:00:18Z',
      elapsed_ms: 18_500,
      steps_passed: 500,
      steps_failed: 1,
      avg_latency_ms: 13,
    },
    {
      vu_id: 1,
      state: 'Stopped',
      started_at: '2026-12-14T10:00:00Z',
      completed_at: '2026-12-14T10:00:18Z',
      elapsed_ms: 18_500,
      steps_passed: 498,
      steps_failed: 1,
      avg_latency_ms: 14,
    },
  ],
};

describe('RunInspector & RunsPage Live Telemetry (#27) & Transition Refresh (#30)', () => {
  beforeEach(() => {
    MockEventSource.instances = [];
    vi.stubGlobal('EventSource', MockEventSource);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it('shows a warning when load tests skip an observe step', async () => {
    vi.stubGlobal('fetch', vi.fn(() => jsonResponse([])));
    const run: RunDetail = {
      ...activeRunBase,
      plan: {
        ...activeRunBase.plan!,
        warnings: [{ code: 'observe_skipped_in_load_test', step: 'watch', message: 'Observe step watch is skipped.' }],
      },
    };
    render(
      <TooltipProvider>
        <RunInspector run={run} allRuns={[run]} defaultLiveInterval="1m" onClose={vi.fn()}
          onRunCancelled={vi.fn()} onRefreshRuns={vi.fn()} onSelectRun={vi.fn()}
          onQuickReplay={vi.fn()} onOpenReplayOverrides={vi.fn()} />
      </TooltipProvider>,
    );
    expect(screen.getByText('Observe step watch is skipped.')).toBeInTheDocument();
    await act(async () => {});
  });

  it('keeps recorded failure details together in a row', async () => {
    const user = userEvent.setup();
    const summary: RunSummary = {
      ...finalCompletedSummary,
      failures: [{
        step_name: 'submit', task_id: 'task-1', vu_id: 0, retry_attempt: 1,
        reason: 'Connection failed', failure_class: 'system', error_kind: 'transport',
        context_before: {}, context_after: {},
      }],
    };
    vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) =>
      jsonResponse(input.toString().includes('/summary') ? summary : []),
    ));
    const run: RunDetail = { ...activeRunBase, state: 'Completed' };
    render(
      <TooltipProvider>
        <RunInspector run={run} allRuns={[run]} defaultLiveInterval="1m" onClose={vi.fn()}
          onRunCancelled={vi.fn()} onRefreshRuns={vi.fn()} onSelectRun={vi.fn()}
          onQuickReplay={vi.fn()} onOpenReplayOverrides={vi.fn()} />
      </TooltipProvider>,
    );
    await user.click(screen.getByRole('tab', { name: /Business Rules & Metrics/ }));
    const row = (await screen.findByText('Connection failed')).closest('tr')!;
    expect(within(row).getByText('VU 0')).toHaveClass('whitespace-nowrap');
    const badges = within(row).getByText('system').parentElement!;
    expect(badges).toHaveClass('flex-nowrap', 'justify-start');
    expect(within(badges).getByText('transport')).toBeInTheDocument();
  });

  it('streams live telemetry via SSE, switches intervals, updates in place, and falls back to polling on error', async () => {
    const user = userEvent.setup();
    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('/summary')) {
        const isFiveMin = url.includes('interval=5m');
        return jsonResponse({
          ...initialLiveSummary,
          live_interval: isFiveMin ? '5m' : '1m',
          rolling_throughput_steps_per_sec: isFiveMin ? 8.25 : 12.5,
        });
      }
      if (url.endsWith('/results') || url.endsWith('/shards')) {
        return jsonResponse([]);
      }
      return jsonResponse({}, 404);
    });
    vi.stubGlobal('fetch', fetchMock);

    render(
      <TooltipProvider>
        <RunInspector
          run={activeRunBase}
          allRuns={[activeRunBase]}
          defaultLiveInterval="1m"
          onClose={vi.fn()}
          onRunCancelled={vi.fn()}
          onRefreshRuns={vi.fn()}
          onSelectRun={vi.fn()}
          onQuickReplay={vi.fn()}
          onOpenReplayOverrides={vi.fn()}
        />
      </TooltipProvider>,
    );

    expect(await screen.findByText('LIVE')).toBeInTheDocument();
    expect(document.querySelector('#live-snapshot-age')).toHaveTextContent(/Updated/);
    expect(document.querySelector('#run-progress-card')).toBeInTheDocument();
    expect(document.querySelector('#run-progress-pct')).toHaveTextContent('41.2%');
    expect(document.querySelector('#run-progress-eta')).toHaveTextContent('ETA: 2m 0s');
    expect(screen.getByText('users_csv')).toBeInTheDocument();
    expect(screen.getByText(/412 \/ 1,000 rows \(41\.2%, 588 remaining\)/)).toBeInTheDocument();
    expect(screen.getByText('Stopped 1')).toBeInTheDocument();
    expect(document.querySelector('#ops-throughput-val')).toHaveTextContent('10.00 steps/s');
    expect(document.querySelector('#ops-rolling-throughput')).toHaveTextContent(
      'Rolling (1m): 12.50 steps/s',
    );
    expect(document.querySelector('#ops-resources-val')).toHaveTextContent(
      'Peak 72.5 MB | 25.0% CPU',
    );

    expect(MockEventSource.instances).toHaveLength(1);
    expect(MockEventSource.instances[0].url).toBe(
      '/api/v1/tests/runs/run-live-12345678/stream?interval=1m',
    );

    // Emit an updated SSE snapshot frame and verify in-place card updates
    const updatedSnapshot: RunSummary = {
      ...initialLiveSummary,
      snapshot_at: new Date().toISOString(),
      elapsed_ms: 9500,
      throughput_steps_per_sec: 19.75,
      rolling_throughput_steps_per_sec: 22.4,
      progress: {
        ...activeRunBase.progress!,
        overall_percent: 65.0,
        eta_ms: 45_000,
      },
    };
    act(() => {
      MockEventSource.instances[0].emit('snapshot', updatedSnapshot);
    });

    await waitFor(() => {
      expect(document.querySelector('#ops-throughput-val')).toHaveTextContent('19.75 steps/s');
      expect(document.querySelector('#ops-rolling-throughput')).toHaveTextContent(
        'Rolling (1m): 22.40 steps/s',
      );
      expect(document.querySelector('#run-progress-pct')).toHaveTextContent('65.0%');
      expect(document.querySelector('#run-progress-eta')).toHaveTextContent('ETA: 45s');
    });

    // Switch live interval selector from 1m -> 5m
    await user.click(screen.getByLabelText('Live telemetry interval'));
    await user.click(screen.getByRole('option', { name: '5 min' }));

    await waitFor(() => {
      expect(
        fetchMock.mock.calls.some(
          ([u]) =>
            typeof u === 'string' &&
            u === '/api/v1/tests/runs/run-live-12345678/summary?live=true&interval=5m',
        ),
      ).toBe(true);
      expect(MockEventSource.instances.length).toBeGreaterThanOrEqual(2);
      expect(MockEventSource.instances[MockEventSource.instances.length - 1].url).toBe(
        '/api/v1/tests/runs/run-live-12345678/stream?interval=5m',
      );
    });

    // Simulate SSE disconnect -> graceful degradation to fallback polling + STALE badge
    act(() => {
      MockEventSource.instances[MockEventSource.instances.length - 1].triggerError();
    });

    expect(await screen.findByText('STALE')).toBeInTheDocument();
  });

  it('re-fetches /summary, /results, and /shards on Running -> Completed transition (#30) and surfaces summary errors', async () => {
    let summaryCallCount = 0;
    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('/summary')) {
        summaryCallCount += 1;
        // Call 1 while Running returns empty summary; call 2+ after Completed returns final summary
        if (url.includes('live=true')) {
          return jsonResponse({
            ...initialLiveSummary,
            total_steps: 0,
            passed_steps: 0,
            failed_steps: 0,
            throughput_steps_per_sec: 0,
            elapsed_ms: 0,
            resources: null,
          });
        }
        return jsonResponse(finalCompletedSummary);
      }
      if (url.endsWith('/results')) {
        return jsonResponse([]);
      }
      if (url.endsWith('/shards')) {
        return jsonResponse([]);
      }
      return jsonResponse({}, 404);
    });
    vi.stubGlobal('fetch', fetchMock);

    const { rerender } = render(
      <TooltipProvider>
        <RunInspector
          run={activeRunBase}
          allRuns={[activeRunBase]}
          onClose={vi.fn()}
          onRunCancelled={vi.fn()}
          onRefreshRuns={vi.fn()}
          onSelectRun={vi.fn()}
          onQuickReplay={vi.fn()}
          onOpenReplayOverrides={vi.fn()}
        />
      </TooltipProvider>,
    );

    await waitFor(() => {
      expect(document.querySelector('#ops-throughput-val')).toHaveTextContent('0.00 steps/s');
    });

    // Transition the same run from Running -> Completed without changing run_id
    const completedRun: RunDetail = {
      ...activeRunBase,
      state: 'Completed',
      completed_at: '2026-12-14T10:00:18Z',
      elapsed_ms: 18_500,
    };
    rerender(
      <TooltipProvider>
        <RunInspector
          run={completedRun}
          allRuns={[completedRun]}
          onClose={vi.fn()}
          onRunCancelled={vi.fn()}
          onRefreshRuns={vi.fn()}
          onSelectRun={vi.fn()}
          onQuickReplay={vi.fn()}
          onOpenReplayOverrides={vi.fn()}
        />
      </TooltipProvider>,
    );

    await waitFor(() => {
      expect(summaryCallCount).toBeGreaterThanOrEqual(2);
      expect(document.querySelector('#ops-throughput-val')).toHaveTextContent('54.05 steps/s');
      expect(document.querySelector('#ops-resources-val')).toHaveTextContent(
        'Peak 96.4 MB | 48.0% CPU',
      );
      expect(document.querySelector('#ops-duration-val')).toHaveTextContent('18.50 s');
    });

    // Now test visible error surfacing when /summary fails (instead of silent swallow)
    fetchMock.mockImplementation((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('/summary')) {
        return Promise.resolve(
          new Response('Internal summary error', { status: 500 }),
        );
      }
      return jsonResponse([]);
    });

    const failedFetchRun: RunDetail = {
      ...completedRun,
      run_id: 'run-error-99999999',
    };
    rerender(
      <TooltipProvider>
        <RunInspector
          run={failedFetchRun}
          allRuns={[failedFetchRun]}
          onClose={vi.fn()}
          onRunCancelled={vi.fn()}
          onRefreshRuns={vi.fn()}
          onSelectRun={vi.fn()}
          onQuickReplay={vi.fn()}
          onOpenReplayOverrides={vi.fn()}
        />
      </TooltipProvider>,
    );

    const errAlert = await waitFor(() => {
      const el = document.querySelector('#run-summary-error-alert');
      expect(el).toBeInTheDocument();
      return el!;
    });
    expect(errAlert).toHaveTextContent('Summary Telemetry Error');
  });

  it('renders inline progress bar and ETA for active runs in RunsPage table', () => {
    render(
      <TooltipProvider>
        <RunsPage
          runs={[activeRunBase]}
          loading={false}
          error={null}
          selectedRunId={null}
          onSelectRun={vi.fn()}
          onRefreshRuns={vi.fn()}
        />
      </TooltipProvider>,
    );

    expect(screen.getByText('41%')).toBeInTheDocument();
    expect(screen.getByText('ETA 2m 0s')).toBeInTheDocument();
  });

  it('renders single-line failed header, Pass vs Fail breakdown, collapsible failure_groups, and legacy fallback (#36)', async () => {
    const user = userEvent.setup();
    const vuStats100 = Array.from({ length: 100 }, (_, idx) => ({
      vu_id: idx,
      state: idx < 18 ? 'Completed' : 'Failed',
      started_at: '2026-12-15T10:00:00Z',
      completed_at: '2026-12-15T10:00:12Z',
      elapsed_ms: 12_000,
      steps_passed: idx < 18 ? 1000 : 940,
      steps_failed: idx < 18 ? 0 : 10,
      avg_latency_ms: 15,
    }));

    const failedRun3Groups: RunDetail = {
      ...activeRunBase,
      run_id: 'run-failed-3groups-11111111',
      state: {
        Failed:
          '82/100 VUs failed (94,120/95,000 steps passed) — [checkout] HTTP 503 Service Unavailable (600x, 60 VUs); [pay] Connection refused 127.0.0.1:<port> (200x, 20 VUs)',
      },
      completed_at: '2026-12-15T10:00:12Z',
      vu_stats: vuStats100,
    };

    const summary3Groups: RunSummary = {
      ...finalCompletedSummary,
      total_steps: 95_000,
      passed_steps: 94_120,
      failed_steps: 880,
      unrecovered_failures: 82,
      error_rate: 880 / 95_000,
      vu_stats: vuStats100,
      failure_groups: [
        {
          signature: 'HTTP 503 Service Unavailable',
          step_name: 'checkout',
          count: 600,
          affected_vu_count: 60,
          sample_vu_ids: [18, 19, 20, 21, 22, 23],
          first_seen: '2026-12-15T10:00:01Z',
          last_seen: '2026-12-15T10:00:11Z',
        },
        {
          signature: 'Connection refused 127.0.0.1:<port>',
          step_name: 'pay',
          count: 200,
          affected_vu_count: 20,
          sample_vu_ids: [78, 79],
          first_seen: '2026-12-15T10:00:02Z',
          last_seen: '2026-12-15T10:00:10Z',
        },
      ],
    };

    const summary5Groups: RunSummary = {
      ...summary3Groups,
      failure_groups: [
        ...summary3Groups.failure_groups!,
        { signature: 'Err C', step_name: 's3', count: 40, affected_vu_count: 2, sample_vu_ids: [90] },
        { signature: 'Err D', step_name: 's4', count: 25, affected_vu_count: 2, sample_vu_ids: [92] },
        { signature: 'Err E', step_name: 's5', count: 15, affected_vu_count: 1, sample_vu_ids: [95] },
      ],
    };

    const summaryLegacyEmptyGroups: RunSummary = {
      ...summary3Groups,
      failure_groups: [],
    };

    vi.stubGlobal(
      'fetch',
      vi.fn((input: RequestInfo | URL) => {
        const url = typeof input === 'string' ? input : input.toString();
        if (url.includes('run-failed-3groups') && url.includes('/summary')) {
          return jsonResponse(summary3Groups);
        }
        if (url.includes('run-failed-5groups') && url.includes('/summary')) {
          return jsonResponse(summary5Groups);
        }
        if (url.includes('run-failed-legacy') && url.includes('/summary')) {
          return jsonResponse(summaryLegacyEmptyGroups);
        }
        return jsonResponse([]);
      }),
    );

    const { rerender } = render(
      <TooltipProvider>
        <RunInspector
          run={failedRun3Groups}
          allRuns={[failedRun3Groups]}
          onClose={vi.fn()}
          onRunCancelled={vi.fn()}
          onRefreshRuns={vi.fn()}
          onSelectRun={vi.fn()}
          onQuickReplay={vi.fn()}
          onOpenReplayOverrides={vi.fn()}
        />
      </TooltipProvider>,
    );

    // Header stays single-line truncate and banner renders Pass/Fail breakdown + expanded table (<= 3 groups)
    expect(document.querySelector('#inspector-time')).toHaveClass('truncate');
    expect(await screen.findByText('HTTP 503 Service Unavailable')).toBeInTheDocument();
    const passFailBox = document.querySelector('#run-pass-fail-breakdown')!;
    expect(passFailBox).toHaveTextContent('18 completed');
    expect(passFailBox).toHaveTextContent('82 failed');
    expect(passFailBox).toHaveTextContent('94,120 passed');
    expect(passFailBox).toHaveTextContent('880 failed');
    expect(passFailBox).toHaveTextContent('99.1% success');
    expect(document.querySelector('#toggle-failure-groups-btn')).toHaveAttribute(
      'aria-expanded',
      'true',
    );
    expect(screen.getByText('+55 more')).toBeInTheDocument();

    // Clicking a sample VU chip selects that VU in the VU table
    await user.click(screen.getByRole('button', { name: 'VU 19' }));
    const selectedRow = Array.from(document.querySelectorAll('#vu-table-body tr')).find(
      (tr) => tr.getAttribute('data-state') === 'selected',
    );
    expect(selectedRow).toHaveTextContent('VU 19');

    // Run with > 3 groups starts collapsed and expands on click
    const failedRun5Groups: RunDetail = {
      ...failedRun3Groups,
      run_id: 'run-failed-5groups-22222222',
    };
    rerender(
      <TooltipProvider>
        <RunInspector
          run={failedRun5Groups}
          allRuns={[failedRun5Groups]}
          onClose={vi.fn()}
          onRunCancelled={vi.fn()}
          onRefreshRuns={vi.fn()}
          onSelectRun={vi.fn()}
          onQuickReplay={vi.fn()}
          onOpenReplayOverrides={vi.fn()}
        />
      </TooltipProvider>,
    );

    await waitFor(() => {
      expect(document.querySelector('#toggle-failure-groups-btn')).toHaveTextContent(
        'Show deduplicated error signatures (5)',
      );
      expect(document.querySelector('#toggle-failure-groups-btn')).toHaveAttribute(
        'aria-expanded',
        'false',
      );
    });
    expect(screen.queryByText('Err E')).not.toBeInTheDocument();
    await user.click(document.querySelector('#toggle-failure-groups-btn')!);
    expect(await screen.findByText('Err E')).toBeInTheDocument();

    // Legacy run without failure_groups gracefully deduplicates '; '-joined RunState::Failed string
    const legacyRun: RunDetail = {
      ...failedRun3Groups,
      run_id: 'run-failed-legacy-33333333',
      state: {
        Failed:
          "VU 0 step 'ldap_bind' failed: connection closed req=550e8400-e29b-41d4-a716-446655440000; VU 1 step 'ldap_bind' failed: connection closed req=11111111-2222-3333-4444-555555555555",
      },
    };
    rerender(
      <TooltipProvider>
        <RunInspector
          run={legacyRun}
          allRuns={[legacyRun]}
          onClose={vi.fn()}
          onRunCancelled={vi.fn()}
          onRefreshRuns={vi.fn()}
          onSelectRun={vi.fn()}
          onQuickReplay={vi.fn()}
          onOpenReplayOverrides={vi.fn()}
        />
      </TooltipProvider>,
    );

    expect(await screen.findByText('(parsed from legacy error)')).toBeInTheDocument();
    expect(await screen.findByText("step 'ldap_bind' failed: connection closed req=<uuid>")).toBeInTheDocument();
  });

  it('renders Poll Timeout Diagnostics (#38) distinguishing value, null, missing, and no_response', async () => {
    const user = userEvent.setup();
    const pollRun: RunDetail = {
      ...activeRunBase,
      run_id: 'run-poll-diag-44444444',
      state: { Failed: 'Poll exhausted after 3 attempt(s)' },
      completed_at: '2026-12-14T10:00:05Z',
      elapsed_ms: 5000,
    };
    const pollSummary: RunSummary = {
      ...finalCompletedSummary,
      poll_diagnostics: [
        {
          step_name: 'wait_workflow',
          failed_assertion: 'json.workflowExecutionInfo.status == "Completed"',
          target_path: 'json.workflowExecutionInfo.status',
          observed_state: 'value',
          last_observed_value: 'Running',
          last_status_code: 200,
          attempts: 3,
          max_attempts: 3,
          elapsed_ms: 420,
          within_ms: 5000,
          within: '5s',
          terminated_by: 'max_attempts',
        },
        {
          step_name: 'wait_null_field',
          failed_assertion: 'json.status == "Ready"',
          target_path: 'json.status',
          observed_state: 'null',
          last_observed_value: null,
          last_status_code: 200,
          attempts: 4,
          max_attempts: 20,
          elapsed_ms: 1005,
          within_ms: 1000,
          within: '1s',
          terminated_by: 'within_timeout',
        },
        {
          step_name: 'wait_missing_field',
          failed_assertion: 'json.result.state == "Done"',
          target_path: 'json.result.state',
          observed_state: 'missing',
          last_observed_value: null,
          last_status_code: 200,
          attempts: 2,
          max_attempts: 2,
          elapsed_ms: 150,
          within_ms: 2000,
          within: '2s',
          terminated_by: 'max_attempts',
        },
        {
          step_name: 'wait_no_response',
          failed_assertion: 'json.status == "Completed"',
          target_path: 'json.status',
          observed_state: 'no_response',
          last_observed_value: null,
          last_error: 'Step timeout of 10s exceeded',
          last_status_code: null,
          attempts: 2,
          max_attempts: 5,
          elapsed_ms: 2000,
          within_ms: 2000,
          within: '2s',
          terminated_by: 'within_timeout',
        },
      ],
    };

    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('/summary')) return jsonResponse(pollSummary);
      if (url.endsWith('/results') || url.endsWith('/shards')) return jsonResponse([]);
      return jsonResponse({}, 404);
    });
    vi.stubGlobal('fetch', fetchMock);

    render(
      <TooltipProvider>
        <RunInspector
          run={pollRun}
          allRuns={[pollRun]}
          onClose={vi.fn()}
          onRunCancelled={vi.fn()}
          onRefreshRuns={vi.fn()}
          onSelectRun={vi.fn()}
          onQuickReplay={vi.fn()}
          onOpenReplayOverrides={vi.fn()}
        />
      </TooltipProvider>,
    );

    const rulesTab = await screen.findByRole('tab', { name: /Business Rules & Metrics/i });
    await user.click(rulesTab);

    const section = await screen.findByText('Poll Timeout Diagnostics');
    expect(section).toBeInTheDocument();
    expect(screen.getByText('wait_workflow')).toBeInTheDocument();
    expect(screen.getByText('Running')).toBeInTheDocument();
    expect(screen.getAllByText('JSON null').length).toBeGreaterThanOrEqual(2);
    expect(screen.getAllByText('Missing').length).toBeGreaterThanOrEqual(2);
    expect(screen.getByText(/No response \(Step timeout of 10s exceeded\)/)).toBeInTheDocument();
    expect(screen.getByText('3/3')).toBeInTheDocument();
    expect(screen.getByText('420 ms')).toBeInTheDocument();
    expect(screen.getByText('max_attempts (3)')).toBeInTheDocument();
    expect(screen.getByText('within (1s)')).toBeInTheDocument();
  });

  it('renders Circuit Breaker Tripped banner, Executed Pass Rate, Run Completion, and Skipped/Aborted CB VU states (#66)', async () => {
    const cbRun: RunDetail = {
      run_id: 'run-cb-0066-1111',
      state: { Failed: 'Circuit breaker tripped after 2 consecutive system failure(s)' },
      plan: {
        run_id: 'run-cb-0066-1111',
        namespace: 'payments/checkout',
        config: {
          virtual_users: 3,
          timeout_ms: 30_000,
          step_timeout_ms: 5_000,
          mock_strategy: 'disabled',
          trace_mode: 'failures_only',
          fail_on_http_error: true,
          strict_variables: false,
          env: 'prod',
        },
        data_sources: [],
        tasks: [],
        metadata: { submitted_at: '2026-12-24T12:00:00Z' },
      },
      vu_stats: [
        {
          vu_id: 0,
          state: 'Failed',
          started_at: '2026-12-24T12:00:00Z',
          completed_at: '2026-12-24T12:00:01Z',
          elapsed_ms: 150,
          steps_passed: 2,
          steps_failed: 2,
          avg_latency_ms: 37.5,
        },
        {
          vu_id: 1,
          state: 'Aborted (CB)',
          started_at: '2026-12-24T12:00:00Z',
          completed_at: '2026-12-24T12:00:01Z',
          elapsed_ms: 110,
          steps_passed: 2,
          steps_failed: 0,
          avg_latency_ms: 55.0,
        },
        {
          vu_id: 2,
          state: 'Skipped (CB)',
          started_at: '2026-12-24T12:00:01Z',
          completed_at: '2026-12-24T12:00:01Z',
          elapsed_ms: 0,
          steps_passed: 0,
          steps_failed: 0,
          avg_latency_ms: 0,
        },
      ],
    };

    const cbSummary: RunSummary = {
      total_steps: 6,
      passed_steps: 4,
      failed_steps: 2,
      unrecovered_failures: 2,
      error_rate: 2 / 6,
      min_latency_ms: 15,
      avg_latency_ms: 42.0,
      p50_latency_ms: 40,
      p95_latency_ms: 60,
      p99_latency_ms: 65,
      max_latency_ms: 65,
      failures: [],
      vu_stats: cbRun.vu_stats,
      circuit_breaker: {
        tripped: true,
        tripped_at: '2026-12-24T12:00:01Z',
        reason:
          "Circuit breaker tripped after 2 consecutive system failure(s) within 10000ms window (step 'charge': HTTP 503)",
        tripped_vu_id: 0,
        threshold_config: {
          window_ms: 10000,
          min_samples: 3,
          failure_rate_threshold: 0.5,
          consecutive_failures: 2,
        },
        skipped_vu_count: 1,
        aborted_vu_count: 1,
      },
    };

    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('/summary')) return jsonResponse(cbSummary);
      if (url.endsWith('/results') || url.endsWith('/shards')) return jsonResponse([]);
      return jsonResponse({}, 404);
    });
    vi.stubGlobal('fetch', fetchMock);

    render(
      <TooltipProvider>
        <RunInspector
          run={cbRun}
          allRuns={[cbRun]}
          onClose={vi.fn()}
          onRunCancelled={vi.fn()}
          onRefreshRuns={vi.fn()}
          onSelectRun={vi.fn()}
          onQuickReplay={vi.fn()}
          onOpenReplayOverrides={vi.fn()}
        />
      </TooltipProvider>,
    );

    const banner = await screen.findByText('Circuit Breaker Tripped');
    expect(banner).toBeInTheDocument();
    expect(
      screen.getByText(/50% rate \/ 3 min samples \/ 10000ms \/ 2 consecutive/),
    ).toBeInTheDocument();
    expect(screen.getByText('66.7%')).toBeInTheDocument();
    expect(screen.getByText(/66\.7% \(2\/3 VUs\)/)).toBeInTheDocument();

    const skippedBadge = screen.getByText('Skipped (CB)');
    expect(skippedBadge).toHaveAttribute('title', 'Stopped: Circuit breaker tripped');
    const abortedBadge = screen.getByText('Aborted (CB)');
    expect(abortedBadge).toHaveAttribute('title', 'Stopped: Circuit breaker tripped');
    expect(screen.getAllByText('N/A').length).toBe(2);
  });
});
