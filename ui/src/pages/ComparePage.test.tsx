import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { AiProviderSettingsView, RunComparisonReport, RunDetail } from '@/api/types';
import { TooltipProvider } from '@/components/ui/tooltip';
import { ComparePage } from '@/pages/ComparePage';

const mockRuns: RunDetail[] = [
  {
    run_id: 'run-right-22222222',
    state: 'Completed',
    plan: {
      run_id: 'run-right-22222222',
      namespace: 'checkout/pay',
      config: {
        virtual_users: 20,
        timeout_ms: 60_000,
        step_timeout_ms: 5_000,
        mock_strategy: 'disabled',
        trace_mode: 'full',
        fail_on_http_error: true,
        strict_variables: false,
      },
    },
  },
  {
    run_id: 'run-left-11111111',
    state: 'Completed',
    plan: {
      run_id: 'run-left-11111111',
      namespace: 'checkout/pay',
      config: {
        virtual_users: 10,
        timeout_ms: 60_000,
        step_timeout_ms: 5_000,
        mock_strategy: 'disabled',
        trace_mode: 'full',
        fail_on_http_error: true,
        strict_variables: false,
      },
    },
  },
];

const sampleReport: RunComparisonReport = {
  kind: 'run',
  generated_at: '2026-12-15T12:00:00Z',
  overall_verdict: 'regressed',
  left: {
    kind: 'run',
    target_id: 'run-left-11111111',
    label: 'checkout/pay (run-left)',
    resolved_run_id: 'run-left-11111111',
    namespace: 'checkout/pay',
    env: 'staging',
    state: 'Completed',
  },
  right: {
    kind: 'run',
    target_id: 'run-right-22222222',
    label: 'checkout/pay (run-right)',
    resolved_run_id: 'run-right-22222222',
    namespace: 'checkout/pay',
    env: 'staging',
    state: 'Completed',
  },
  thresholds: {
    p95_regression_pct: 20,
    p99_regression_pct: 25,
    throughput_regression_pct: 15,
    latency_improvement_pct: 10,
    throughput_improvement_pct: 15,
    error_rate_regression_abs: 0.01,
  },
  headline_metrics: [
    {
      key: 'throughput_steps_per_sec',
      label: 'Throughput',
      unit: 'steps/s',
      left: 50,
      right: 45,
      delta: -5,
      percent_change: -10,
      classification: 'unchanged',
    },
    {
      key: 'error_rate',
      label: 'Error Rate',
      unit: 'ratio',
      left: 0.0,
      right: 0.05,
      delta: 0.05,
      percent_change: null,
      classification: 'regressed',
    },
  ],
  latency_metrics: [
    {
      key: 'p95_latency_ms',
      label: 'p95 Latency',
      unit: 'ms',
      left: 40,
      right: 180,
      delta: 140,
      percent_change: 350,
      classification: 'regressed',
    },
  ],
  resource_metrics: [
    {
      key: 'peak_cpu_pct',
      label: 'Peak CPU',
      unit: '%',
      left: 25,
      right: 85,
      delta: 60,
      percent_change: 240,
      classification: 'regressed',
    },
  ],
  vu_comparison: {
    left_total: 10,
    right_total: 20,
    left_failed: 0,
    right_failed: 2,
    left_stopped: 0,
    right_stopped: 0,
  },
  config_diffs: [
    { field: 'config.virtual_users', left: '10', right: '20' },
  ],
  custom_metrics: [
    {
      name: 'approval_rate',
      is_boolean: true,
      left_value: 1.0,
      right_value: 0.9,
      delta: -0.1,
      percent_change: -10,
      classification: 'regressed',
    },
  ],
  business_rules: [
    {
      name: 'min_approval',
      left_passed: true,
      right_passed: false,
      classification: 'regressed',
    },
  ],
  suite_members: [
    {
      test_case_id: 'tc-1',
      namespace: 'checkout/pay',
      left_state: 'passed',
      right_state: 'failed',
      left_p95_ms: 40,
      right_p95_ms: 180,
      status: 'regressed',
    },
  ],
  warnings: [],
  inferences: [
    {
      category: 'backend_saturation',
      severity: 'warning',
      title: 'Target System Saturation Under Increased Load',
      detail: 'VUs scaled 10 -> 20 while p95 regressed +350%.',
    },
  ],
  ai_summary: {
    status: 'fallback',
    provider_mode: 'local',
    model: 'llama3.2:3b',
    narrative: 'Deterministic fallback summary: p95 latency and error rate regressed.',
    fallback_reason: 'Connection refused on 127.0.0.1:11434',
  },
};

function jsonResp(data: unknown, status = 200) {
  return Promise.resolve(
    new Response(JSON.stringify(data), {
      status,
      headers: { 'Content-Type': 'application/json' },
    }),
  );
}

describe('ComparePage (#32)', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it('renders preset comparison report, diffs, inferences, fallback notice, and allows configuring local/external AI provider', async () => {
    const user = userEvent.setup();
    const initialAi: AiProviderSettingsView = {
      mode: 'disabled',
      endpoint: 'http://127.0.0.1:11434/v1/chat/completions',
      model: 'llama3.2:3b',
      has_api_key: false,
      timeout_ms: 15000,
      temperature: 0.2,
      max_tokens: 512,
      source: 'default',
    };
    let savedAiPayload: unknown = null;

    const fetchMock = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.startsWith('/api/v1/testcases')) return jsonResp([]);
      if (url === '/api/v1/suite-runs') return jsonResp([]);
      if (url === '/api/v1/admin/settings/ai-provider' && (!init?.method || init.method === 'GET')) {
        return jsonResp(initialAi);
      }
      if (url === '/api/v1/admin/settings/ai-provider' && init?.method === 'PUT') {
        savedAiPayload = JSON.parse(String(init.body));
        return jsonResp({
          ...initialAi,
          mode: 'local',
          model: 'qwen2.5:3b',
          source: 'persisted',
        });
      }
      if (url === '/api/v1/admin/settings/ai-provider/test' && init?.method === 'POST') {
        return jsonResp({
          ok: true,
          mode: 'local',
          endpoint: 'http://127.0.0.1:11434/v1/chat/completions',
          model: 'qwen2.5:3b',
          latency_ms: 42,
          reply_preview: 'OK',
        });
      }
      if (url === '/api/v1/tests/compare' && init?.method === 'POST') {
        return jsonResp(sampleReport);
      }
      return jsonResp({}, 404);
    });
    vi.stubGlobal('fetch', fetchMock);

    render(
      <TooltipProvider>
        <ComparePage
          runs={mockRuns}
          preset={{
            kind: 'run',
            leftId: 'run-left-11111111',
            rightId: 'run-right-22222222',
            autoRun: true,
          }}
        />
      </TooltipProvider>,
    );

    await waitFor(() => {
      expect(document.querySelector('#compare-verdict-badge')).toHaveTextContent(
        'regressed',
      );
    });
    expect(document.querySelector('#compare-ai-narrative')).toHaveTextContent(
      'Deterministic fallback summary',
    );
    expect(screen.getByText(/Connection refused on 127\.0\.0\.1:11434/)).toBeInTheDocument();
    expect(screen.getByText('Target System Saturation Under Increased Load')).toBeInTheDocument();
    expect(screen.getByText('config.virtual_users')).toBeInTheDocument();
    expect(screen.getByText('approval_rate')).toBeInTheDocument();
    expect(screen.getByText('min_approval')).toBeInTheDocument();
    expect(screen.getByText('Suite Member Breakdown')).toBeInTheDocument();

    // Open AI Provider Settings and configure Local Small LLM
    await user.click(screen.getByRole('button', { name: 'AI Provider Settings' }));
    expect(document.querySelector('#ai-provider-settings-panel')).toBeInTheDocument();

    await user.click(screen.getByLabelText('AI Provider Mode'));
    await user.click(screen.getByRole('option', { name: /Local Small LLM/i }));

    const modelInput = screen.getByLabelText('Model Name');
    await user.clear(modelInput);
    await user.type(modelInput, 'qwen2.5:3b');

    await user.click(screen.getByRole('button', { name: 'Test Connection' }));
    expect(await screen.findByText(/Connected to qwen2\.5:3b in 42ms/)).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Save AI Settings' }));
    await waitFor(() => {
      expect(savedAiPayload).toMatchObject({ mode: 'local', model: 'qwen2.5:3b' });
    });
    expect(await screen.findByText(/Saved local provider configuration/)).toBeInTheDocument();
  });
});
