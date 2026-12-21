import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, expect, it, vi } from 'vitest';
import { ReplayDialog } from './ReplayDialog';
import { replayRun } from '@/api/client';
import type { RunDetail } from '@/api/types';

vi.mock('@/api/client', () => ({
  replayRun: vi.fn(async () => ({
    status: 'Submitted',
    run_id: 'new',
    namespace: 'orders',
    replayed_from_run_id: 'original',
  })),
  fetchEnvironments: vi.fn(async () => [{ name: 'default' }, { name: 'staging' }]),
  fetchProfiles: vi.fn(async () => [{ name: 'prod-bearer' }]),
  batchReplayRuns: vi.fn(),
}));

beforeEach(() => {
  vi.mocked(replayRun).mockClear();
});

it('pre-lists variables, headers, params, body, and original config values, and sends per-step requests overrides', async () => {
  const user = userEvent.setup();
  const run: RunDetail = {
    run_id: 'original-1234',
    state: 'Completed',
    plan: {
      namespace: 'orders',
      run_id: 'original-1234',
      config: {
        virtual_users: 2,
        timeout_ms: 5000,
        step_timeout_ms: 5000,
        mock_strategy: 'disabled',
        trace_mode: 'full',
        fail_on_http_error: true,
        strict_variables: false,
        env: 'default',
      },
      plan_variables: { item: 'A123', api_key: '[REDACTED]' },
      tasks: [
        {
          task_id: 'fetch',
          step_name: 'fetch',
          dependencies: [],
          step_definition: {
            name: 'fetch',
            protocol: 'http',
            method: 'GET',
            endpoint: 'http://localhost:8082/base64/test',
            headers: { accept: 'text/html', 'x-drop': 'old', authorization: '[REDACTED]' },
            params: { page: '1' },
          },
        },
        {
          task_id: 'send',
          step_name: 'send',
          dependencies: ['fetch'],
          step_definition: {
            name: 'send',
            protocol: 'http',
            method: 'POST',
            endpoint: 'http://localhost:8082/post',
            body: { id: '{{item}}' },
          },
        },
      ],
    },
  };

  render(
    <ReplayDialog
      open
      targetRuns={[run]}
      onOpenChange={vi.fn()}
      onReplayComplete={vi.fn()}
      onInspectRun={vi.fn()}
    />,
  );

  // Visible original config values instead of generic "Keep original"
  expect(screen.getByPlaceholderText('2 (original)')).toBeInTheDocument();
  expect(screen.getByRole('combobox', { name: 'Mock Strategy override' })).toHaveTextContent(
    'disabled (original)',
  );

  // First step ("fetch") has headers pre-listed; redacted auth header does not expose "[REDACTED]"
  expect(await screen.findByDisplayValue('accept')).toBeInTheDocument();
  expect(screen.getByDisplayValue('text/html')).toBeInTheDocument();
  expect(screen.queryByDisplayValue('[REDACTED]')).toBeNull();

  // Uncheck x-drop header so it is sent in remove_headers
  await user.click(screen.getByRole('checkbox', { name: 'Enable header x-drop' }));

  // Edit accept header value
  const acceptVal = screen.getByDisplayValue('text/html');
  await user.clear(acceptVal);
  await user.type(acceptVal, 'application/json');

  // Switch to Params tab and edit existing param
  await user.click(screen.getByRole('tab', { name: /Params/i }));
  const pageVal = await screen.findByDisplayValue('1');
  await user.clear(pageVal);
  await user.type(pageVal, '2');

  // Switch to Variables tab and verify pre-listed variable + redaction
  await user.click(screen.getByRole('tab', { name: /Variables/i }));
  expect(await screen.findByDisplayValue('A123')).toBeInTheDocument();
  expect(screen.queryByDisplayValue('[REDACTED]')).toBeNull();

  // Switch to second step ("send") and override its JSON body
  await user.click(screen.getByRole('combobox', { name: 'Select HTTP step' }));
  await user.click(screen.getByRole('option', { name: /Step: send/i }));
  await user.click(screen.getByRole('tab', { name: /Body/i }));
  const body = await screen.findByRole('textbox', { name: 'Request body' });
  await user.clear(body);
  await user.paste('{"count":3}');

  // Submit replay
  await user.click(screen.getByRole('button', { name: /start replay/i }));
  await waitFor(() =>
    expect(replayRun).toHaveBeenCalledWith(
      'original-1234',
      expect.objectContaining({
        requests: {
          fetch: {
            params: { page: '2' },
            headers: { accept: 'application/json' },
            remove_headers: ['x-drop'],
          },
          send: {
            body: { format: 'json', value: { count: 3 } },
          },
        },
      }),
    ),
  );
});

it('resets edits back to original values on Reset Overrides', async () => {
  const user = userEvent.setup();
  const run: RunDetail = {
    run_id: 'reset-1',
    state: 'Completed',
    plan: {
      namespace: 'orders',
      run_id: 'reset-1',
      config: {
        virtual_users: 1,
        timeout_ms: 5000,
        step_timeout_ms: 5000,
        mock_strategy: 'disabled',
        trace_mode: 'full',
        fail_on_http_error: true,
        strict_variables: false,
      },
      tasks: [
        {
          task_id: 'get_item',
          step_name: 'get_item',
          dependencies: [],
          step_definition: {
            name: 'get_item',
            protocol: 'http',
            method: 'GET',
            endpoint: 'http://localhost:8082/get',
            headers: { accept: 'text/html' },
          },
        },
      ],
    },
  };

  render(
    <ReplayDialog
      open
      targetRuns={[run]}
      onOpenChange={vi.fn()}
      onReplayComplete={vi.fn()}
      onInspectRun={vi.fn()}
    />,
  );

  const acceptVal = await screen.findByDisplayValue('text/html');
  await user.clear(acceptVal);
  await user.type(acceptVal, 'text/plain');
  expect(screen.getByDisplayValue('text/plain')).toBeInTheDocument();

  await user.click(screen.getByRole('button', { name: /reset overrides/i }));
  expect(await screen.findByDisplayValue('text/html')).toBeInTheDocument();
});
