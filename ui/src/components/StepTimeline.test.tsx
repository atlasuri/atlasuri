import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { StepTimeline } from './StepTimeline';
import type { StepResult } from '../api/types';

function makeFailedResult(overrides: Partial<StepResult>): StepResult {
  return {
    run_id: 'run-err-1',
    vu_id: 0,
    iteration: 0,
    task_id: 'task-1',
    step_name: 'check_target',
    retry_attempt: 1,
    status: { Failed: 'error detail' },
    failure_class: 'business',
    error_kind: 'config',
    latency_ms: 4,
    executed_at: '2026-12-18T20:00:00Z',
    context_diff: {},
    validations: [],
    context_before: {},
    context_after: {},
    ...overrides,
  };
}

describe('StepTimeline failure classification badges', () => {
  it('renders failure_class and error_kind badges for failed steps', () => {
    render(
      <StepTimeline
        vuId={0}
        loading={false}
        error={null}
        results={[
          makeFailedResult({
            task_id: 't-config',
            step_name: 'bad_method',
            failure_class: 'business',
            error_kind: 'config',
            status: { Failed: "Unsupported HTTP method 'FOOBAR'" },
          }),
          makeFailedResult({
            task_id: 't-transport',
            step_name: 'unreachable_api',
            retry_attempt: 2,
            failure_class: 'system',
            error_kind: 'transport',
            status: { Failed: 'connection refused' },
          }),
        ]}
      />,
    );

    expect(screen.getByText('bad_method')).toBeInTheDocument();
    expect(screen.getByText('business')).toBeInTheDocument();
    expect(screen.getByText('config')).toBeInTheDocument();
    expect(screen.getByText('unreachable_api')).toBeInTheDocument();
    expect(screen.getByText('system')).toBeInTheDocument();
    expect(screen.getByText('transport')).toBeInTheDocument();
    expect(screen.getByText('Attempt #2')).toBeInTheDocument();
  });
});
