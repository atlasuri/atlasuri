import { describe, expect, it } from 'vitest';
import type { RunDetail, RunSummary } from '@/api/types';
import {
  buildFailedGradientStyle,
  classifyHealthStatus,
  computeMetricsChartSeries,
  computeStepSuccessPct,
  computeVuPassFailBreakdown,
  extractBaseNamespace,
  formatBytes,
  formatBytesAsGb,
  formatDurationMs,
  formatUptime,
  parseRunState,
  pickEvenlySpacedTicks,
  vuStateToBadgeVariant,
} from './format';

describe('format utilities', () => {
  it('formats durations across ms, seconds, and minutes', () => {
    expect(formatDurationMs(null)).toBe('—');
    expect(formatDurationMs(undefined)).toBe('—');
    expect(formatDurationMs(42)).toBe('42 ms');
    expect(formatDurationMs(1500)).toBe('1.50 s');
    expect(formatDurationMs(125_000)).toBe('2m 5.0s');
  });

  it('formats uptime across seconds, minutes, hours, and days', () => {
    expect(formatUptime(undefined)).toBe('0s');
    expect(formatUptime(42)).toBe('42s');
    expect(formatUptime(125)).toBe('2m 5s');
    expect(formatUptime(3661)).toBe('1h 1m 1s');
    expect(formatUptime(90_060)).toBe('1d 1h 1m');
  });

  it('formats byte values cleanly', () => {
    expect(formatBytes(null)).toBe('—');
    expect(formatBytes(512)).toBe('512 B');
    expect(formatBytes(2048)).toBe('2.0 KB');
    expect(formatBytes(5 * 1024 * 1024)).toBe('5.00 MB');
    expect(formatBytes(2 * 1024 * 1024 * 1024)).toBe('2.00 GB');
  });

  it('parses RunState variants accurately', () => {
    expect(parseRunState('Completed')).toMatchObject({
      label: 'Completed',
      variant: 'success',
      isFailed: false,
      isActive: false,
    });
    expect(parseRunState({ Failed: 'Connection refused' })).toMatchObject({
      label: 'Failed',
      detail: 'Failed: Connection refused',
      variant: 'destructive',
      isFailed: true,
      isActive: false,
    });
    expect(parseRunState('Running')).toMatchObject({
      label: 'Running',
      variant: 'info',
      isActive: true,
    });
    expect(parseRunState('Cancelled')).toMatchObject({
      label: 'Cancelled',
      variant: 'warning',
      isActive: false,
    });
  });

  it('classifies health statuses', () => {
    expect(classifyHealthStatus('Active')).toBe('healthy');
    expect(classifyHealthStatus('Green (:8090)')).toBe('healthy');
    expect(classifyHealthStatus('Offline (Sled fallback)')).toBe('degraded');
    expect(classifyHealthStatus('Disabled (Sled-only)')).toBe('degraded');
    expect(classifyHealthStatus('Error')).toBe('error');
  });

  it('extracts base namespace before last slash', () => {
    expect(extractBaseNamespace('payments/checkout/smoke')).toBe('payments/checkout');
    expect(extractBaseNamespace('api.orders')).toBe('api.orders');
    expect(extractBaseNamespace(undefined)).toBe('unknown');
  });

  it('computes metrics chart series and guards counter resets', () => {
    expect(computeMetricsChartSeries([])).toEqual([]);

    const series = computeMetricsChartSeries([
      {
        timestamp: 1000,
        cpu_usage: 12.34,
        memory_used: 100 * 1024 * 1024,
        memory_total: 1024 * 1024 * 1024,
        network_rx: 10_000,
        network_tx: 5_000,
        tasks_created: 1,
        tasks_completed: 1,
      },
      {
        timestamp: 1010,
        cpu_usage: 25.0,
        memory_used: 120 * 1024 * 1024,
        memory_total: 1024 * 1024 * 1024,
        network_rx: 30_480,
        network_tx: 2_000, // simulates counter reset
        tasks_created: 3,
        tasks_completed: 2,
      },
    ]);

    expect(series).toHaveLength(2);
    expect(series[0].netRxKbps).toBe(0);
    expect(series[0].netTxKbps).toBe(0);
    expect(series[1].cpuPct).toBe(25);
    expect(series[1].memoryMb).toBe(120);
    expect(series[1].memoryGb).toBe(0.12);
    expect(series[1].netRxKbps).toBeCloseTo(2, 2);
    expect(series[1].netTxKbps).toBe(0);
    expect(formatBytesAsGb(2 * 1024 * 1024 * 1024)).toBe('2.00 GB');
    expect(pickEvenlySpacedTicks(['01:00', '01:10', '01:20', '01:30', '01:40', '01:50', '02:00'], 5)).toEqual([
      '01:00',
      '01:20',
      '01:30',
      '01:50',
      '02:00',
    ]);
  });

  it('computes step success percentages and gradient styles for failed runs', () => {
    const baseRun: RunDetail = {
      run_id: 'r1',
      state: { Failed: 'step failed' },
      vu_stats: [
        {
          vu_id: 0,
          state: 'Failed',
          started_at: '2026-12-04T19:00:00Z',
          elapsed_ms: 100,
          steps_passed: 3,
          steps_failed: 1,
          avg_latency_ms: 10,
        },
      ],
    };

    expect(computeStepSuccessPct(baseRun)).toEqual({ passed: 3, total: 4, pct: 75 });
    expect(computeStepSuccessPct({ run_id: 'r2', state: { Failed: 'err' } })).toBeNull();

    const summaryOverride = {
      passed_steps: 1,
      total_steps: 4,
    } as RunSummary;
    expect(computeStepSuccessPct(baseRun, summaryOverride)).toEqual({
      passed: 1,
      total: 4,
      pct: 25,
    });

    expect(buildFailedGradientStyle(0)).toContain('linear-gradient');
    expect(buildFailedGradientStyle(50)).toContain('44%');
    expect(buildFailedGradientStyle(100)).toContain('78%');
  });

  it('maps circuit-breaker VU states to distinct badge variants and breakdown counts', () => {
    expect(vuStateToBadgeVariant('Skipped (CB)', 'info')).toBe('secondary');
    expect(vuStateToBadgeVariant('Aborted (CB)', 'info')).toBe('warning');
    expect(vuStateToBadgeVariant('Completed', 'info', 0)).toBe('success');
    expect(vuStateToBadgeVariant('Completed', 'info', 2)).toBe('warning');

    const cbRun: RunDetail = {
      run_id: 'cb-run-1',
      state: { Failed: 'Circuit breaker tripped' },
      vu_stats: [
        {
          vu_id: 0,
          state: 'Failed',
          started_at: '2026-12-24T19:00:00Z',
          elapsed_ms: 120,
          steps_passed: 1,
          steps_failed: 2,
          avg_latency_ms: 40,
        },
        {
          vu_id: 1,
          state: 'Aborted (CB)',
          started_at: '2026-12-24T19:00:00Z',
          elapsed_ms: 80,
          steps_passed: 2,
          steps_failed: 0,
          avg_latency_ms: 20,
        },
        {
          vu_id: 2,
          state: 'Skipped (CB)',
          started_at: '2026-12-24T19:00:01Z',
          elapsed_ms: 0,
          steps_passed: 0,
          steps_failed: 0,
          avg_latency_ms: 0,
        },
      ],
    };

    expect(computeVuPassFailBreakdown(cbRun)).toEqual({
      total: 3,
      completed: 0,
      stopped: 0,
      skippedCb: 1,
      abortedCb: 1,
      succeeded: 0,
      failed: 1,
      cancelled: 0,
      active: 0,
      pending: 0,
    });
  });
});
