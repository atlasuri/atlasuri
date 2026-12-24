import type {
  FailureGroup,
  RunDetail,
  RunState,
  RunSummary,
  SystemMetricSnapshot,
} from '@/api/types';

export interface StepProgressInfo {
  pct: number;
  passed: number;
  total: number;
}

export interface VuPassFailBreakdown {
  total: number;
  completed: number;
  stopped: number;
  skippedCb: number;
  abortedCb: number;
  succeeded: number;
  failed: number;
  cancelled: number;
  active: number;
  pending: number;
}

export type BadgeVariant =
  | 'default'
  | 'secondary'
  | 'outline'
  | 'success'
  | 'warning'
  | 'destructive'
  | 'info';

export interface ParsedRunState {
  label: string;
  detail: string;
  variant: BadgeVariant;
  isFailed: boolean;
  isActive: boolean;
}

export type HealthTone = 'healthy' | 'degraded' | 'error';

export interface MetricsChartPoint {
  time: string;
  timestamp: number;
  cpuPct: number;
  memoryMb: number;
  memoryGb: number;
  netRxKbps: number;
  netTxKbps: number;
  tasksCreated: number;
  tasksCompleted: number;
}

export function formatDurationMs(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || Number.isNaN(Number(ms))) {
    return '—';
  }
  const n = Number(ms);
  if (n < 1000) return `${Math.round(n)} ms`;
  if (n < 60_000) return `${(n / 1000).toFixed(2)} s`;
  const mins = Math.floor(n / 60_000);
  const secs = ((n % 60_000) / 1000).toFixed(1);
  return `${mins}m ${secs}s`;
}

export function formatUptime(seconds: number | null | undefined): string {
  if (seconds === null || seconds === undefined || Number.isNaN(Number(seconds))) {
    return '0s';
  }
  const total = Math.max(0, Math.floor(seconds));
  const days = Math.floor(total / 86_400);
  const hours = Math.floor((total % 86_400) / 3600);
  const mins = Math.floor((total % 3600) / 60);
  const secs = total % 60;

  if (days > 0) return `${days}d ${hours}h ${mins}m`;
  if (hours > 0) return `${hours}h ${mins}m ${secs}s`;
  if (mins > 0) return `${mins}m ${secs}s`;
  return `${secs}s`;
}

export function formatEtaMs(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || Number.isNaN(Number(ms))) {
    return '—';
  }
  const n = Math.max(0, Number(ms));
  if (n < 1000) return '< 1s';
  const totalSecs = Math.ceil(n / 1000);
  const hours = Math.floor(totalSecs / 3600);
  const mins = Math.floor((totalSecs % 3600) / 60);
  const secs = totalSecs % 60;
  if (hours > 0) return `${hours}h ${mins}m`;
  if (mins > 0) return `${mins}m ${secs}s`;
  return `${secs}s`;
}

export function formatAgeSeconds(
  iso: string | null | undefined,
  nowMs: number = Date.now(),
): string {
  if (!iso) return '—';
  const ts = new Date(iso).getTime();
  if (Number.isNaN(ts)) return '—';
  const secs = Math.max(0, Math.floor((nowMs - ts) / 1000));
  if (secs < 2) return 'just now';
  if (secs < 60) return `${secs}s ago`;
  const mins = Math.floor(secs / 60);
  if (mins < 60) return `${mins}m ago`;
  const hours = Math.floor(mins / 60);
  return `${hours}h ago`;
}

export function formatBytes(bytes: number | null | undefined): string {
  if (bytes === null || bytes === undefined || Number.isNaN(Number(bytes))) {
    return '—';
  }
  const b = Number(bytes);
  if (b < 1024) return `${b} B`;
  if (b < 1024 * 1024) return `${(b / 1024).toFixed(1)} KB`;
  if (b < 1024 * 1024 * 1024) return `${(b / (1024 * 1024)).toFixed(2)} MB`;
  return `${(b / (1024 * 1024 * 1024)).toFixed(2)} GB`;
}

export function formatBytesAsGb(bytes: number | null | undefined): string {
  if (bytes === null || bytes === undefined || Number.isNaN(Number(bytes))) {
    return '0.00 GB';
  }
  const gb = Number(bytes) / (1024 * 1024 * 1024);
  return `${gb.toFixed(2)} GB`;
}

export function pickEvenlySpacedTicks(labels: string[], targetCount = 5): string[] {
  const unique = Array.from(new Set(labels));
  if (unique.length <= targetCount) {
    return unique;
  }
  const count = Math.max(2, Math.min(5, targetCount));
  const ticks: string[] = [];
  for (let i = 0; i < count; i += 1) {
    const idx = Math.round((i * (unique.length - 1)) / (count - 1));
    const val = unique[idx];
    if (ticks[ticks.length - 1] !== val) {
      ticks.push(val);
    }
  }
  return ticks;
}

export function formatJsonOrText(val: unknown): string {
  if (val === null || val === undefined) return '';
  if (typeof val === 'string') return val;
  return JSON.stringify(val, null, 2);
}

export function formatTimestamp(iso: string | null | undefined): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString();
}

export function formatRelativeTime(iso: string | null | undefined): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '—';
  const diffSec = Math.max(0, Math.floor((Date.now() - d.getTime()) / 1000));
  if (diffSec < 45) return 'Just now';
  const diffMin = Math.floor(diffSec / 60);
  if (diffMin < 60) return `${diffMin}m ago`;
  const diffHr = Math.floor(diffMin / 60);
  if (diffHr < 24) return `${diffHr}h ago`;
  const diffDay = Math.floor(diffHr / 24);
  if (diffDay < 7) return `${diffDay}d ago`;
  return d.toLocaleDateString(undefined, { month: 'short', day: 'numeric' });
}

export function parseRunState(state: RunState | string | null | undefined): ParsedRunState {
  if (state === 'Completed') {
    return {
      label: 'Completed',
      detail: 'Success',
      variant: 'success',
      isFailed: false,
      isActive: false,
    };
  }
  if (typeof state === 'object' && state !== null && 'Failed' in state) {
    return {
      label: 'Failed',
      detail: `Failed: ${state.Failed}`,
      variant: 'destructive',
      isFailed: true,
      isActive: false,
    };
  }
  if (state === 'Cancelled') {
    return {
      label: 'Cancelled',
      detail: 'Cancelled',
      variant: 'warning',
      isFailed: false,
      isActive: false,
    };
  }
  if (state === 'Queued') {
    return {
      label: 'Queued',
      detail: 'Queued (waiting for capacity)',
      variant: 'info',
      isFailed: false,
      isActive: true,
    };
  }
  const raw = typeof state === 'string' ? state : JSON.stringify(state);
  const isActive =
    raw === 'Submitted' ||
    raw === 'Compiling' ||
    raw === 'Pending' ||
    raw === 'Queued' ||
    raw === 'Running';
  return {
    label: raw,
    detail: raw,
    variant: 'info',
    isFailed: false,
    isActive,
  };
}

export function classifyHealthStatus(status: string): HealthTone {
  if (
    status === 'Green' ||
    status === 'Active' ||
    status === 'Healthy' ||
    status.startsWith('Green')
  ) {
    return 'healthy';
  }
  if (
    status.startsWith('Offline') ||
    status.startsWith('Degraded') ||
    status.startsWith('Disabled')
  ) {
    return 'degraded';
  }
  return 'error';
}

export function healthToneToBadgeVariant(tone: HealthTone): BadgeVariant {
  if (tone === 'healthy') return 'success';
  if (tone === 'degraded') return 'warning';
  return 'destructive';
}

export function vuStateToBadgeVariant(
  vuState: string | null | undefined,
  fallbackVariant: BadgeVariant,
  stepsFailed?: number | null,
): BadgeVariant {
  if (!vuState) return fallbackVariant;
  if (vuState === 'Completed') {
    return (stepsFailed ?? 0) > 0 ? 'warning' : 'success';
  }
  if (vuState === 'Stopped' || vuState === 'Skipped (CB)') return 'secondary';
  if (vuState === 'Aborted (CB)' || vuState === 'Cancelled') return 'warning';
  if (vuState === 'Failed' || vuState === 'TimedOut') return 'destructive';
  return 'info';
}

export function extractBaseNamespace(namespace: string | null | undefined): string {
  if (!namespace) return 'unknown';
  const parts = namespace.split('/');
  return parts.length > 1 ? parts.slice(0, -1).join('/') : namespace;
}

export function computeMetricsChartSeries(
  history: SystemMetricSnapshot[],
): MetricsChartPoint[] {
  return history.map((point, idx) => {
    let netRxKbps = 0;
    let netTxKbps = 0;
    if (idx > 0) {
      const prev = history[idx - 1];
      const dt = point.timestamp - prev.timestamp;
      if (dt > 0) {
        netRxKbps = Math.max(0, (point.network_rx - prev.network_rx) / 1024 / dt);
        netTxKbps = Math.max(0, (point.network_tx - prev.network_tx) / 1024 / dt);
      }
    }
    return {
      time: new Date(point.timestamp * 1000).toLocaleTimeString([], {
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
      }),
      timestamp: point.timestamp,
      cpuPct: Number(point.cpu_usage.toFixed(1)),
      memoryMb: Number((point.memory_used / 1024 / 1024).toFixed(1)),
      memoryGb: Number((point.memory_used / (1024 * 1024 * 1024)).toFixed(2)),
      netRxKbps: Number(netRxKbps.toFixed(2)),
      netTxKbps: Number(netTxKbps.toFixed(2)),
      tasksCreated: point.tasks_created,
      tasksCompleted: point.tasks_completed,
    };
  });
}

export function computeStepSuccessPct(
  run: RunDetail,
  summary?: RunSummary | null,
): StepProgressInfo | null {
  if (summary && summary.total_steps > 0) {
    return {
      passed: summary.passed_steps,
      total: summary.total_steps,
      pct: Math.round((summary.passed_steps / summary.total_steps) * 100),
    };
  }
  if (run.vu_stats && run.vu_stats.length > 0) {
    let passed = 0;
    let failed = 0;
    for (const vu of run.vu_stats) {
      passed += vu.steps_passed || 0;
      failed += vu.steps_failed || 0;
    }
    const total = passed + failed;
    if (total > 0) {
      return {
        passed,
        total,
        pct: Math.round((passed / total) * 100),
      };
    }
    return { passed: 0, total: 0, pct: 0 };
  }
  return null;
}

export function buildFailedGradientStyle(pct: number): string {
  const clamped = Math.max(0, Math.min(100, Math.round(pct)));
  if (clamped <= 0) {
    return 'linear-gradient(90deg, rgba(244, 63, 94, 0.12) 0%, rgba(244, 63, 94, 0.12) 100%)';
  }
  if (clamped >= 100) {
    return 'linear-gradient(90deg, rgba(16, 185, 129, 0.34) 0%, rgba(16, 185, 129, 0.28) 78%, rgba(244, 63, 94, 0.38) 100%)';
  }
  const greenStop = Math.max(0, clamped - 6);
  const redStop = Math.min(100, clamped + 6);
  return `linear-gradient(90deg, rgba(16, 185, 129, 0.34) 0%, rgba(16, 185, 129, 0.28) ${greenStop}%, rgba(244, 63, 94, 0.34) ${redStop}%, rgba(244, 63, 94, 0.26) 100%)`;
}

export function computeVuPassFailBreakdown(
  run: RunDetail,
  summary?: RunSummary | null,
): VuPassFailBreakdown | null {
  const vuStats =
    summary?.vu_stats && summary.vu_stats.length > 0
      ? summary.vu_stats
      : run.vu_stats && run.vu_stats.length > 0
        ? run.vu_stats
        : null;
  if (!vuStats) {
    if (summary?.progress?.vus) {
      const v = summary.progress.vus;
      return {
        total: v.total,
        completed: v.completed,
        stopped: v.stopped,
        skippedCb: v.skipped_cb ?? 0,
        abortedCb: v.aborted_cb ?? 0,
        succeeded: v.completed + v.stopped,
        failed: v.failed,
        cancelled: v.cancelled,
        active: v.active,
        pending: v.pending,
      };
    }
    return null;
  }

  let completed = 0;
  let stopped = 0;
  let skippedCb = 0;
  let abortedCb = 0;
  let failed = 0;
  let cancelled = 0;
  let active = 0;
  let pending = 0;
  for (const vu of vuStats) {
    if (vu.state === 'Completed') completed += 1;
    else if (vu.state === 'Stopped') stopped += 1;
    else if (vu.state === 'Skipped (CB)') skippedCb += 1;
    else if (vu.state === 'Aborted (CB)') abortedCb += 1;
    else if (vu.state === 'Failed' || vu.state === 'TimedOut') failed += 1;
    else if (vu.state === 'Cancelled') cancelled += 1;
    else if (vu.state === 'Pending') pending += 1;
    else active += 1;
  }
  return {
    total: vuStats.length,
    completed,
    stopped,
    skippedCb,
    abortedCb,
    succeeded: completed + stopped,
    failed,
    cancelled,
    active,
    pending,
  };
}

export function formatFailureHeadline(detail: string, maxLen = 180): string {
  const withoutPrefix = detail.startsWith('Failed: ') ? detail.slice('Failed: '.length) : detail;
  const singleLine = withoutPrefix.replace(/\s+/g, ' ').trim();
  if (!singleLine) return 'Run failed';
  if (singleLine.length <= maxLen) return singleLine;
  return `${singleLine.slice(0, Math.max(0, maxLen - 3)).trimEnd()}...`;
}

export function normalizeFailureSignatureClient(raw: string): string {
  let s = raw
    .split(/\r?\n/)
    .map((line) => line.trim())
    .find((line) => line.length > 0) ?? '';
  if (!s) return '';

  const multiIterMatch = s.match(
    /^VU\s+\d+\s+recorded\s+\d+\s+unrecovered step failure\(s\)\s+across\s+\d+\s+iteration\(s\);\s*last:\s*(.+)$/i,
  );
  if (multiIterMatch && multiIterMatch[1]) {
    s = multiIterMatch[1].trim();
  }

  s = s.replace(/^VU\s+\d+\s+iter\s+\d+\s+/i, '');
  s = s.replace(/^VU\s+\d+\s+(step\s+')/i, '$1');
  s = s.replace(/^VU\s+\d+\s+(timed out|failed)\b/i, 'VU $1');
  s = s.replace(/\btask\s+\d+\s+(panicked|was cancelled)\b/g, 'task <id> $1');
  s = s.replace(/\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b/g, '<uuid>');
  s = s.replace(/\b(\d{1,3}(?:\.\d{1,3}){3}):\d{2,5}\b/g, '$1:<port>');
  s = s.replace(/(\[[0-9a-fA-F:]+\]):\d{2,5}\b/g, '$1:<port>');
  s = s.replace(/\b(?:0x)?[0-9a-fA-F]{16,}\b/g, (m) => (/\d/.test(m) ? '<hex>' : m));
  s = s.replace(/\bVU\s+\d+\b/g, 'VU <id>');
  s = s.replace(/\bvu_id([=:])\s*\d+\b/g, 'vu_id$1<id>');
  s = s.replace(/\biter\s+\d+\b/gi, 'iter <n>');
  s = s.replace(/\biteration\s+\d+\b/gi, 'iteration <n>');
  s = s.replace(/\s+/g, ' ').trim();
  if (s.length > 300) {
    s = `${s.slice(0, 297).trimEnd()}...`;
  }
  return s;
}

export function deduplicateLegacyFailureString(raw: string): FailureGroup[] {
  const cleaned = raw.startsWith('Failed: ') ? raw.slice('Failed: '.length) : raw;
  const parts = cleaned
    .split(/\s*;\s+(?=(?:VU\s+\d+|Business rule\b|Circuit breaker\b|Shard\b|Data source\b|step\s+'))/)
    .map((p) => p.trim())
    .filter((p) => p.length > 0);
  const items = parts.length > 0 ? parts : [cleaned.trim()].filter((p) => p.length > 0);

  const grouped = new Map<
    string,
    {
      stepName: string | null;
      signature: string;
      count: number;
      vuIds: Set<number>;
      sampleMessage: string | null;
    }
  >();

  for (const item of items) {
    const vuMatches = [...item.matchAll(/\bVU\s+(\d+)\b/g)];
    const stepMatch = item.match(/\bstep\s+'([^']+)'/i);
    const stepName = stepMatch?.[1] ?? null;
    const signature = normalizeFailureSignatureClient(item) || 'Unknown error';
    const key = `${stepName ?? ''}\0${signature}`;
    let acc = grouped.get(key);
    if (!acc) {
      acc = {
        stepName,
        signature,
        count: 0,
        vuIds: new Set<number>(),
        sampleMessage: item !== signature ? item : null,
      };
      grouped.set(key, acc);
    }
    acc.count += 1;
    for (const m of vuMatches) {
      const id = Number(m[1]);
      if (!Number.isNaN(id)) acc.vuIds.add(id);
    }
  }

  return [...grouped.values()]
    .map((acc) => {
      const sortedVus = [...acc.vuIds].sort((a, b) => a - b);
      return {
        signature: acc.signature,
        step_name: acc.stepName,
        count: acc.count,
        affected_vu_count: sortedVus.length,
        sample_vu_ids: sortedVus.slice(0, 10),
        sample_message: acc.sampleMessage,
      };
    })
    .sort((a, b) => b.count - a.count || a.signature.localeCompare(b.signature));
}
