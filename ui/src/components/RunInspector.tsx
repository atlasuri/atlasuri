import * as React from 'react';
import yaml from 'js-yaml';
import {
  AlertCircle,
  AlertTriangle,
  Ban,
  Check,
  Copy,
  GitBranch,
  Loader2,
  SlidersHorizontal,
  X,
} from 'lucide-react';
import { cancelRun, fetchRunResults, fetchRunShards, fetchRunSummary } from '@/api/client';
import type { RunDetail, RunShardRecord, RunSummary, StepResult } from '@/api/types';
import {
  LatencyPercentileIcon,
  ReplayTrafficIcon,
  StepTimeoutIcon,
  ThroughputRpsIcon,
  TrackMetricIcon,
  VuWorkerIcon,
  YamlDslIcon,
} from '@/components/icons/evento-icons';
import { RunStatusBadge } from '@/components/RunStatusBadge';
import { StepTimeline } from '@/components/StepTimeline';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import {
  formatBytes,
  formatDurationMs,
  formatTimestamp,
  parseRunState,
  vuStateToBadgeVariant,
} from '@/lib/format';
import { cn } from '@/lib/utils';

import type { ActiveTab } from '@/components/AppShell';

interface RunInspectorProps {
  run: RunDetail;
  allRuns: RunDetail[];
  onClose: () => void;
  onRunCancelled: () => void;
  onSelectRun: (runId: string) => void;
  onQuickReplay: (run: RunDetail) => void;
  isQuickReplaying?: boolean;
  onOpenReplayOverrides: (run: RunDetail) => void;
  onNavigateTab?: (tab: ActiveTab) => void;
}

export function RunInspector({
  run,
  allRuns,
  onClose,
  onRunCancelled,
  onSelectRun,
  onQuickReplay,
  isQuickReplaying = false,
  onOpenReplayOverrides,
  onNavigateTab,
}: RunInspectorProps) {
  const [summary, setSummary] = React.useState<RunSummary | null>(null);
  const [results, setResults] = React.useState<StepResult[]>([]);
  const [shards, setShards] = React.useState<RunShardRecord[]>([]);
  const [loadingResults, setLoadingResults] = React.useState(false);
  const [resultsError, setResultsError] = React.useState<string | null>(null);
  const [selectedVuId, setSelectedVuId] = React.useState<number | null>(null);
  const [defFormat, setDefFormat] = React.useState<'yaml' | 'json'>('yaml');
  const [copiedKey, setCopiedKey] = React.useState<string | null>(null);
  const [cancelOpen, setCancelOpen] = React.useState(false);
  const [cancelling, setCancelling] = React.useState(false);
  const [cancelError, setCancelError] = React.useState<string | null>(null);

  const stateInfo = parseRunState(run.state);

  React.useEffect(() => {
    const controller = new AbortController();
    setSummary(null);
    setResults([]);
    setShards([]);
    setResultsError(null);
    setLoadingResults(true);
    setCancelError(null);

    fetchRunSummary(run.run_id, controller.signal)
      .then((sum) => {
        if (!controller.signal.aborted) {
          setSummary(sum);
        }
      })
      .catch(() => {
        if (!controller.signal.aborted) {
          setSummary(null);
        }
      });

    fetchRunResults(run.run_id, controller.signal)
      .then((res) => {
        if (!controller.signal.aborted) {
          setResults(res);
          setLoadingResults(false);
        }
      })
      .catch((err) => {
        if (!controller.signal.aborted) {
          setResultsError(err instanceof Error ? err.message : 'Failed to load results');
          setLoadingResults(false);
        }
      });

    fetchRunShards(run.run_id, controller.signal)
      .then((list) => {
        if (!controller.signal.aborted) {
          setShards(list);
        }
      })
      .catch(() => {
        if (!controller.signal.aborted) {
          setShards([]);
        }
      });

    return () => controller.abort();
  }, [run.run_id]);

  const vuStatsList = React.useMemo(() => {
    if (summary?.vu_stats && summary.vu_stats.length > 0) return summary.vu_stats;
    if (run.vu_stats && run.vu_stats.length > 0) return run.vu_stats;
    return null;
  }, [summary?.vu_stats, run.vu_stats]);

  const configuredVus = run.plan?.config?.virtual_users ?? 0;

  React.useEffect(() => {
    if (vuStatsList && vuStatsList.length > 0) {
      setSelectedVuId((prev) =>
        prev !== null && vuStatsList.some((v) => v.vu_id === prev)
          ? prev
          : vuStatsList[0].vu_id,
      );
    } else if (configuredVus > 0) {
      setSelectedVuId((prev) => (prev !== null && prev < configuredVus ? prev : 0));
    } else {
      setSelectedVuId(null);
    }
  }, [run.run_id, vuStatsList, configuredVus]);

  const definitionText = React.useMemo(() => {
    if (!run.plan) return 'No plan data';
    if (defFormat === 'yaml') {
      try {
        return yaml.dump(run.plan);
      } catch {
        return JSON.stringify(run.plan, null, 2);
      }
    }
    return JSON.stringify(run.plan, null, 2);
  }, [run.plan, defFormat]);

  const handleCopy = async (key: string, value: string) => {
    try {
      await navigator.clipboard.writeText(value);
      setCopiedKey(key);
      window.setTimeout(() => setCopiedKey(null), 1500);
    } catch {
      // Clipboard may be unavailable in non-HTTPS contexts
    }
  };

  const handleConfirmCancel = async () => {
    setCancelling(true);
    setCancelError(null);
    try {
      await cancelRun(run.run_id);
      setCancelOpen(false);
      onRunCancelled();
    } catch (err) {
      setCancelError(err instanceof Error ? err.message : 'Failed to cancel run');
    } finally {
      setCancelling(false);
    }
  };

  const startedAt = summary?.started_at ?? run.started_at ?? null;
  const completedAt = summary?.completed_at ?? run.completed_at ?? null;
  const elapsedMs = summary?.elapsed_ms ?? run.elapsed_ms ?? null;
  const resources = summary?.resources ?? run.resources ?? null;
  const rules = summary?.business_rules ?? run.business_rules ?? [];
  const customMetrics = summary?.custom_metrics ?? [];
  const failures = summary?.failures ?? [];
  const rulesAndMetricsCount = rules.length + customMetrics.length + failures.length;
  const parentRunId =
    run.replayed_from_run_id ?? run.plan?.metadata?.replayed_from_run_id ?? null;
  const testCaseId =
    run.test_case_id ?? run.plan?.metadata?.test_case_id ?? null;
  const testCaseVersion =
    run.test_case_version ?? run.plan?.metadata?.test_case_version ?? null;
  const suiteRunId =
    run.suite_run_id ?? run.plan?.metadata?.suite_run_id ?? null;
  const scheduleId =
    run.schedule_id ?? run.plan?.metadata?.schedule_id ?? null;
  const childReplays = React.useMemo(
    () =>
      allRuns.filter(
        (candidate) =>
          (candidate.replayed_from_run_id ??
            candidate.plan?.metadata?.replayed_from_run_id) === run.run_id,
      ),
    [allRuns, run.run_id],
  );
  const canReplay = run.replayable !== false;

  return (
    <Card id="run-inspector">
      <CardHeader className="sticky top-14 z-20 rounded-t-lg border-b border-border bg-card/95 backdrop-blur-sm pb-4 space-y-3">
        <div className="flex flex-nowrap items-start justify-between gap-3">
          <div className="flex-1 min-w-0 space-y-1">
            <div className="flex flex-wrap items-center gap-2">
              <CardTitle id="inspector-title" className="text-base whitespace-nowrap">
                Run {run.run_id.substring(0, 8)}
              </CardTitle>
              <RunStatusBadge run={run} summary={summary} />
              <Button
                variant="ghost"
                size="sm"
                className="h-6 max-w-[220px] px-2 text-xs font-mono text-muted-foreground"
                onClick={() => handleCopy('run_id', run.run_id)}
                title="Copy full run_id"
              >
                {copiedKey === 'run_id' ? (
                  <>
                    <Check className="size-3 text-emerald-500 shrink-0" />
                    <span>Copied</span>
                  </>
                ) : (
                  <>
                    <Copy className="size-3 shrink-0" />
                    <span className="truncate">{run.run_id}</span>
                  </>
                )}
              </Button>
            </div>
            <p id="inspector-subtitle" className="text-xs text-muted-foreground truncate flex items-center gap-2">
              <span>
                Namespace:{' '}
                <span className="font-medium text-foreground">{run.plan?.namespace ?? 'unknown'}</span>
              </span>
              <Badge variant="outline" className="h-5 text-[10px] font-mono">
                env: {run.plan?.config?.env ?? 'default'}
              </Badge>
            </p>
            <p id="inspector-time" className="text-xs text-muted-foreground">
              Submitted: {formatTimestamp(run.plan?.metadata?.submitted_at)} · Result:{' '}
              <span className="font-semibold text-foreground">{stateInfo.detail}</span>
            </p>
            {(parentRunId || childReplays.length > 0 || testCaseId || suiteRunId || scheduleId) && (
              <div className="flex flex-wrap items-center gap-2 pt-1 text-xs">
                {testCaseId && (
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-6 px-2 text-[11px] font-mono"
                    onClick={() => onNavigateTab?.('testcases')}
                  >
                    Test Case {testCaseId.substring(0, 8)}
                    {testCaseVersion ? ` v${testCaseVersion}` : ''}
                  </Button>
                )}
                {suiteRunId && (
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-6 px-2 text-[11px] font-mono"
                    onClick={() => onNavigateTab?.('testcases')}
                  >
                    Suite Run {suiteRunId.substring(0, 8)}
                  </Button>
                )}
                {scheduleId && (
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-6 px-2 text-[11px] font-mono"
                    onClick={() => onNavigateTab?.('testcases')}
                  >
                    Schedule {scheduleId.substring(0, 8)}
                  </Button>
                )}
                {parentRunId && (
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-6 px-2 text-[11px] font-mono"
                    onClick={() => onSelectRun(parentRunId)}
                  >
                    <GitBranch className="size-3 text-sky-500" />
                    Replayed from {parentRunId.substring(0, 8)}
                  </Button>
                )}
                {childReplays.length > 0 && (
                  <div className="flex flex-wrap items-center gap-1.5">
                    <span className="text-[11px] text-muted-foreground inline-flex items-center gap-1">
                      <ReplayTrafficIcon className="size-3" />
                      Replays ({childReplays.length}):
                    </span>
                    {childReplays.map((child) => (
                      <Button
                        key={child.run_id}
                        type="button"
                        variant="secondary"
                        size="sm"
                        className="h-6 px-2 text-[11px] font-mono"
                        onClick={() => onSelectRun(child.run_id)}
                      >
                        {child.run_id.substring(0, 8)}
                      </Button>
                    ))}
                  </div>
                )}
              </div>
            )}
          </div>

          <div className="shrink-0 flex flex-nowrap items-center gap-1.5">
            <Tooltip>
              <TooltipTrigger asChild>
                <span className="inline-flex">
                  <Button
                    variant="outline"
                    size="sm"
                    disabled={!canReplay || isQuickReplaying}
                    className={cn(
                      'whitespace-nowrap transition-colors',
                      canReplay
                        ? 'border-orange-500/50 bg-orange-500/15 text-orange-600 dark:text-orange-400 hover:bg-orange-500 hover:text-white hover:border-orange-500'
                        : 'bg-muted/30 text-muted-foreground/40 border-border/40 opacity-50 cursor-not-allowed',
                    )}
                    onClick={() => onQuickReplay(run)}
                  >
                    {isQuickReplaying ? (
                      <Loader2 className="size-3.5 animate-spin" />
                    ) : (
                      <ReplayTrafficIcon className="size-3.5" />
                    )}
                    <span>{isQuickReplaying ? 'Replaying...' : 'Replay'}</span>
                  </Button>
                </span>
              </TooltipTrigger>
              <TooltipContent>
                {canReplay
                  ? 'Re-run immediately with original settings'
                  : 'Legacy run has no persisted YAML script'}
              </TooltipContent>
            </Tooltip>

            <Tooltip>
              <TooltipTrigger asChild>
                <span className="inline-flex">
                  <Button
                    variant="outline"
                    size="icon"
                    disabled={!canReplay || isQuickReplaying}
                    aria-label="Replay with overrides"
                    className={cn(
                      'size-8',
                      canReplay
                        ? 'border-border hover:border-orange-500/50 hover:text-orange-500'
                        : 'bg-muted/30 text-muted-foreground/40 border-border/40 opacity-50 cursor-not-allowed',
                    )}
                    onClick={() => onOpenReplayOverrides(run)}
                  >
                    <SlidersHorizontal className="size-3.5" />
                  </Button>
                </span>
              </TooltipTrigger>
              <TooltipContent>
                {canReplay
                  ? 'Replay with config or variable overrides'
                  : 'Legacy run has no persisted YAML script'}
              </TooltipContent>
            </Tooltip>

            {stateInfo.isActive && (
              <Button
                variant="destructive"
                size="sm"
                className="whitespace-nowrap"
                onClick={() => setCancelOpen(true)}
              >
                <Ban className="size-3.5" />
                Cancel Run
              </Button>
            )}

            <Button
              variant="ghost"
              size="icon"
              className="size-8 shrink-0"
              onClick={onClose}
              aria-label="Close inspector"
              title="Close detail view"
            >
              <X className="size-4" />
            </Button>
          </div>
        </div>

        {stateInfo.isFailed && (
          <Alert variant="destructive">
            <AlertCircle className="size-4" />
            <AlertTitle>Run Failed</AlertTitle>
            <AlertDescription className="font-mono break-words">
              {stateInfo.detail}
            </AlertDescription>
          </Alert>
        )}

        {(summary?.step_traces_truncated || run.step_traces_truncated) && (
          <Alert id="run-traces-truncated-alert" variant="warning">
            <AlertTriangle className="size-4" />
            <AlertTitle>Step Trace Cap Reached (10,000 Rows)</AlertTitle>
            <AlertDescription>
              Persisted step traces were capped for this run. Full HDRHistogram latencies and
              custom metrics remain accurate.
            </AlertDescription>
          </Alert>
        )}
      </CardHeader>

      <CardContent className="pt-4 space-y-5">
        {/* Operational Telemetry Strip */}
        <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
          <div
            id="run-duration-card"
            className="rounded-lg border border-border bg-muted/30 p-3.5 space-y-1"
          >
            <div className="flex items-center gap-1.5 text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
              <StepTimeoutIcon className="size-3.5" />
              Run Duration
            </div>
            <div id="ops-duration-val" className="text-lg font-bold tabular-nums">
              {formatDurationMs(elapsedMs)}
            </div>
            <div id="ops-duration-sub" className="text-[11px] text-muted-foreground leading-relaxed">
              <div>Started: {formatTimestamp(startedAt)}</div>
              <div>Completed: {formatTimestamp(completedAt)}</div>
            </div>
          </div>

          <div
            id="run-throughput-card"
            className="rounded-lg border border-border bg-muted/30 p-3.5 space-y-1"
          >
            <div className="flex items-center gap-1.5 text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
              <ThroughputRpsIcon className="size-3.5" />
              Throughput &amp; Latency
            </div>
            <div id="ops-throughput-val" className="text-lg font-bold tabular-nums">
              {summary
                ? summary.throughput_steps_per_sec !== null &&
                  summary.throughput_steps_per_sec !== undefined
                  ? `${Number(summary.throughput_steps_per_sec).toFixed(2)} steps/s`
                  : `${summary.total_steps} steps`
                : '—'}
            </div>
            <div
              id="ops-throughput-sub"
              className="text-[11px] text-muted-foreground leading-relaxed tabular-nums"
            >
              {summary ? (
                <>
                  <div>
                    {!!summary.skipped_steps && <div>Skipped {summary.skipped_steps}
                      {Object.entries(summary.skip_reasons ?? {}).map(([reason, count]) => <div key={reason}>{reason} ({count})</div>)}
                    </div>}
                    Total: {summary.total_steps} | Pass:{' '}
                    <span className="text-emerald-600 dark:text-emerald-400 font-medium">
                      {summary.passed_steps}
                    </span>{' '}
                    | Fail:{' '}
                    <span className="text-rose-600 dark:text-rose-400 font-medium">
                      {summary.failed_steps}
                    </span>{' '}
                    (unrecovered: {summary.unrecovered_failures}) | Err:{' '}
                    {(Number(summary.error_rate || 0) * 100).toFixed(1)}%
                  </div>
                  <div>
                    Latency (ms): min {summary.min_latency_ms} / avg{' '}
                    {Number(summary.avg_latency_ms || 0).toFixed(1)} / p50{' '}
                    {summary.p50_latency_ms} / p95 {summary.p95_latency_ms} / p99{' '}
                    {summary.p99_latency_ms} / max {summary.max_latency_ms}
                  </div>
                </>
              ) : (
                'Summary telemetry unavailable'
              )}
            </div>
          </div>

          <div
            id="run-resources-card"
            className="rounded-lg border border-border bg-muted/30 p-3.5 space-y-1"
          >
            <div className="flex items-center gap-1.5 text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
              <LatencyPercentileIcon className="size-3.5" />
              Resource Usage
            </div>
            <div id="ops-resources-val" className="text-lg font-bold tabular-nums">
              {resources && (resources.samples > 0 || resources.peak_rss_mb > 0)
                ? `Peak ${Number(resources.peak_rss_mb || 0).toFixed(1)} MB | ${Number(resources.peak_cpu_pct || 0).toFixed(1)}% CPU`
                : '—'}
            </div>
            <div
              id="ops-resources-sub"
              className="text-[11px] text-muted-foreground leading-relaxed tabular-nums"
            >
              {resources && (resources.samples > 0 || resources.peak_rss_mb > 0) ? (
                <>
                  <div>
                    CPU avg/peak: {Number(resources.avg_cpu_pct || 0).toFixed(1)}% /{' '}
                    {Number(resources.peak_cpu_pct || 0).toFixed(1)}%
                  </div>
                  <div>
                    Mem avg/peak: {Number(resources.avg_rss_mb || 0).toFixed(1)} /{' '}
                    {Number(resources.peak_rss_mb || 0).toFixed(1)} MB
                  </div>
                  <div>
                    Net RX/TX: {formatBytes(resources.net_rx_bytes)} /{' '}
                    {formatBytes(resources.net_tx_bytes)} ({resources.samples || 0} samples)
                  </div>
                </>
              ) : (
                'Resource samples not recorded'
              )}
            </div>
          </div>
        </div>

        {/* Resolved Global Variables Audit Snapshot */}
        {(() => {
          const resolvedGlobals =
            summary?.resolved_global_variables ?? run.resolved_global_variables ?? {};
          const secretVarNames =
            summary?.secret_variable_names ?? run.secret_variable_names ?? [];
          const globalEntries = Object.entries(resolvedGlobals);
          if (globalEntries.length === 0 && secretVarNames.length === 0) {
            return null;
          }
          return (
            <div
              id="run-resolved-globals-card"
              className="rounded-lg border border-border bg-muted/30 p-3.5 space-y-2"
            >
              <div className="text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
                Resolved Global Variables
              </div>
              <div className="flex flex-wrap gap-1.5">
                {globalEntries.map(([k, v]) => (
                  <Badge key={k} variant="outline" className="font-mono text-[11px]">
                    {k}={typeof v === 'string' ? v : JSON.stringify(v)}
                  </Badge>
                ))}
                {secretVarNames.map((name) => (
                  <Badge key={`secret-${name}`} variant="secondary" className="font-mono text-[11px]">
                    {name}=[REDACTED]
                  </Badge>
                ))}
              </div>
            </div>
          );
        })()}

        {/* Per-Worker Shard Breakdown */}
        {shards.length > 0 && (
          <div
            id="run-shards-breakdown"
            className="rounded-lg border border-border bg-muted/30 p-3.5 space-y-2"
          >
            <div className="text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
              Worker Shard Breakdown ({shards.length})
            </div>
            <div className="rounded-md border border-border overflow-hidden bg-background">
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Shard</TableHead>
                    <TableHead>Worker</TableHead>
                    <TableHead>VU Range</TableHead>
                    <TableHead>Status</TableHead>
                    <TableHead>Details</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {shards.map((shard) => (
                    <TableRow key={shard.shard_id}>
                      <TableCell className="font-mono text-xs tabular-nums">
                        #{shard.shard_index} / {shard.total_shards}
                      </TableCell>
                      <TableCell className="font-mono text-xs">
                        {shard.worker_id ?? shard.target_worker_id ?? 'unassigned'}
                      </TableCell>
                      <TableCell className="font-mono text-xs tabular-nums">
                        {shard.vu_start}..{shard.vu_end}
                      </TableCell>
                      <TableCell>
                        <Badge
                          variant={
                            shard.status === 'Completed'
                              ? 'success'
                              : shard.status === 'Failed'
                                ? 'destructive'
                                : 'outline'
                          }
                        >
                          {shard.status}
                        </Badge>
                      </TableCell>
                      <TableCell className="text-xs text-muted-foreground font-mono">
                        {shard.error_message ?? '—'}
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </div>
          </div>
        )}

        {/* Tabbed Inspector */}
        <Tabs defaultValue="timeline">
          <TabsList className="w-full justify-start overflow-x-auto">
            <TabsTrigger value="timeline">
              <VuWorkerIcon className="size-3.5" />
              VU Instances &amp; Timeline
            </TabsTrigger>
            <TabsTrigger value="rules">
              <TrackMetricIcon className="size-3.5" />
              Business Rules &amp; Metrics
              {rulesAndMetricsCount > 0 && (
                <Badge variant="secondary" className="ml-1 px-1.5 py-0 text-[10px]">
                  {rulesAndMetricsCount}
                </Badge>
              )}
            </TabsTrigger>
            <TabsTrigger value="definition">
              <YamlDslIcon className="size-3.5" />
              Test Definition
            </TabsTrigger>
          </TabsList>

          <TabsContent value="timeline" className="space-y-4">
            <div className="rounded-lg border border-border overflow-hidden">
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>VU ID</TableHead>
                    <TableHead>State</TableHead>
                    <TableHead>Duration</TableHead>
                    <TableHead>Steps (Pass / Fail)</TableHead>
                    <TableHead>Avg Latency</TableHead>
                    <TableHead className="min-w-[100px]">Progress</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody id="vu-table-body">
                  {vuStatsList ? (
                    vuStatsList.map((vu) => {
                      const totalSteps = (vu.steps_passed || 0) + (vu.steps_failed || 0);
                      const passPct =
                        totalSteps > 0
                          ? (vu.steps_passed / totalSteps) * 100
                          : vu.state === 'Completed'
                            ? 100
                            : 0;
                      const failPct =
                        totalSteps > 0
                          ? (vu.steps_failed / totalSteps) * 100
                          : vu.state === 'Failed' || vu.state === 'TimedOut'
                            ? 100
                            : 0;
                      const isSelected = selectedVuId === vu.vu_id;

                      return (
                        <TableRow
                          key={vu.vu_id}
                          data-state={isSelected ? 'selected' : undefined}
                          className="cursor-pointer"
                          onClick={() => setSelectedVuId(vu.vu_id)}
                        >
                          <TableCell className="font-medium tabular-nums">
                            VU {vu.vu_id}
                          </TableCell>
                          <TableCell>
                            <Badge variant={vuStateToBadgeVariant(vu.state, stateInfo.variant)}>
                              {vu.state}
                            </Badge>
                          </TableCell>
                          <TableCell className="tabular-nums">
                            {formatDurationMs(vu.elapsed_ms)}
                          </TableCell>
                          <TableCell className="tabular-nums">
                            <span className="text-emerald-600 dark:text-emerald-400 font-medium">
                              {vu.steps_passed}
                            </span>{' '}
                            /{' '}
                            <span className="text-rose-600 dark:text-rose-400 font-medium">
                              {vu.steps_failed}
                            </span>
                          </TableCell>
                          <TableCell className="tabular-nums">
                            {Number(vu.avg_latency_ms || 0).toFixed(1)} ms
                          </TableCell>
                          <TableCell>
                            <div className="h-2 w-full rounded-full bg-muted overflow-hidden flex">
                              <div
                                className="h-full bg-emerald-500"
                                style={{ width: `${passPct.toFixed(1)}%` }}
                              />
                              <div
                                className="h-full bg-rose-500"
                                style={{ width: `${failPct.toFixed(1)}%` }}
                              />
                            </div>
                          </TableCell>
                        </TableRow>
                      );
                    })
                  ) : configuredVus > 0 ? (
                    Array.from({ length: configuredVus }, (_, idx) => (
                      <TableRow
                        key={idx}
                        data-state={selectedVuId === idx ? 'selected' : undefined}
                        className="cursor-pointer"
                        onClick={() => setSelectedVuId(idx)}
                      >
                        <TableCell className="font-medium tabular-nums">VU {idx}</TableCell>
                        <TableCell>
                          <Badge variant={stateInfo.variant}>{stateInfo.label}</Badge>
                        </TableCell>
                        <TableCell>—</TableCell>
                        <TableCell>—</TableCell>
                        <TableCell>—</TableCell>
                        <TableCell>
                          <div className="h-2 w-full rounded-full bg-muted overflow-hidden">
                            <div
                              className={cn(
                                'h-full w-full',
                                stateInfo.isFailed ? 'bg-rose-500' : 'bg-emerald-500',
                              )}
                            />
                          </div>
                        </TableCell>
                      </TableRow>
                    ))
                  ) : (
                    <TableRow>
                      <TableCell colSpan={6} className="text-xs text-muted-foreground">
                        No virtual user instances recorded.
                      </TableCell>
                    </TableRow>
                  )}
                </TableBody>
              </Table>
            </div>

            {selectedVuId !== null && (
              <StepTimeline
                vuId={selectedVuId}
                plan={run.plan}
                results={results}
                loading={loadingResults}
                error={resultsError}
              />
            )}
          </TabsContent>

          <TabsContent value="rules" className="space-y-5">
            {rules.length === 0 && customMetrics.length === 0 && failures.length === 0 ? (
              <div className="rounded-lg border border-dashed border-border p-6 text-center text-xs text-muted-foreground">
                No business rules, custom metrics, or failure records captured for this run.
              </div>
            ) : (
              <>
                {rules.length > 0 && (
                  <div className="space-y-2.5">
                    <h4 className="text-sm font-semibold">Business Rules</h4>
                    <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
                      {rules.map((br) => {
                        const actualStr =
                          br.actual_value !== null && br.actual_value !== undefined
                            ? Number(br.actual_value).toFixed(4)
                            : 'err';
                        const targetStr =
                          br.threshold !== null && br.threshold !== undefined
                            ? ` ${br.operator || '>='} ${br.threshold}`
                            : '';
                        return (
                          <div
                            key={br.name}
                            className="rounded-lg border border-border bg-muted/25 p-3 space-y-1.5"
                          >
                            <div className="flex items-center justify-between gap-2">
                              <span className="text-xs font-semibold">{br.name}</span>
                              <Badge variant={br.passed ? 'success' : 'destructive'}>
                                {br.passed ? 'PASS' : 'FAIL'}
                              </Badge>
                            </div>
                            <div className="text-xs font-mono text-muted-foreground">
                              {actualStr}
                              {targetStr}
                            </div>
                            <div className="text-[11px] font-mono text-muted-foreground truncate">
                              expr: {br.actual_expr}
                            </div>
                            {br.error && (
                              <div className="text-[11px] text-rose-500 font-mono">
                                {br.error}
                              </div>
                            )}
                          </div>
                        );
                      })}
                    </div>
                  </div>
                )}

                {customMetrics.length > 0 && (
                  <div className="space-y-2.5">
                    <h4 className="text-sm font-semibold">Custom Metrics</h4>
                    <div className="rounded-lg border border-border overflow-hidden">
                      <Table>
                        <TableHeader>
                          <TableRow>
                            <TableHead>Metric</TableHead>
                            <TableHead>Count</TableHead>
                            <TableHead>Sum</TableHead>
                            <TableHead>Avg</TableHead>
                            <TableHead>Rate</TableHead>
                            <TableHead>Min</TableHead>
                            <TableHead>Max</TableHead>
                          </TableRow>
                        </TableHeader>
                        <TableBody>
                          {customMetrics.map((cm) => (
                            <React.Fragment key={cm.name}>
                              <TableRow>
                                <TableCell className="font-medium">{cm.name}</TableCell>
                                <TableCell className="tabular-nums">{cm.count}</TableCell>
                                <TableCell className="tabular-nums">
                                  {Number(cm.sum).toFixed(2)}
                                </TableCell>
                                <TableCell className="tabular-nums">
                                  {Number(cm.avg).toFixed(4)}
                                </TableCell>
                                <TableCell className="tabular-nums">
                                  {cm.rate !== null && cm.rate !== undefined
                                    ? `${(Number(cm.rate) * 100).toFixed(1)}%`
                                    : '—'}
                                </TableCell>
                                <TableCell className="tabular-nums">
                                  {Number(cm.min).toFixed(2)}
                                </TableCell>
                                <TableCell className="tabular-nums">
                                  {Number(cm.max).toFixed(2)}
                                </TableCell>
                              </TableRow>
                              {cm.by_dimension?.map((dim, idx) => (
                                <TableRow key={`${cm.name}-dim-${idx}`} className="bg-muted/20">
                                  <TableCell className="pl-6 text-xs font-mono text-muted-foreground">
                                    {Object.entries(dim.dimensions)
                                      .map(([k, v]) => `${k}=${v}`)
                                      .join(', ')}
                                  </TableCell>
                                  <TableCell className="text-xs tabular-nums">{dim.count}</TableCell>
                                  <TableCell className="text-xs tabular-nums">
                                    {Number(dim.sum).toFixed(2)}
                                  </TableCell>
                                  <TableCell className="text-xs tabular-nums">
                                    {Number(dim.avg).toFixed(4)}
                                  </TableCell>
                                  <TableCell className="text-xs tabular-nums">
                                    {dim.rate !== null && dim.rate !== undefined
                                      ? `${(Number(dim.rate) * 100).toFixed(1)}%`
                                      : '—'}
                                  </TableCell>
                                  <TableCell className="text-xs tabular-nums">
                                    {Number(dim.min).toFixed(2)}
                                  </TableCell>
                                  <TableCell className="text-xs tabular-nums">
                                    {Number(dim.max).toFixed(2)}
                                  </TableCell>
                                </TableRow>
                              ))}
                            </React.Fragment>
                          ))}
                        </TableBody>
                      </Table>
                    </div>
                  </div>
                )}

                {failures.length > 0 && (
                  <div className="space-y-2.5">
                    <h4 className="text-sm font-semibold">Recorded Failures</h4>
                    <div className="rounded-lg border border-border overflow-hidden">
                      <Table>
                        <TableHeader>
                          <TableRow>
                            <TableHead>Step</TableHead>
                            <TableHead>VU</TableHead>
                            <TableHead>Attempt</TableHead>
                            <TableHead>Reason</TableHead>
                          </TableRow>
                        </TableHeader>
                        <TableBody>
                          {failures.map((f, idx) => (
                            <TableRow key={`${f.task_id}-${f.vu_id}-${idx}`}>
                              <TableCell className="font-medium">{f.step_name}</TableCell>
                              <TableCell className="tabular-nums">VU {f.vu_id}</TableCell>
                              <TableCell className="tabular-nums">#{f.retry_attempt}</TableCell>
                              <TableCell className="font-mono text-xs text-rose-500 break-words">
                                {f.reason}
                              </TableCell>
                            </TableRow>
                          ))}
                        </TableBody>
                      </Table>
                    </div>
                  </div>
                )}
              </>
            )}
          </TabsContent>

          <TabsContent value="definition" className="space-y-3">
            <div className="flex items-center justify-between gap-2">
              <div className="inline-flex rounded-md border border-border p-0.5 bg-muted/40">
                <Button
                  variant={defFormat === 'yaml' ? 'secondary' : 'ghost'}
                  size="sm"
                  className="h-7 px-2.5 text-xs"
                  onClick={() => setDefFormat('yaml')}
                >
                  YAML
                </Button>
                <Button
                  variant={defFormat === 'json' ? 'secondary' : 'ghost'}
                  size="sm"
                  className="h-7 px-2.5 text-xs"
                  onClick={() => setDefFormat('json')}
                >
                  JSON
                </Button>
              </div>
              <Button
                variant="outline"
                size="sm"
                onClick={() => handleCopy('definition', definitionText)}
              >
                {copiedKey === 'definition' ? (
                  <>
                    <Check className="size-3.5 text-emerald-500" />
                    Copied
                  </>
                ) : (
                  <>
                    <Copy className="size-3.5" />
                    Copy {defFormat.toUpperCase()}
                  </>
                )}
              </Button>
            </div>
            <pre
              id="yaml-content"
              className="rounded-lg border border-border bg-muted/30 p-3.5 font-mono text-xs overflow-x-auto max-h-[520px] whitespace-pre-wrap break-words"
            >
              {definitionText}
            </pre>
          </TabsContent>
        </Tabs>
      </CardContent>

      <Dialog open={cancelOpen} onOpenChange={setCancelOpen}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Cancel Active Test Run?</DialogTitle>
            <DialogDescription>
              This sends a cancellation request for run{' '}
              <code className="font-mono text-xs">{run.run_id}</code>. Active virtual users will
              stop on their next checkpoint.
            </DialogDescription>
          </DialogHeader>
          {cancelError && (
            <Alert variant="destructive">
              <AlertCircle className="size-4" />
              <AlertTitle>Cancellation Failed</AlertTitle>
              <AlertDescription>{cancelError}</AlertDescription>
            </Alert>
          )}
          <DialogFooter>
            <Button variant="outline" onClick={() => setCancelOpen(false)} disabled={cancelling}>
              Keep Running
            </Button>
            <Button variant="destructive" onClick={handleConfirmCancel} disabled={cancelling}>
              {cancelling ? 'Cancelling...' : 'Confirm Cancel'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </Card>
  );
}
