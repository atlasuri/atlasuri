import * as React from 'react';
import yaml from 'js-yaml';
import {
  AlertCircle,
  AlertTriangle,
  Ban,
  Check,
  ChevronDown,
  ChevronRight,
  Copy,
  GitBranch,
  Loader2,
  SlidersHorizontal,
  X,
} from 'lucide-react';
import {
  buildRunStreamUrl,
  cancelRun,
  fetchRunResults,
  fetchRunShards,
  fetchRunSummary,
} from '@/api/client';
import type {
  LiveStatsInterval,
  PollTimeoutDiagnostic,
  RunDetail,
  RunShardRecord,
  RunSummary,
  StepResult,
} from '@/api/types';
import {
  LatencyPercentileIcon,
  ReplayTrafficIcon,
  StepTimeoutIcon,
  ThroughputRpsIcon,
  TrackMetricIcon,
  VuWorkerIcon,
  YamlDslIcon,
} from '@/components/icons/atlasuri-icons';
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
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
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
  computeStepSuccessPct,
  computeVuPassFailBreakdown,
  deduplicateLegacyFailureString,
  formatAgeSeconds,
  formatBytes,
  formatDurationMs,
  formatEtaMs,
  formatFailureHeadline,
  formatTimestamp,
  parseRunState,
  vuStateToBadgeVariant,
} from '@/lib/format';
import { cn } from '@/lib/utils';

import type { ActiveTab } from '@/components/AppShell';

interface RunInspectorProps {
  run: RunDetail;
  allRuns: RunDetail[];
  defaultLiveInterval?: LiveStatsInterval;
  onClose: () => void;
  onRunCancelled: () => void;
  onRefreshRuns?: () => void;
  onSelectRun: (runId: string) => void;
  onQuickReplay: (run: RunDetail) => void;
  isQuickReplaying?: boolean;
  onOpenReplayOverrides: (run: RunDetail) => void;
  onNavigateTab?: (tab: ActiveTab) => void;
}

function intervalToMs(interval: LiveStatsInterval): number {
  if (interval === '5m') return 300_000;
  if (interval === '10m') return 600_000;
  return 60_000;
}

export function RunInspector({
  run,
  allRuns,
  defaultLiveInterval = '1m',
  onClose,
  onRunCancelled,
  onRefreshRuns,
  onSelectRun,
  onQuickReplay,
  isQuickReplaying = false,
  onOpenReplayOverrides,
  onNavigateTab,
}: RunInspectorProps) {
  const [summary, setSummary] = React.useState<RunSummary | null>(null);
  const [summaryError, setSummaryError] = React.useState<string | null>(null);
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
  const [liveInterval, setLiveInterval] = React.useState<LiveStatsInterval>(defaultLiveInterval);
  const [hasCustomInterval, setHasCustomInterval] = React.useState(false);
  const [streamState, setStreamState] = React.useState<
    'idle' | 'connecting' | 'live' | 'fallback_polling' | 'closed'
  >('idle');
  const [lastSnapshotMs, setLastSnapshotMs] = React.useState<number | null>(null);
  const [nowMs, setNowMs] = React.useState<number>(() => Date.now());
  const prevRunIdRef = React.useRef<string | null>(null);

  const stateInfo = parseRunState(run.state);

  React.useEffect(() => {
    if (!hasCustomInterval) {
      setLiveInterval(defaultLiveInterval);
    }
  }, [defaultLiveInterval, hasCustomInterval]);

  // Effect A (#30 fix): Fetch /summary, /results, and /shards on run switch OR state/completion transition.
  React.useEffect(() => {
    const controller = new AbortController();
    const isNewRun = prevRunIdRef.current !== run.run_id;
    prevRunIdRef.current = run.run_id;

    if (isNewRun) {
      setSummary(null);
      setResults([]);
      setShards([]);
      setLastSnapshotMs(null);
    }
    setSummaryError(null);
    setResultsError(null);
    setLoadingResults(true);
    setCancelError(null);

    fetchRunSummary(
      run.run_id,
      controller.signal,
      stateInfo.isActive ? { live: true, interval: liveInterval } : undefined,
    )
      .then((sum) => {
        if (!controller.signal.aborted) {
          setSummary(sum);
          setSummaryError(null);
          if (sum.snapshot_at) {
            const parsedTs = new Date(sum.snapshot_at).getTime();
            if (!Number.isNaN(parsedTs)) setLastSnapshotMs(parsedTs);
          } else if (sum.is_live) {
            setLastSnapshotMs(Date.now());
          }
        }
      })
      .catch((err) => {
        if (!controller.signal.aborted) {
          setSummaryError(err instanceof Error ? err.message : 'Failed to load run summary');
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
  }, [run.run_id, stateInfo.isActive, run.completed_at]);

  // Effect B (#27): Live SSE subscription with graceful polling fallback while run is active.
  React.useEffect(() => {
    if (!stateInfo.isActive) {
      setStreamState('idle');
      return;
    }

    let closed = false;
    let fallbackTimer: number | null = null;
    let es: EventSource | null = null;

    const startFallbackPolling = () => {
      if (closed || fallbackTimer !== null) return;
      setStreamState('fallback_polling');
      const pollMs = Math.min(intervalToMs(liveInterval), 15_000);
      fallbackTimer = window.setInterval(() => {
        if (closed) return;
        fetchRunSummary(run.run_id, undefined, { live: true, interval: liveInterval })
          .then((sum) => {
            if (closed) return;
            setSummary(sum);
            setSummaryError(null);
            setLastSnapshotMs(
              sum.snapshot_at ? new Date(sum.snapshot_at).getTime() || Date.now() : Date.now(),
            );
            if (sum.completed_at || sum.is_live === false) {
              onRefreshRuns?.();
            }
          })
          .catch((err) => {
            if (!closed) {
              setSummaryError(err instanceof Error ? err.message : 'Live summary poll failed');
            }
          });
      }, pollMs);
    };

    if (typeof EventSource !== 'undefined') {
      setStreamState('connecting');
      es = new EventSource(buildRunStreamUrl(run.run_id, liveInterval));
      es.addEventListener('snapshot', (ev) => {
        if (closed) return;
        try {
          const parsed = JSON.parse((ev as MessageEvent<string>).data) as RunSummary;
          setSummary(parsed);
          setSummaryError(null);
          setStreamState('live');
          setLastSnapshotMs(
            parsed.snapshot_at
              ? new Date(parsed.snapshot_at).getTime() || Date.now()
              : Date.now(),
          );
        } catch {
          // Ignore malformed SSE frame
        }
      });
      es.addEventListener('done', () => {
        if (closed) return;
        setStreamState('closed');
        es?.close();
        es = null;
        void fetchRunSummary(run.run_id)
          .then((finalSum) => {
            if (!closed) {
              setSummary(finalSum);
              setSummaryError(null);
            }
          })
          .catch(() => {});
        void fetchRunResults(run.run_id)
          .then((res) => {
            if (!closed) setResults(res);
          })
          .catch(() => {});
        void fetchRunShards(run.run_id)
          .then((list) => {
            if (!closed) setShards(list);
          })
          .catch(() => {});
        onRefreshRuns?.();
      });
      es.onerror = () => {
        if (closed) return;
        es?.close();
        es = null;
        startFallbackPolling();
      };
    } else {
      startFallbackPolling();
    }

    return () => {
      closed = true;
      if (es) {
        es.close();
      }
      if (fallbackTimer !== null) {
        window.clearInterval(fallbackTimer);
      }
    };
  }, [run.run_id, stateInfo.isActive, liveInterval, onRefreshRuns]);

  React.useEffect(() => {
    if (!stateInfo.isActive) return;
    const timer = window.setInterval(() => setNowMs(Date.now()), 1000);
    return () => window.clearInterval(timer);
  }, [stateInfo.isActive]);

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
  const progress = summary?.progress ?? run.progress ?? null;
  const snapshotAgeIso =
    summary?.snapshot_at ?? (lastSnapshotMs ? new Date(lastSnapshotMs).toISOString() : null);
  const isStale =
    stateInfo.isActive &&
    (streamState === 'fallback_polling' ||
      (lastSnapshotMs !== null && nowMs - lastSnapshotMs > intervalToMs(liveInterval) * 2));
  const rules = summary?.business_rules ?? run.business_rules ?? [];
  const customMetrics = summary?.custom_metrics ?? [];
  const failures = summary?.failures ?? [];
  const pollDiagnostics = React.useMemo(() => {
    const items: PollTimeoutDiagnostic[] = [];
    const seen = new Set<string>();
    const add = (diag: PollTimeoutDiagnostic | null | undefined) => {
      if (!diag) return;
      const key = `${diag.step_name}|${diag.failed_assertion}|${diag.observed_state}|${diag.last_observed_value ?? ''}|${diag.attempts}|${diag.terminated_by}`;
      if (!seen.has(key)) {
        seen.add(key);
        items.push(diag);
      }
    };
    for (const diag of summary?.poll_diagnostics ?? []) add(diag);
    for (const diag of run.poll_diagnostics ?? []) add(diag);
    for (const f of failures) add(f.poll_diagnostics);
    for (const r of results) add(r.poll_diagnostics);
    return items;
  }, [summary?.poll_diagnostics, run.poll_diagnostics, failures, results]);
  const rawFailureDetail =
    typeof run.state === 'object' && run.state !== null && 'Failed' in run.state
      ? run.state.Failed
      : stateInfo.detail;
  const backendFailureGroups = summary?.failure_groups ?? [];
  const isLegacyFallbackFailures =
    stateInfo.isFailed && backendFailureGroups.length === 0 && rawFailureDetail.trim().length > 0;
  const resolvedFailureGroups = React.useMemo(
    () =>
      backendFailureGroups.length > 0
        ? backendFailureGroups
        : stateInfo.isFailed
          ? deduplicateLegacyFailureString(rawFailureDetail)
          : [],
    [backendFailureGroups, stateInfo.isFailed, rawFailureDetail],
  );
  const [failureToggleOverride, setFailureToggleOverride] = React.useState<{
    runId: string;
    expanded: boolean;
  } | null>(null);
  const failuresExpanded =
    failureToggleOverride?.runId === run.run_id
      ? failureToggleOverride.expanded
      : resolvedFailureGroups.length <= 3;

  const vuBreakdown = React.useMemo(
    () => computeVuPassFailBreakdown(run, summary),
    [run, summary],
  );
  const stepBreakdown = React.useMemo(
    () => computeStepSuccessPct(run, summary),
    [run, summary],
  );
  const compactFailureHeadline = React.useMemo(
    () => (stateInfo.isFailed ? formatFailureHeadline(stateInfo.detail, 140) : stateInfo.detail),
    [stateInfo.isFailed, stateInfo.detail],
  );
  const rulesAndMetricsCount =
    rules.length +
    customMetrics.length +
    pollDiagnostics.length +
    Math.max(failures.length, resolvedFailureGroups.length);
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
              {stateInfo.isActive && (
                <>
                  <Badge
                    id="live-telemetry-badge"
                    variant={isStale ? 'warning' : 'success'}
                    className="gap-1.5"
                  >
                    <span
                      className={cn(
                        'size-1.5 rounded-full',
                        isStale ? 'bg-amber-500' : 'bg-emerald-400 animate-pulse',
                      )}
                    />
                    {isStale ? 'STALE' : 'LIVE'}
                  </Badge>
                  {snapshotAgeIso && (
                    <span
                      id="live-snapshot-age"
                      className="text-ui-11 text-muted-foreground tabular-nums"
                    >
                      Updated {formatAgeSeconds(snapshotAgeIso, nowMs)}
                    </span>
                  )}
                </>
              )}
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
              <Badge variant="outline" className="min-h-5 text-ui-10 font-mono">
                env: {run.plan?.config?.env ?? 'default'}
              </Badge>
            </p>
            <p id="inspector-time" className="text-xs text-muted-foreground truncate" title={stateInfo.detail}>
              Submitted: {formatTimestamp(run.plan?.metadata?.submitted_at)} · Result:{' '}
              <span className="font-semibold text-foreground">{compactFailureHeadline}</span>
            </p>
            {(parentRunId || childReplays.length > 0 || testCaseId || suiteRunId || scheduleId) && (
              <div className="flex flex-wrap items-center gap-2 pt-1 text-xs">
                {testCaseId && (
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-6 px-2 text-ui-11 font-mono"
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
                    className="h-6 px-2 text-ui-11 font-mono"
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
                    className="h-6 px-2 text-ui-11 font-mono"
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
                    className="h-6 px-2 text-ui-11 font-mono"
                    onClick={() => onSelectRun(parentRunId)}
                  >
                    <GitBranch className="size-3 text-sky-500" />
                    Replayed from {parentRunId.substring(0, 8)}
                  </Button>
                )}
                {childReplays.length > 0 && (
                  <div className="flex flex-wrap items-center gap-1.5">
                    <span className="text-ui-11 text-muted-foreground inline-flex items-center gap-1">
                      <ReplayTrafficIcon className="size-3" />
                      Replays ({childReplays.length}):
                    </span>
                    {childReplays.map((child) => (
                      <Button
                        key={child.run_id}
                        type="button"
                        variant="secondary"
                        size="sm"
                        className="h-6 px-2 text-ui-11 font-mono"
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
            {stateInfo.isActive && (
              <Select
                value={liveInterval}
                onValueChange={(val) => {
                  const next = val as LiveStatsInterval;
                  setHasCustomInterval(true);
                  setLiveInterval(next);
                  void fetchRunSummary(run.run_id, undefined, { live: true, interval: next })
                    .then((sum) => {
                      setSummary(sum);
                      setSummaryError(null);
                      if (sum.snapshot_at) {
                        const parsedTs = new Date(sum.snapshot_at).getTime();
                        if (!Number.isNaN(parsedTs)) setLastSnapshotMs(parsedTs);
                      }
                    })
                    .catch((err) => {
                      setSummaryError(
                        err instanceof Error ? err.message : 'Failed to load run summary',
                      );
                    });
                }}
              >
                <SelectTrigger
                  id="live-interval-select"
                  aria-label="Live telemetry interval"
                  className="h-8 w-[92px] text-xs"
                >
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="1m">1 min</SelectItem>
                  <SelectItem value="5m">5 min</SelectItem>
                  <SelectItem value="10m">10 min</SelectItem>
                </SelectContent>
              </Select>
            )}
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

        {run.plan?.warnings?.map((warning, index) => (
          <Alert key={`${warning.code}-${index}`} variant="warning" role="alert">
            <AlertTriangle className="size-4" />
            <AlertTitle>Test plan warning</AlertTitle>
            <AlertDescription>{warning.message}</AlertDescription>
          </Alert>
        ))}

        {summaryError && (
          <Alert id="run-summary-error-alert" variant="warning">
            <AlertTriangle className="size-4" />
            <AlertTitle>Summary Telemetry Error</AlertTitle>
            <AlertDescription className="text-xs font-mono">{summaryError}</AlertDescription>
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
        {summary?.circuit_breaker?.tripped && (() => {
          const cb = summary.circuit_breaker;
          const cfg = cb.threshold_config;
          const executedSteps = (summary.passed_steps || 0) + (summary.failed_steps || 0);
          const executedPassRate =
            executedSteps > 0 ? ((summary.passed_steps / executedSteps) * 100).toFixed(1) : '0.0';
          const plannedVus = vuBreakdown?.total ?? vuStatsList?.length ?? 0;
          const executedVus = Math.max(0, plannedVus - (cb.skipped_vu_count ?? 0));
          const runCompletionPct =
            plannedVus > 0 ? ((executedVus / plannedVus) * 100).toFixed(1) : '0.0';

          return (
            <Alert
              id="run-circuit-breaker-banner"
              variant="warning"
              className="border-amber-500/50 bg-amber-500/10"
            >
              <AlertTriangle className="size-4 text-amber-500" />
              <AlertTitle className="flex flex-wrap items-center gap-2">
                <span>Circuit Breaker Tripped</span>
                {cb.tripped_at && (
                  <span className="text-xs font-normal text-muted-foreground tabular-nums">
                    at {formatTimestamp(cb.tripped_at)}
                  </span>
                )}
                {cb.tripped_vu_id !== null && cb.tripped_vu_id !== undefined && (
                  <Badge variant="outline" className="min-h-5 text-ui-10 font-mono">
                    VU {cb.tripped_vu_id}
                  </Badge>
                )}
              </AlertTitle>
              <AlertDescription className="space-y-2 pt-1">
                {cb.reason && (
                  <p className="text-xs font-mono text-foreground/90 break-words">{cb.reason}</p>
                )}
                <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs tabular-nums">
                  {cfg && (
                    <span>
                      Threshold:{' '}
                      <span className="font-mono font-medium">
                        {Math.round(cfg.failure_rate_threshold * 100)}% rate / {cfg.min_samples}{' '}
                        min samples / {cfg.window_ms}ms
                        {cfg.consecutive_failures != null
                          ? ` / ${cfg.consecutive_failures} consecutive`
                          : ''}
                      </span>
                    </span>
                  )}
                  <span>
                    Skipped VUs:{' '}
                    <span className="font-semibold">{cb.skipped_vu_count ?? 0}</span>
                  </span>
                  <span>
                    Aborted VUs:{' '}
                    <span className="font-semibold">{cb.aborted_vu_count ?? 0}</span>
                  </span>
                  <span>
                    Executed Pass Rate:{' '}
                    <span className="font-semibold">{executedPassRate}%</span>
                  </span>
                  <span>
                    Run Completion:{' '}
                    <span className="font-semibold">
                      {runCompletionPct}% ({executedVus}/{plannedVus} VUs)
                    </span>
                  </span>
                </div>
              </AlertDescription>
            </Alert>
          );
        })()}
        {(stateInfo.isFailed || summary?.circuit_breaker?.tripped) && (() => {
          const totalOccurrences = resolvedFailureGroups.reduce((acc, g) => acc + g.count, 0);
          const stepsPassed = summary ? summary.passed_steps : (stepBreakdown?.passed ?? 0);
          const stepsTotal = summary ? summary.total_steps : (stepBreakdown?.total ?? 0);
          const stepsFailed = summary
            ? summary.failed_steps
            : Math.max(0, stepsTotal - stepsPassed);
          const stepsSuccessPct =
            stepsTotal > 0 ? ((stepsPassed / stepsTotal) * 100).toFixed(1) : '0.0';
          const barPassPct =
            stepsTotal > 0
              ? (stepsPassed / stepsTotal) * 100
              : vuBreakdown && vuBreakdown.total > 0
                ? (vuBreakdown.succeeded / vuBreakdown.total) * 100
                : 0;
          const barFailPct = Math.max(0, 100 - barPassPct);

          return (
            <div
              id="run-failure-summary-banner"
              className="rounded-lg border border-rose-500/40 bg-rose-500/5 p-3.5 space-y-3"
            >
              <div className="flex flex-wrap items-start justify-between gap-2">
                <div className="flex items-start gap-2 min-w-0">
                  <AlertCircle className="size-4 text-rose-500 shrink-0 mt-0.5" />
                  <div className="min-w-0 space-y-0.5">
                    <div className="flex flex-wrap items-center gap-2">
                      <span className="text-sm font-semibold text-rose-600 dark:text-rose-400">
                        Run Failed
                      </span>
                      {resolvedFailureGroups.length > 0 && (
                        <Badge variant="outline" className="min-h-5 text-ui-10 font-mono">
                          {resolvedFailureGroups.length} unique error{' '}
                          {resolvedFailureGroups.length === 1 ? 'group' : 'groups'}
                        </Badge>
                      )}
                      {isLegacyFallbackFailures && (
                        <span className="text-ui-11 text-muted-foreground">
                          (parsed from legacy error)
                        </span>
                      )}
                    </div>
                    <p
                      id="run-failure-headline-detail"
                      className="text-xs font-mono text-foreground/90 break-words"
                    >
                      {formatFailureHeadline(rawFailureDetail, 400)}
                    </p>
                  </div>
                </div>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  className="h-7 px-2 text-xs shrink-0"
                  onClick={() => handleCopy('failure_summary', rawFailureDetail)}
                >
                  {copiedKey === 'failure_summary' ? (
                    <>
                      <Check className="size-3 text-emerald-500" />
                      <span>Copied</span>
                    </>
                  ) : (
                    <>
                      <Copy className="size-3" />
                      <span>Copy Summary</span>
                    </>
                  )}
                </Button>
              </div>

              <div
                id="run-pass-fail-breakdown"
                className="rounded-md border border-border/70 bg-background/70 p-2.5 space-y-2"
              >
                <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-1 text-xs tabular-nums">
                  <div className="flex flex-wrap items-center gap-1.5">
                    <span className="font-semibold text-muted-foreground">VUs:</span>
                    {vuBreakdown ? (
                      <>
                        <span className="text-emerald-600 dark:text-emerald-400 font-medium">
                          {vuBreakdown.succeeded.toLocaleString()} completed
                        </span>
                        <span className="text-muted-foreground">/</span>
                        <span className="text-rose-600 dark:text-rose-400 font-medium">
                          {vuBreakdown.failed.toLocaleString()} failed
                        </span>
                        <span className="text-muted-foreground">
                          ({vuBreakdown.total.toLocaleString()} total
                          {vuBreakdown.stopped > 0
                            ? `, ${vuBreakdown.stopped.toLocaleString()} stopped`
                            : ''}
                          {vuBreakdown.abortedCb > 0
                            ? `, ${vuBreakdown.abortedCb.toLocaleString()} aborted (CB)`
                            : ''}
                          {vuBreakdown.skippedCb > 0
                            ? `, ${vuBreakdown.skippedCb.toLocaleString()} skipped (CB)`
                            : ''}
                          )
                        </span>
                      </>
                    ) : (
                      <span className="text-muted-foreground">—</span>
                    )}
                  </div>
                  <div className="flex flex-wrap items-center gap-1.5">
                    <span className="font-semibold text-muted-foreground">Steps:</span>
                    {stepsTotal > 0 ? (
                      <>
                        <span className="text-emerald-600 dark:text-emerald-400 font-medium">
                          {stepsPassed.toLocaleString()} passed
                        </span>
                        <span className="text-muted-foreground">/</span>
                        <span className="text-rose-600 dark:text-rose-400 font-medium">
                          {stepsFailed.toLocaleString()} failed
                        </span>
                        <span className="text-muted-foreground">
                          ({stepsSuccessPct}% success)
                        </span>
                      </>
                    ) : (
                      <span className="text-muted-foreground">0 executed</span>
                    )}
                  </div>
                </div>
                {(stepsTotal > 0 || (vuBreakdown && vuBreakdown.total > 0)) && (
                  <div className="h-1.5 w-full rounded-[4px] bg-muted overflow-hidden flex">
                    <div
                      className="h-full bg-emerald-500 transition-all"
                      style={{ width: `${barPassPct.toFixed(1)}%` }}
                    />
                    <div
                      className="h-full bg-rose-500 transition-all"
                      style={{ width: `${barFailPct.toFixed(1)}%` }}
                    />
                  </div>
                )}
              </div>

              {resolvedFailureGroups.length > 0 && (
                <div id="failure-groups-section" className="space-y-2">
                  <button
                    id="toggle-failure-groups-btn"
                    type="button"
                    aria-expanded={failuresExpanded}
                    onClick={() =>
                      setFailureToggleOverride({
                        runId: run.run_id,
                        expanded: !failuresExpanded,
                      })
                    }
                    className="flex w-full items-center justify-between rounded-md border border-border/70 bg-background/60 px-2.5 py-1.5 text-left text-xs hover:bg-muted/60 transition-colors cursor-pointer"
                  >
                    <span className="inline-flex items-center gap-1.5 font-medium">
                      {failuresExpanded ? (
                        <ChevronDown className="size-3.5 text-muted-foreground" />
                      ) : (
                        <ChevronRight className="size-3.5 text-muted-foreground" />
                      )}
                      <span>
                        {failuresExpanded ? 'Hide' : 'Show'} deduplicated error signatures (
                        {resolvedFailureGroups.length})
                      </span>
                    </span>
                    <span className="text-ui-11 text-muted-foreground tabular-nums">
                      {totalOccurrences.toLocaleString()} total occurrence(s)
                    </span>
                  </button>

                  {failuresExpanded && (
                    <div className="rounded-md border border-border overflow-hidden bg-background">
                      <Table>
                        <TableHeader>
                          <TableRow>
                            <TableHead>Error Signature</TableHead>
                            <TableHead className="w-[84px] text-right">Count</TableHead>
                            <TableHead className="w-[210px]">Affected VUs</TableHead>
                            <TableHead className="w-[140px] text-right">Window</TableHead>
                          </TableRow>
                        </TableHeader>
                        <TableBody>
                          {resolvedFailureGroups.map((group, idx) => {
                            const sampleVus = group.sample_vu_ids ?? [];
                            const shownVus = sampleVus.slice(0, 5);
                            const remainingVus = Math.max(
                              0,
                              group.affected_vu_count - shownVus.length,
                            );
                            return (
                              <TableRow key={`${group.step_name ?? 'global'}-${idx}`}>
                                <TableCell className="align-top space-y-1">
                                  <div className="flex flex-wrap items-start gap-1.5">
                                    {group.step_name && (
                                      <Badge variant="outline" className="min-h-5 text-ui-10 font-mono shrink-0">
                                        {group.step_name}
                                      </Badge>
                                    )}
                                    <span className="font-mono text-xs text-rose-600 dark:text-rose-400 break-words">
                                      {group.signature}
                                    </span>
                                  </div>
                                  {group.sample_message && group.sample_message !== group.signature && (
                                    <div
                                      className="text-ui-11 font-mono text-muted-foreground truncate max-w-[460px]"
                                      title={group.sample_message}
                                    >
                                      sample: {group.sample_message}
                                    </div>
                                  )}
                                </TableCell>
                                <TableCell className="align-top text-right tabular-nums">
                                  <Badge variant="destructive" className="tabular-nums">
                                    {group.count.toLocaleString()}
                                  </Badge>
                                </TableCell>
                                <TableCell className="align-top">
                                  <div className="flex flex-wrap items-center gap-1 text-ui-11">
                                    <span className="text-muted-foreground tabular-nums mr-1">
                                      {group.affected_vu_count.toLocaleString()} VU(s)
                                    </span>
                                    {shownVus.map((vuId) => (
                                      <button
                                        key={vuId}
                                        type="button"
                                        onClick={() => setSelectedVuId(vuId)}
                                        className="rounded border border-border bg-muted/40 px-1.5 py-0.5 font-mono text-ui-10 hover:bg-muted cursor-pointer"
                                        title={`Inspect VU ${vuId} timeline`}
                                      >
                                        VU {vuId}
                                      </button>
                                    ))}
                                    {remainingVus > 0 && (
                                      <span className="text-ui-10 text-muted-foreground tabular-nums">
                                        +{remainingVus} more
                                      </span>
                                    )}
                                  </div>
                                </TableCell>
                                <TableCell className="align-top text-right text-ui-11 text-muted-foreground tabular-nums">
                                  {group.first_seen ? (
                                    <span title={`${group.first_seen}${group.last_seen ? ` -> ${group.last_seen}` : ''}`}>
                                      {formatAgeSeconds(group.last_seen ?? group.first_seen, nowMs)}
                                    </span>
                                  ) : (
                                    '—'
                                  )}
                                </TableCell>
                              </TableRow>
                            );
                          })}
                        </TableBody>
                      </Table>
                    </div>
                  )}
                </div>
              )}
            </div>
          );
        })()}

        {/* Operational Telemetry Strip */}
        <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
          <div
            id="run-duration-card"
            className="rounded-lg border border-border bg-muted/30 p-3.5 space-y-1"
          >
            <div className="flex items-center gap-1.5 text-ui-11 font-semibold uppercase tracking-wider text-muted-foreground">
              <StepTimeoutIcon className="size-3.5" />
              Run Duration
            </div>
            <div id="ops-duration-val" className="text-lg font-bold tabular-nums">
              {formatDurationMs(elapsedMs)}
            </div>
            <div id="ops-duration-sub" className="text-ui-11 text-muted-foreground leading-relaxed">
              <div>Started: {formatTimestamp(startedAt)}</div>
              <div>Completed: {formatTimestamp(completedAt)}</div>
            </div>
          </div>

          <div
            id="run-throughput-card"
            className="rounded-lg border border-border bg-muted/30 p-3.5 space-y-1"
          >
            <div className="flex items-center gap-1.5 text-ui-11 font-semibold uppercase tracking-wider text-muted-foreground">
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
              className="text-ui-11 text-muted-foreground leading-relaxed tabular-nums"
            >
              {summary ? (
                <>
                  {summary.rolling_throughput_steps_per_sec !== null &&
                    summary.rolling_throughput_steps_per_sec !== undefined && (
                      <div id="ops-rolling-throughput">
                        Rolling ({summary.live_interval ?? liveInterval}):{' '}
                        {Number(summary.rolling_throughput_steps_per_sec).toFixed(2)} steps/s
                      </div>
                    )}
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
              ) : summaryError ? (
                <span className="text-amber-600 dark:text-amber-400">{summaryError}</span>
              ) : (
                'Summary telemetry unavailable'
              )}
            </div>
          </div>

          <div
            id="run-resources-card"
            className="rounded-lg border border-border bg-muted/30 p-3.5 space-y-1"
          >
            <div className="flex items-center gap-1.5 text-ui-11 font-semibold uppercase tracking-wider text-muted-foreground">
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
              className="text-ui-11 text-muted-foreground leading-relaxed tabular-nums"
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

        {/* Test Run Progress Card (#27) */}
        {(progress || stateInfo.isActive) && (
          <div
            id="run-progress-card"
            className="rounded-lg border border-border bg-muted/30 p-3.5 space-y-3"
          >
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                <span className="text-ui-11 font-semibold uppercase tracking-wider text-muted-foreground">
                  Test Run Progress
                </span>
                {progress?.phase && (
                  <Badge variant="outline" className="min-h-5 text-ui-10 font-mono uppercase">
                    {progress.phase.replace('_', ' ')}
                  </Badge>
                )}
                {progress?.limiting_factor && (
                  <span className="text-ui-11 text-muted-foreground">
                    bound by <code className="font-mono">{progress.limiting_factor}</code>
                  </span>
                )}
              </div>
              <div className="flex items-center gap-3 text-xs tabular-nums">
                {progress?.eta_ms !== null && progress?.eta_ms !== undefined && (
                  <span id="run-progress-eta" className="text-muted-foreground">
                    ETA:{' '}
                    <span className="font-semibold text-foreground">
                      {formatEtaMs(progress.eta_ms)}
                    </span>
                  </span>
                )}
                {progress?.overall_percent !== null && progress?.overall_percent !== undefined && (
                  <span id="run-progress-pct" className="font-bold">
                    {Number(progress.overall_percent).toFixed(1)}%
                  </span>
                )}
              </div>
            </div>

            {progress?.overall_percent !== null && progress?.overall_percent !== undefined && (
              <div className="h-2 w-full rounded-[4px] bg-muted overflow-hidden">
                <div
                  className="h-full bg-primary transition-all duration-300"
                  style={{
                    width: `${Math.max(0, Math.min(100, Number(progress.overall_percent))).toFixed(1)}%`,
                  }}
                />
              </div>
            )}

            {progress?.duration && (
              <div className="text-ui-11 text-muted-foreground tabular-nums">
                Window: {formatDurationMs(progress.duration.elapsed_ms)} /{' '}
                {formatDurationMs(progress.duration.target_duration_ms)} (
                {formatDurationMs(progress.duration.remaining_ms)} remaining)
              </div>
            )}

            {progress?.data_feeds && progress.data_feeds.length > 0 && (
              <div className="space-y-1.5">
                {progress.data_feeds.map((feed) => (
                  <div key={feed.source_name} className="space-y-1">
                    <div className="flex items-center justify-between text-ui-11 tabular-nums">
                      <span className="font-mono text-foreground">{feed.source_name}</span>
                      <span className="text-muted-foreground">
                        {feed.rows_used.toLocaleString()}
                        {feed.rows_total !== null && feed.rows_total !== undefined
                          ? ` / ${feed.rows_total.toLocaleString()} rows (${Number(feed.percent_complete ?? 0).toFixed(1)}%, ${(feed.rows_remaining ?? 0).toLocaleString()} remaining)`
                          : ' rows used'}
                      </span>
                    </div>
                    {feed.percent_complete !== null && feed.percent_complete !== undefined && (
                      <div className="h-1.5 w-full rounded-[4px] bg-muted overflow-hidden">
                        <div
                          className={cn(
                            'h-full transition-all duration-300',
                            feed.exhausted ? 'bg-amber-500' : 'bg-sky-500',
                          )}
                          style={{
                            width: `${Math.max(0, Math.min(100, Number(feed.percent_complete))).toFixed(1)}%`,
                          }}
                        />
                      </div>
                    )}
                  </div>
                ))}
              </div>
            )}

            {progress?.vus && (
              <div className="flex flex-wrap items-center gap-2 text-ui-11 tabular-nums text-muted-foreground">
                <span>VUs ({progress.vus.total} total):</span>
                <Badge variant="info" className="min-h-5 text-ui-10">
                  Active {progress.vus.active}
                </Badge>
                <Badge variant="success" className="min-h-5 text-ui-10">
                  Completed {progress.vus.completed}
                </Badge>
                {progress.vus.stopped > 0 && (
                  <Badge variant="secondary" className="min-h-5 text-ui-10">
                    Stopped {progress.vus.stopped}
                  </Badge>
                )}
                {progress.vus.failed > 0 && (
                  <Badge variant="destructive" className="min-h-5 text-ui-10">
                    Failed {progress.vus.failed}
                  </Badge>
                )}
                {progress.vus.pending > 0 && (
                  <Badge variant="outline" className="min-h-5 text-ui-10">
                    Pending {progress.vus.pending}
                  </Badge>
                )}
                {progress.vus.cancelled > 0 && (
                  <Badge variant="warning" className="min-h-5 text-ui-10">
                    Cancelled {progress.vus.cancelled}
                  </Badge>
                )}
              </div>
            )}
          </div>
        )}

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
              <div className="text-ui-11 font-semibold uppercase tracking-wider text-muted-foreground">
                Resolved Global Variables
              </div>
              <div className="flex flex-wrap gap-1.5">
                {globalEntries.map(([k, v]) => (
                  <Badge key={k} variant="outline" className="font-mono text-ui-11">
                    {k}={typeof v === 'string' ? v : JSON.stringify(v)}
                  </Badge>
                ))}
                {secretVarNames.map((name) => (
                  <Badge key={`secret-${name}`} variant="secondary" className="font-mono text-ui-11">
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
            <div className="text-ui-11 font-semibold uppercase tracking-wider text-muted-foreground">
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
                <Badge variant="secondary" className="ml-1 px-1.5 py-0 text-ui-10">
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
                      const isSkippedCb = vu.state === 'Skipped (CB)';
                      const isAbortedCb = vu.state === 'Aborted (CB)';
                      const isCbStopped = isSkippedCb || isAbortedCb;
                      const totalSteps = (vu.steps_passed || 0) + (vu.steps_failed || 0);
                      const passPct = isSkippedCb
                        ? 0
                        : totalSteps > 0
                          ? (vu.steps_passed / totalSteps) * 100
                          : vu.state === 'Completed'
                            ? 100
                            : 0;
                      const failPct = isSkippedCb
                        ? 0
                        : totalSteps > 0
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
                            <Badge
                              variant={vuStateToBadgeVariant(
                                vu.state,
                                stateInfo.variant,
                                vu.steps_failed,
                              )}
                              title={isCbStopped ? 'Stopped: Circuit breaker tripped' : undefined}
                            >
                              {vu.state}
                            </Badge>
                          </TableCell>
                          <TableCell
                            className={cn(
                              'tabular-nums',
                              isSkippedCb && 'text-muted-foreground',
                            )}
                          >
                            {isSkippedCb ? 'N/A' : formatDurationMs(vu.elapsed_ms)}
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
                          <TableCell
                            className={cn(
                              'tabular-nums',
                              isSkippedCb && 'text-muted-foreground',
                            )}
                          >
                            {isSkippedCb
                              ? 'N/A'
                              : `${Number(vu.avg_latency_ms || 0).toFixed(1)} ms`}
                          </TableCell>
                          <TableCell>
                            <div className="h-2 w-full rounded-[4px] bg-muted overflow-hidden flex">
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
                          <div className="h-2 w-full rounded-[4px] bg-muted overflow-hidden">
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
            {rules.length === 0 &&
            customMetrics.length === 0 &&
            failures.length === 0 &&
            pollDiagnostics.length === 0 ? (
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
                            <div className="text-ui-11 font-mono text-muted-foreground truncate">
                              expr: {br.actual_expr}
                            </div>
                            {br.error && (
                              <div className="text-ui-11 text-rose-500 font-mono">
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

                {pollDiagnostics.length > 0 && (
                  <div id="poll-timeout-diagnostics-section" className="space-y-2">
                    <h4 className="text-sm font-semibold">Poll Timeout Diagnostics</h4>
                    <div className="rounded-lg border border-amber-500/40 bg-amber-500/5 overflow-hidden">
                      <Table>
                        <TableHeader>
                          <TableRow>
                            <TableHead>Step</TableHead>
                            <TableHead>Failed Assertion</TableHead>
                            <TableHead>Last Observed</TableHead>
                            <TableHead>Attempts</TableHead>
                            <TableHead>Elapsed</TableHead>
                            <TableHead>Limit</TableHead>
                          </TableRow>
                        </TableHeader>
                        <TableBody>
                          {pollDiagnostics.map((diag, idx) => {
                            const obsLabel =
                              diag.observed_state === 'value'
                                ? diag.last_observed_value ?? '""'
                                : diag.observed_state === 'null'
                                  ? 'JSON null'
                                  : diag.observed_state === 'missing'
                                    ? 'Missing'
                                    : diag.last_error
                                      ? `No response (${diag.last_error})`
                                      : 'No response';
                            const stateTag =
                              diag.observed_state === 'value'
                                ? 'Value'
                                : diag.observed_state === 'null'
                                  ? 'JSON null'
                                  : diag.observed_state === 'missing'
                                    ? 'Missing'
                                    : 'No response';
                            const limitLabel =
                              diag.terminated_by === 'max_attempts'
                                ? `max_attempts (${diag.max_attempts})`
                                : diag.terminated_by === 'within_timeout'
                                  ? `within (${diag.within})`
                                  : diag.terminated_by === 'max_attempts_and_within_timeout'
                                    ? `max_attempts (${diag.max_attempts}) & within (${diag.within})`
                                    : diag.terminated_by;
                            return (
                              <TableRow key={`${diag.step_name}-${idx}`}>
                                <TableCell className="font-medium">{diag.step_name}</TableCell>
                                <TableCell className="font-mono text-xs text-rose-500 break-all">
                                  {diag.failed_assertion}
                                </TableCell>
                                <TableCell className="font-mono text-xs break-all">
                                  <div className="flex flex-wrap items-center gap-1.5">
                                    <Badge variant="outline" className="min-h-5 text-ui-10">
                                      {stateTag}
                                    </Badge>
                                    {diag.target_path && (
                                      <span className="text-muted-foreground">
                                        {diag.target_path}:
                                      </span>
                                    )}
                                    <span>{obsLabel}</span>
                                  </div>
                                </TableCell>
                                <TableCell className="tabular-nums text-xs">
                                  {diag.attempts}/{diag.max_attempts}
                                </TableCell>
                                <TableCell className="tabular-nums text-xs">
                                  {diag.elapsed_ms} ms
                                </TableCell>
                                <TableCell className="font-mono text-xs">{limitLabel}</TableCell>
                              </TableRow>
                            );
                          })}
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
                            <TableHead>Class / Kind</TableHead>
                            <TableHead>Reason</TableHead>
                          </TableRow>
                        </TableHeader>
                        <TableBody>
                          {failures.map((f, idx) => (
                            <TableRow key={`${f.task_id}-${f.vu_id}-${idx}`}>
                              <TableCell className="font-medium">{f.step_name}</TableCell>
                              <TableCell className="tabular-nums whitespace-nowrap">VU {f.vu_id}</TableCell>
                              <TableCell className="tabular-nums">#{f.retry_attempt}</TableCell>
                              <TableCell>
                                {f.failure_class || f.error_kind ? (
                                  <div className="flex flex-nowrap items-center justify-start gap-1">
                                    {f.failure_class && (
                                      <Badge
                                        variant={
                                          f.failure_class === 'system' ? 'warning' : 'outline'
                                        }
                                      >
                                        {f.failure_class}
                                      </Badge>
                                    )}
                                    {f.error_kind && (
                                      <Badge variant="secondary">{f.error_kind}</Badge>
                                    )}
                                  </div>
                                ) : (
                                  <span className="text-muted-foreground">—</span>
                                )}
                              </TableCell>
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
              className="rounded-lg border border-border bg-muted/30 p-3.5 font-mono text-code-xs overflow-x-auto max-h-[520px] whitespace-pre-wrap break-words"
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
