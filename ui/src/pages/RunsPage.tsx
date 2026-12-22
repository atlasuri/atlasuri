import { isText, oneOf, usePreference } from '@/lib/preferences';
import * as React from 'react';
import {
  Check,
  CheckCircle2,
  Copy,
  GitCompare,
  Loader2,
  Search,
  X,
  XCircle,
} from 'lucide-react';
import { replayRun } from '@/api/client';
import type { BatchReplayItemResult, LiveStatsInterval, RunDetail } from '@/api/types';
import type { ActiveTab } from '@/components/AppShell';
import { ReplayTrafficIcon } from '@/components/icons/atlasuri-icons';
import { ReplayDialog } from '@/components/ReplayDialog';
import { RunInspector } from '@/components/RunInspector';
import { RunStatusBadge } from '@/components/RunStatusBadge';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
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
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import {
  extractBaseNamespace,
  formatDurationMs,
  formatEtaMs,
  formatRelativeTime,
  formatTimestamp,
  parseRunState,
} from '@/lib/format';
import { cn } from '@/lib/utils';

const PAGE_SIZE = 15;

interface RunsPageProps {
  runs: RunDetail[];
  loading: boolean;
  error: string | null;
  selectedRunId: string | null;
  defaultLiveInterval?: LiveStatsInterval;
  onSelectRun: (runId: string | null) => void;
  onRefreshRuns: () => void;
  onNavigateTab?: (tab: ActiveTab) => void;
  onCompareRuns?: (leftRunId: string, rightRunId: string) => void;
}

export function RunsPage({
  runs,
  loading,
  error,
  selectedRunId,
  defaultLiveInterval = '1m',
  onSelectRun,
  onRefreshRuns,
  onNavigateTab,
  onCompareRuns,
}: RunsPageProps) {
  const [searchQuery, setSearchQuery] = usePreference('atlasuri-runs-search', '', isText);
  const [namespaceFilter, setNamespaceFilter] = usePreference('atlasuri-runs-namespace', 'all', isText);
  const [statusFilter, setStatusFilter] = usePreference<string>('atlasuri-runs-status', 'all', oneOf('all', 'active', 'completed', 'failed', 'cancelled'));
  const [currentPage, setCurrentPage] = React.useState(1);
  const [copiedRunId, setCopiedRunId] = React.useState<string | null>(null);
  const [selectedIds, setSelectedIds] = React.useState<Set<string>>(new Set());
  const [replayingIds, setReplayingIds] = React.useState<Set<string>>(new Set());
  const [replayDialogOpen, setReplayDialogOpen] = React.useState(false);
  const [replayTargets, setReplayTargets] = React.useState<RunDetail[]>([]);
  const [replayBanner, setReplayBanner] = React.useState<BatchReplayItemResult[] | null>(
    null,
  );

  const namespaces = React.useMemo(() => {
    const set = new Set<string>();
    for (const run of runs) {
      if (run.plan?.namespace) {
        set.add(extractBaseNamespace(run.plan.namespace));
      }
    }
    return Array.from(set).sort();
  }, [runs]);

  const filteredRuns = React.useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    return runs.filter((run) => {
      if (namespaceFilter !== 'all') {
        const baseNs = extractBaseNamespace(run.plan?.namespace);
        if (baseNs !== namespaceFilter) return false;
      }

      if (statusFilter !== 'all') {
        const parsed = parseRunState(run.state);
        if (statusFilter === 'active' && !parsed.isActive) return false;
        if (statusFilter === 'completed' && parsed.label !== 'Completed') return false;
        if (statusFilter === 'failed' && !parsed.isFailed) return false;
        if (statusFilter === 'cancelled' && parsed.label !== 'Cancelled') return false;
      }

      if (q) {
        const ns = (run.plan?.namespace ?? '').toLowerCase();
        const id = run.run_id.toLowerCase();
        if (!ns.includes(q) && !id.includes(q)) return false;
      }

      return true;
    });
  }, [runs, namespaceFilter, statusFilter, searchQuery]);

  const totalPages = Math.max(1, Math.ceil(filteredRuns.length / PAGE_SIZE));

  React.useEffect(() => {
    setCurrentPage(1);
  }, [namespaceFilter, statusFilter, searchQuery]);

  React.useEffect(() => {
    if (currentPage > totalPages) {
      setCurrentPage(totalPages);
    }
  }, [currentPage, totalPages]);

  const pageRuns = React.useMemo(() => {
    const start = (currentPage - 1) * PAGE_SIZE;
    return filteredRuns.slice(start, start + PAGE_SIZE);
  }, [filteredRuns, currentPage]);

  const selectedRun = React.useMemo(
    () => (selectedRunId ? runs.find((r) => r.run_id === selectedRunId) ?? null : null),
    [runs, selectedRunId],
  );

  const handleCopyId = async (e: React.MouseEvent, runId: string) => {
    e.stopPropagation();
    try {
      await navigator.clipboard.writeText(runId);
      setCopiedRunId(runId);
      window.setTimeout(() => setCopiedRunId(null), 1200);
    } catch {
      // Clipboard unavailable
    }
  };

  const allPageSelected =
    pageRuns.length > 0 && pageRuns.every((run) => selectedIds.has(run.run_id));

  const toggleSelectAllOnPage = () => {
    setSelectedIds((prev) => {
      const next = new Set(prev);
      if (allPageSelected) {
        for (const run of pageRuns) {
          next.delete(run.run_id);
        }
      } else {
        for (const run of pageRuns) {
          next.add(run.run_id);
        }
      }
      return next;
    });
  };

  const toggleSelectRun = (runId: string) => {
    setSelectedIds((prev) => {
      const next = new Set(prev);
      if (next.has(runId)) {
        next.delete(runId);
      } else {
        next.add(runId);
      }
      return next;
    });
  };

  const openReplayForRuns = (targets: RunDetail[]) => {
    setReplayTargets(targets);
    setReplayDialogOpen(true);
  };

  const handleReplayComplete = (results: BatchReplayItemResult[]) => {
    setReplayBanner(results);
    setSelectedIds(new Set());
    if (results.some((r) => Boolean(r.run_id))) {
      onRefreshRuns();
    }
  };

  const handleQuickReplay = async (run: RunDetail) => {
    if (run.replayable === false || replayingIds.has(run.run_id)) {
      return;
    }
    setReplayingIds((prev) => {
      const next = new Set(prev);
      next.add(run.run_id);
      return next;
    });
    try {
      const res = await replayRun(run.run_id, {});
      setReplayBanner([
        {
          source_run_id: run.run_id,
          status: res.status,
          run_id: res.run_id,
          replayed_from_run_id: res.replayed_from_run_id,
          namespace: res.namespace,
          http_status: 202,
        },
      ]);
      onRefreshRuns();
    } catch (err) {
      setReplayBanner([
        {
          source_run_id: run.run_id,
          status: 'Failed',
          error: err instanceof Error ? err.message : 'Replay request failed',
          http_status: 400,
        },
      ]);
    } finally {
      setReplayingIds((prev) => {
        const next = new Set(prev);
        next.delete(run.run_id);
        return next;
      });
    }
  };

  const selectedRunsForBatch = React.useMemo(
    () => runs.filter((r) => selectedIds.has(r.run_id)),
    [runs, selectedIds],
  );

  return (
    <div id="runs" className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-2.5 flex-1 min-w-[260px]">
          <div className="relative w-full sm:w-64">
            <Search className="size-4 text-muted-foreground absolute left-2.5 top-1/2 -translate-y-1/2 pointer-events-none" />
            <Input
              id="search-runs"
              name="search-runs"
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
              placeholder="Search namespace or run ID..."
              aria-label="Search runs"
              className="pl-8"
            />
          </div>

          <Select value={namespaceFilter} onValueChange={setNamespaceFilter}>
            <SelectTrigger id="namespace-filter" className="w-[200px]" aria-label="Filter by namespace">
              <SelectValue placeholder="All Namespaces" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="all">All Namespaces</SelectItem>
              {namespaces.map((ns) => (
                <SelectItem key={ns} value={ns}>
                  {ns}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>

          <Select value={statusFilter} onValueChange={setStatusFilter}>
            <SelectTrigger className="w-[155px]" aria-label="Filter by status">
              <SelectValue placeholder="All Statuses" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="all">All Statuses</SelectItem>
              <SelectItem value="completed">Completed</SelectItem>
              <SelectItem value="failed">Failed</SelectItem>
              <SelectItem value="active">Active</SelectItem>
              <SelectItem value="cancelled">Cancelled</SelectItem>
            </SelectContent>
          </Select>
        </div>
      </div>

      {error && (
        <Alert variant="destructive">
          <AlertTitle>Error Loading Runs</AlertTitle>
          <AlertDescription>{error}</AlertDescription>
        </Alert>
      )}

      {selectedIds.size > 0 && (
        <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-orange-500/40 bg-orange-500/10 px-3.5 py-2 text-xs">
          <div className="font-medium">
            {selectedIds.size} run{selectedIds.size === 1 ? '' : 's'} selected
          </div>
          <div className="flex items-center gap-2">
            {selectedRunsForBatch.length === 2 && onCompareRuns && (
              <Button
                size="sm"
                variant="outline"
                className="h-7 px-3 text-xs"
                onClick={() =>
                  onCompareRuns(
                    selectedRunsForBatch[1].run_id,
                    selectedRunsForBatch[0].run_id,
                  )
                }
              >
                <GitCompare className="size-3.5" />
                Compare (2)
              </Button>
            )}
            <Button
              size="sm"
              className="h-7 px-3 text-xs bg-orange-600 text-white hover:bg-orange-500"
              onClick={() => openReplayForRuns(selectedRunsForBatch)}
            >
              <ReplayTrafficIcon className="size-3.5" />
              Replay Selected ({selectedIds.size})
            </Button>
            <Button
              variant="ghost"
              size="sm"
              className="h-7 px-2 text-xs"
              onClick={() => setSelectedIds(new Set())}
            >
              Clear
            </Button>
          </div>
        </div>
      )}

      {replayBanner && (
        <Alert variant={replayBanner.some((r) => r.error) ? 'warning' : 'default'}>
          <AlertTitle className="flex items-center justify-between gap-2">
            <span>
              Replay Submitted ({replayBanner.filter((r) => r.run_id).length}/
              {replayBanner.length} succeeded)
            </span>
            <Button
              variant="ghost"
              size="icon"
              className="size-6"
              aria-label="Dismiss replay banner"
              onClick={() => setReplayBanner(null)}
            >
              <X className="size-3.5" />
            </Button>
          </AlertTitle>
          <AlertDescription className="space-y-1.5 pt-1">
            {replayBanner.map((item) => (
              <div
                key={item.source_run_id}
                className="flex flex-wrap items-center gap-2 text-xs"
              >
                {item.run_id ? (
                  <>
                    <CheckCircle2 className="size-3.5 text-emerald-500 shrink-0" />
                    <span>
                      From <code className="font-mono">{item.source_run_id.substring(0, 8)}</code>{' '}
                      -&gt;
                    </span>
                    <Button
                      variant="link"
                      size="sm"
                      className="h-auto p-0 font-mono text-xs"
                      onClick={() => onSelectRun(item.run_id!)}
                    >
                      {item.run_id}
                    </Button>
                  </>
                ) : (
                  <>
                    <XCircle className="size-3.5 text-rose-500 shrink-0" />
                    <span className="font-mono">{item.source_run_id.substring(0, 8)}:</span>
                    <span className="text-rose-500">{item.error ?? 'Replay failed'}</span>
                  </>
                )}
              </div>
            ))}
          </AlertDescription>
        </Alert>
      )}

      <div className="grid grid-cols-1 xl:grid-cols-12 gap-5 items-start">
        <Card className={cn('overflow-hidden', selectedRun ? 'xl:col-span-5' : 'xl:col-span-12')}>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead className="w-9">
                  <span className="relative inline-flex items-center justify-center align-middle">
                    <input
                      type="checkbox"
                      aria-label="Select all runs on page"
                      checked={allPageSelected}
                      onChange={toggleSelectAllOnPage}
                      className="peer appearance-none size-4 rounded border border-border/80 bg-muted/40 checked:bg-primary checked:border-primary focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring cursor-pointer transition-colors"
                    />
                    <Check
                      className="size-3 text-primary-foreground pointer-events-none absolute opacity-0 peer-checked:opacity-100"
                      strokeWidth={3}
                    />
                  </span>
                </TableHead>
                <TableHead>Tests</TableHead>
                <TableHead>Run ID</TableHead>
                <TableHead>Status</TableHead>
                <TableHead>Started</TableHead>
                <TableHead className="text-right">VUs</TableHead>
                <TableHead className="text-right">Duration</TableHead>
                <TableHead className="text-right">Replay</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody id="runs-table-body">
              {loading && runs.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={8} className="text-xs text-muted-foreground py-6 text-center">
                    Loading runs...
                  </TableCell>
                </TableRow>
              ) : pageRuns.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={8} className="text-xs text-muted-foreground py-6 text-center">
                    {runs.length === 0 ? 'No runs found' : 'No runs match filter'}
                  </TableCell>
                </TableRow>
              ) : (
                pageRuns.map((run) => {
                  const isSelected = selectedRunId === run.run_id;
                  const isChecked = selectedIds.has(run.run_id);
                  const isReplaying = replayingIds.has(run.run_id);
                  const replayedFrom =
                    run.replayed_from_run_id ?? run.plan?.metadata?.replayed_from_run_id;
                  const canReplay = run.replayable !== false;
                  return (
                    <TableRow
                      key={run.run_id}
                      data-state={isSelected ? 'selected' : undefined}
                      className="h-[46px] cursor-pointer [&>td]:py-1.5"
                      onClick={() => onSelectRun(isSelected ? null : run.run_id)}
                    >
                      <TableCell onClick={(e) => e.stopPropagation()}>
                        <span className="relative inline-flex items-center justify-center align-middle">
                          <input
                            type="checkbox"
                            aria-label={`Select run ${run.run_id}`}
                            checked={isChecked}
                            onChange={() => toggleSelectRun(run.run_id)}
                            className="peer appearance-none size-4 rounded border border-border/80 bg-muted/40 checked:bg-primary checked:border-primary focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring cursor-pointer transition-colors"
                          />
                          <Check
                            className="size-3 text-primary-foreground pointer-events-none absolute opacity-0 peer-checked:opacity-100"
                            strokeWidth={3}
                          />
                        </span>
                      </TableCell>
                      <TableCell
                        className={cn(
                          'font-medium min-w-[180px]',
                          selectedRun ? 'max-w-[200px]' : 'max-w-[380px]',
                        )}
                      >
                        <div className="flex items-center gap-1.5 truncate">
                          <span className="truncate">{run.plan?.namespace ?? 'unknown'}</span>
                          {replayedFrom && (
                            <Badge variant="outline" className="px-1.5 py-0 text-ui-10">
                              Replayed
                            </Badge>
                          )}
                        </div>
                      </TableCell>
                      <TableCell className="font-mono text-xs text-muted-foreground">
                        <div className="inline-flex items-center gap-1">
                          <span title={run.run_id}>{run.run_id.substring(0, 8)}...</span>
                          <button
                            type="button"
                            onClick={(e) => handleCopyId(e, run.run_id)}
                            className="p-0.5 rounded hover:bg-muted text-muted-foreground hover:text-foreground cursor-pointer"
                            aria-label={`Copy run ID ${run.run_id}`}
                          >
                            {copiedRunId === run.run_id ? (
                              <Check className="size-3 text-emerald-500" />
                            ) : (
                              <Copy className="size-3" />
                            )}
                          </button>
                        </div>
                      </TableCell>
                      <TableCell>
                        <div className="space-y-1">
                          <RunStatusBadge run={run} />
                          {run.progress && parseRunState(run.state).isActive && (
                            <div className="min-w-[100px] space-y-0.5">
                              <div className="flex items-center justify-between gap-1.5 text-ui-10 text-muted-foreground tabular-nums">
                                <span>
                                  {run.progress.overall_percent !== null &&
                                  run.progress.overall_percent !== undefined
                                    ? `${Number(run.progress.overall_percent).toFixed(0)}%`
                                    : run.progress.phase}
                                </span>
                                {run.progress.eta_ms !== null &&
                                  run.progress.eta_ms !== undefined && (
                                    <span>ETA {formatEtaMs(run.progress.eta_ms)}</span>
                                  )}
                              </div>
                              {run.progress.overall_percent !== null &&
                                run.progress.overall_percent !== undefined && (
                                  <div className="h-1 w-full rounded-[4px] bg-[var(--surface-track)] overflow-hidden">
                                    <div
                                      className="h-full bg-primary"
                                      style={{
                                        width: `${Math.max(0, Math.min(100, Number(run.progress.overall_percent))).toFixed(1)}%`,
                                      }}
                                    />
                                  </div>
                                )}
                            </div>
                          )}
                        </div>
                      </TableCell>
                      <TableCell
                        className="text-xs text-muted-foreground whitespace-nowrap tabular-nums"
                        title={formatTimestamp(run.started_at)}
                      >
                        {formatRelativeTime(run.started_at)}
                      </TableCell>
                      <TableCell className="text-right tabular-nums">
                        {run.plan?.config?.virtual_users ?? 0}
                      </TableCell>
                      <TableCell className="text-right tabular-nums text-xs">
                        {formatDurationMs(run.elapsed_ms)}
                      </TableCell>
                      <TableCell
                        className="text-right"
                        onClick={(e) => e.stopPropagation()}
                      >
                        <Tooltip>
                          <TooltipTrigger asChild>
                            <span
                              className="inline-flex"
                              onClick={(e) => e.stopPropagation()}
                            >
                              <Button
                                id={`btn-replay-${run.run_id}`}
                                variant="ghost"
                                size="icon"
                                className={cn(
                                  'size-8 rounded-[4px] border-0 bg-transparent shadow-none text-[var(--text-secondary)] hover:bg-transparent hover:text-foreground transition-opacity',
                                  canReplay
                                    ? 'opacity-70 hover:opacity-100'
                                    : 'opacity-30 hover:opacity-30 cursor-not-allowed',
                                )}
                                disabled={!canReplay || isReplaying}
                                aria-label={`Replay run ${run.run_id}`}
                                onClick={(e) => {
                                  e.stopPropagation();
                                  void handleQuickReplay(run);
                                }}
                              >
                                {isReplaying ? (
                                  <Loader2 className="size-3.5 animate-spin" />
                                ) : (
                                  <ReplayTrafficIcon className="size-3.5" />
                                )}
                              </Button>
                            </span>
                          </TooltipTrigger>
                          <TooltipContent>
                            {canReplay
                              ? 'Re-run immediately'
                              : 'Legacy run has no persisted YAML script'}
                          </TooltipContent>
                        </Tooltip>
                      </TableCell>
                    </TableRow>
                  );
                })
              )}
            </TableBody>
          </Table>
          <div className="flex items-center justify-between border-t border-border/60 px-4 py-2.5">
            <span id="page-info" className="text-xs text-muted-foreground tabular-nums">
              Page {currentPage} of {totalPages} ({filteredRuns.length} run
              {filteredRuns.length === 1 ? '' : 's'})
            </span>
            <div className="flex items-center gap-2">
              <Button
                id="btn-prev"
                variant="outline"
                size="sm"
                disabled={currentPage <= 1}
                onClick={() => setCurrentPage((p) => Math.max(1, p - 1))}
              >
                Previous
              </Button>
              <Button
                id="btn-next"
                variant="outline"
                size="sm"
                disabled={currentPage >= totalPages}
                onClick={() => setCurrentPage((p) => Math.min(totalPages, p + 1))}
              >
                Next
              </Button>
            </div>
          </div>
        </Card>

        {selectedRun && (
          <div className="xl:col-span-7 xl:sticky xl:top-20">
            <RunInspector
              run={selectedRun}
              allRuns={runs}
              defaultLiveInterval={defaultLiveInterval}
              onClose={() => onSelectRun(null)}
              onRunCancelled={onRefreshRuns}
              onRefreshRuns={onRefreshRuns}
              onSelectRun={(id) => onSelectRun(id)}
              onQuickReplay={(r) => void handleQuickReplay(r)}
              isQuickReplaying={replayingIds.has(selectedRun.run_id)}
              onOpenReplayOverrides={(r) => openReplayForRuns([r])}
              onNavigateTab={onNavigateTab}
            />
          </div>
        )}
      </div>

      <ReplayDialog
        open={replayDialogOpen}
        onOpenChange={setReplayDialogOpen}
        targetRuns={replayTargets}
        onReplayComplete={handleReplayComplete}
        onInspectRun={(id) => onSelectRun(id)}
      />
    </div>
  );
}
