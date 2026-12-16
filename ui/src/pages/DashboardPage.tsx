import * as React from 'react';
import {
  AlertTriangle,
  ArrowRight,
  Network,
  Pencil,
  SlidersHorizontal,
} from 'lucide-react';
import { updateConcurrencySettings } from '@/api/client';
import type {
  ConcurrencySettings,
  RunDetail,
  SystemMetricSnapshot,
  SystemStatus,
} from '@/api/types';
import {
  McpToolingIcon,
  RunManagerIcon,
  SledStorageIcon,
} from '@/components/icons/evento-icons';
import { MetricsCharts } from '@/components/MetricsCharts';
import { RunStatusBadge } from '@/components/RunStatusBadge';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import {
  classifyHealthStatus,
  formatDurationMs,
  formatUptime,
  healthToneToBadgeVariant,
} from '@/lib/format';
import { cn } from '@/lib/utils';

interface DashboardPageProps {
  status: SystemStatus | null;
  metricsHistory: SystemMetricSnapshot[];
  recentRuns: RunDetail[];
  concurrencySettings?: ConcurrencySettings | null;
  onConcurrencySettingsUpdated?: (next: ConcurrencySettings) => void;
  onInspectRun: (runId: string) => void;
  onViewAllRuns: () => void;
  onOpenCluster?: () => void;
}

export function DashboardPage({
  status,
  metricsHistory,
  recentRuns,
  concurrencySettings = null,
  onConcurrencySettingsUpdated,
  onInspectRun,
  onViewAllRuns,
  onOpenCluster,
}: DashboardPageProps) {
  const [editingLimits, setEditingLimits] = React.useState(false);
  const [runsInput, setRunsInput] = React.useState('');
  const [vusInput, setVusInput] = React.useState('');
  const [savingLimits, setSavingLimits] = React.useState(false);
  const [limitsError, setLimitsError] = React.useState<string | null>(null);

  React.useEffect(() => {
    if (!editingLimits && concurrencySettings) {
      setRunsInput(String(concurrencySettings.max_concurrent_runs));
      setVusInput(String(concurrencySettings.max_active_vus));
    }
  }, [concurrencySettings, editingLimits]);

  const startEditingLimits = () => {
    if (!concurrencySettings) return;
    setRunsInput(String(concurrencySettings.max_concurrent_runs));
    setVusInput(String(concurrencySettings.max_active_vus));
    setLimitsError(null);
    setEditingLimits(true);
  };

  const handleSaveLimits = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!concurrencySettings) return;
    const parsedRuns = Number(runsInput.trim());
    const parsedVus = Number(vusInput.trim());
    if (
      !Number.isInteger(parsedRuns) ||
      parsedRuns < 1 ||
      parsedRuns > concurrencySettings.max_concurrent_runs_cap
    ) {
      setLimitsError(
        `Max concurrent runs must be an integer between 1 and ${concurrencySettings.max_concurrent_runs_cap.toLocaleString()}`,
      );
      return;
    }
    if (
      !Number.isInteger(parsedVus) ||
      parsedVus < 1 ||
      parsedVus > concurrencySettings.max_active_vus_cap
    ) {
      setLimitsError(
        `Max active VUs must be an integer between 1 and ${concurrencySettings.max_active_vus_cap.toLocaleString()}`,
      );
      return;
    }

    setSavingLimits(true);
    setLimitsError(null);
    try {
      const updated = await updateConcurrencySettings({
        max_concurrent_runs: parsedRuns,
        max_active_vus: parsedVus,
      });
      onConcurrencySettingsUpdated?.(updated);
      setEditingLimits(false);
    } catch (err) {
      setLimitsError(
        err instanceof Error ? err.message : 'Failed to update concurrency limits',
      );
    } finally {
      setSavingLimits(false);
    }
  };
  const coreStatus = status?.evento_core ?? 'Loading';
  const storageBackendRaw =
    status?.storage_backend ??
    (status?.postgres_store === 'Green' ? 'postgres' : 'sqlite');
  const storageLabel =
    storageBackendRaw.toLowerCase() === 'postgres' ? 'PostgreSQL' : 'SQLite';
  const storageStatus =
    status?.storage_status ?? status?.sled_store ?? 'Loading';
  const clusterMode = status?.cluster_mode ?? 'standalone';
  const managersOnline = status?.managers_online ?? 1;
  const workersOnline = status?.workers_online ?? 1;
  const mcpStatus = status?.mcp_server ?? 'Loading';

  const coreVariant = healthToneToBadgeVariant(classifyHealthStatus(coreStatus));
  const storageVariant = healthToneToBadgeVariant(
    classifyHealthStatus(storageStatus),
  );
  const clusterVariant = healthToneToBadgeVariant(
    managersOnline > 0 ? 'healthy' : 'error',
  );
  const mcpVariant = healthToneToBadgeVariant(classifyHealthStatus(mcpStatus));

  const latestRuns = recentRuns.slice(0, 5);

  return (
    <div id="dashboard" className="space-y-6">
      <section aria-labelledby="health-heading" className="space-y-3">
        <div className="flex items-center justify-between">
          <h2 id="health-heading" className="text-sm font-semibold uppercase tracking-wider text-muted-foreground">
            System Health
          </h2>
        </div>

        <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
          <Card id="card-evento">
            <CardHeader className="flex-row items-center justify-between space-y-0 pb-1">
              <CardTitle className="flex items-center gap-2">
                <RunManagerIcon className="size-4 text-primary" />
                Core Engine
              </CardTitle>
              <Badge id="badge-evento" variant={coreVariant}>
                <span id="status-evento">{coreStatus}</span>
              </Badge>
            </CardHeader>
            <CardContent>
              <div id="uptime" className="text-2xl font-bold tabular-nums">
                {formatUptime(status?.uptime_seconds)}
              </div>
              <p className="text-xs text-muted-foreground mt-1 tabular-nums">
                Uptime ({status?.uptime_seconds ?? 0}s)
              </p>
            </CardContent>
          </Card>

          <Card id="card-storage">
            <CardHeader className="flex-row items-center justify-between space-y-0 pb-1">
              <CardTitle className="flex items-center gap-2">
                <SledStorageIcon className="size-4 text-emerald-500" />
                Unified Storage
              </CardTitle>
              <Badge id="badge-storage" variant={storageVariant}>
                <span id="status-storage">{storageStatus}</span>
              </Badge>
            </CardHeader>
            <CardContent>
              <div className="text-2xl font-bold">{storageLabel}</div>
              <p className="text-xs text-muted-foreground mt-1">
                {storageLabel === 'PostgreSQL'
                  ? 'Shared multi-manager SQL store'
                  : 'Embedded SQLite (WAL mode)'}
              </p>
            </CardContent>
          </Card>

          <Card
            id="card-cluster"
            role={onOpenCluster ? 'button' : undefined}
            tabIndex={onOpenCluster ? 0 : undefined}
            onClick={onOpenCluster}
            onKeyDown={(e) => {
              if (onOpenCluster && (e.key === 'Enter' || e.key === ' ')) {
                e.preventDefault();
                onOpenCluster();
              }
            }}
            className={onOpenCluster ? 'cursor-pointer hover:border-primary/50 transition-colors' : undefined}
          >
            <CardHeader className="flex-row items-center justify-between space-y-0 pb-1">
              <CardTitle className="flex items-center gap-2">
                <Network className="size-4 text-sky-500" />
                Cluster Topology
              </CardTitle>
              <Badge id="badge-cluster" variant={clusterVariant}>
                <span id="status-cluster">{clusterMode}</span>
              </Badge>
            </CardHeader>
            <CardContent>
              <div className="text-2xl font-bold tabular-nums">
                {managersOnline} Mgr · {workersOnline} Wkr
              </div>
              <p className="text-xs text-muted-foreground mt-1">
                Click to inspect live nodes &amp; pills
              </p>
            </CardContent>
          </Card>

          <Card id="card-mcp">
            <CardHeader className="flex-row items-center justify-between space-y-0 pb-1">
              <CardTitle className="flex items-center gap-2">
                <McpToolingIcon className="size-4 text-violet-500" />
                MCP Server
              </CardTitle>
              <Badge id="badge-mcp" variant={mcpVariant}>
                <span id="status-mcp">{mcpStatus}</span>
              </Badge>
            </CardHeader>
            <CardContent>
              <div className="text-2xl font-bold">
                {classifyHealthStatus(mcpStatus) === 'healthy' ? 'SSE Active' : 'Inactive'}
              </div>
              <p className="text-xs text-muted-foreground mt-1">AI agent control plane</p>
            </CardContent>
          </Card>
        </div>
      </section>

      {concurrencySettings && (
        <section aria-labelledby="concurrency-limits-heading" className="space-y-3">
          <Card id="card-concurrency-limits">
            <CardHeader className="flex-row flex-wrap items-center justify-between gap-3 space-y-0">
              <div className="space-y-1">
                <div className="flex flex-wrap items-center gap-2">
                  <CardTitle
                    id="concurrency-limits-heading"
                    className="text-base flex items-center gap-2"
                  >
                    <SlidersHorizontal className="size-4 text-primary" />
                    Server Concurrency Limits
                  </CardTitle>
                  <Badge variant="outline" className="text-[11px] font-mono">
                    source: {concurrencySettings.source}
                  </Badge>
                  {concurrencySettings.over_limit && (
                    <Badge id="badge-over-limit" variant="warning" className="gap-1">
                      <AlertTriangle className="size-3" />
                      Over Limit — running tests unaffected
                    </Badge>
                  )}
                </div>
                <CardDescription>
                  Runtime admission caps enforced for newly submitted runs without interrupting active executions.
                </CardDescription>
              </div>
              {!editingLimits && (
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  onClick={startEditingLimits}
                >
                  <Pencil className="size-3.5" />
                  Edit Limits
                </Button>
              )}
            </CardHeader>
            <CardContent className="space-y-4">
              <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
                <div className="rounded-lg border border-border bg-muted/30 p-3.5 space-y-2">
                  <div className="flex items-center justify-between text-xs">
                    <span className="font-semibold uppercase tracking-wider text-muted-foreground">
                      Concurrent Runs
                    </span>
                    <span id="concurrency-runs-ratio" className="font-bold tabular-nums">
                      {concurrencySettings.active_runs} / {concurrencySettings.max_concurrent_runs}
                    </span>
                  </div>
                  <div className="h-2 w-full rounded-full bg-muted overflow-hidden">
                    <div
                      className={cn(
                        'h-full transition-all duration-300',
                        concurrencySettings.active_runs > concurrencySettings.max_concurrent_runs
                          ? 'bg-amber-500'
                          : 'bg-primary',
                      )}
                      style={{
                        width: `${Math.min(
                          100,
                          (concurrencySettings.active_runs /
                            Math.max(1, concurrencySettings.max_concurrent_runs)) *
                            100,
                        ).toFixed(1)}%`,
                      }}
                    />
                  </div>
                </div>

                <div className="rounded-lg border border-border bg-muted/30 p-3.5 space-y-2">
                  <div className="flex items-center justify-between text-xs">
                    <span className="font-semibold uppercase tracking-wider text-muted-foreground">
                      Active Virtual Users
                    </span>
                    <span id="concurrency-vus-ratio" className="font-bold tabular-nums">
                      {concurrencySettings.active_vus} / {concurrencySettings.max_active_vus}
                    </span>
                  </div>
                  <div className="h-2 w-full rounded-full bg-muted overflow-hidden">
                    <div
                      className={cn(
                        'h-full transition-all duration-300',
                        concurrencySettings.active_vus > concurrencySettings.max_active_vus
                          ? 'bg-amber-500'
                          : 'bg-sky-500',
                      )}
                      style={{
                        width: `${Math.min(
                          100,
                          (concurrencySettings.active_vus /
                            Math.max(1, concurrencySettings.max_active_vus)) *
                            100,
                        ).toFixed(1)}%`,
                      }}
                    />
                  </div>
                </div>
              </div>

              {limitsError && (
                <Alert id="concurrency-limits-error" variant="destructive">
                  <AlertTriangle className="size-4" />
                  <AlertTitle>Concurrency Update Failed</AlertTitle>
                  <AlertDescription className="text-xs font-mono">{limitsError}</AlertDescription>
                </Alert>
              )}

              {editingLimits && (
                <form
                  noValidate
                  onSubmit={(e) => void handleSaveLimits(e)}
                  className="grid grid-cols-1 sm:grid-cols-3 gap-3 items-end rounded-lg border border-border bg-muted/20 p-3.5"
                >
                  <div className="space-y-1.5">
                    <label
                      htmlFor="input-max-concurrent-runs"
                      className="text-xs font-medium text-muted-foreground block"
                    >
                      Max Concurrent Runs (1–{concurrencySettings.max_concurrent_runs_cap.toLocaleString()})
                    </label>
                    <Input
                      id="input-max-concurrent-runs"
                      type="number"
                      min={1}
                      max={concurrencySettings.max_concurrent_runs_cap}
                      value={runsInput}
                      onChange={(e) => setRunsInput(e.target.value)}
                      disabled={savingLimits}
                    />
                  </div>
                  <div className="space-y-1.5">
                    <label
                      htmlFor="input-max-active-vus"
                      className="text-xs font-medium text-muted-foreground block"
                    >
                      Max Active VUs (1–{concurrencySettings.max_active_vus_cap.toLocaleString()})
                    </label>
                    <Input
                      id="input-max-active-vus"
                      type="number"
                      min={1}
                      max={concurrencySettings.max_active_vus_cap}
                      value={vusInput}
                      onChange={(e) => setVusInput(e.target.value)}
                      disabled={savingLimits}
                    />
                  </div>
                  <div className="flex items-center gap-2 justify-end">
                    <Button
                      type="button"
                      variant="ghost"
                      size="sm"
                      disabled={savingLimits}
                      onClick={() => {
                        setEditingLimits(false);
                        setLimitsError(null);
                      }}
                    >
                      Cancel
                    </Button>
                    <Button type="submit" size="sm" disabled={savingLimits}>
                      {savingLimits ? 'Saving...' : 'Save Limits'}
                    </Button>
                  </div>
                </form>
              )}
            </CardContent>
          </Card>
        </section>
      )}

      <section aria-labelledby="metrics-heading" className="space-y-3">
        <h2 id="metrics-heading" className="text-sm font-semibold uppercase tracking-wider text-muted-foreground">
          System Metrics (Past 2 Hours)
        </h2>
        <MetricsCharts history={metricsHistory} />
      </section>

      <section aria-labelledby="recent-runs-heading" className="space-y-3">
        <Card>
          <CardHeader className="flex-row items-center justify-between space-y-0">
            <div>
              <CardTitle id="recent-runs-heading" className="text-base">
                Recent Test Runs
              </CardTitle>
              <CardDescription>
                Latest executions stored in SQL. Click any row to inspect VU timelines.
              </CardDescription>
            </div>
            <Button variant="outline" size="sm" onClick={onViewAllRuns}>
              View All Runs
              <ArrowRight className="size-3.5" />
            </Button>
          </CardHeader>
          <CardContent className="p-0">
            {latestRuns.length === 0 ? (
              <div className="px-5 pb-5 text-xs text-muted-foreground">
                No test runs recorded yet. Submit a plan via CLI, REST API, or MCP.
              </div>
            ) : (
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Namespace</TableHead>
                    <TableHead>Run ID</TableHead>
                    <TableHead>Status</TableHead>
                    <TableHead>VUs</TableHead>
                    <TableHead>Duration</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {latestRuns.map((run) => (
                    <TableRow
                      key={run.run_id}
                      className="cursor-pointer"
                      onClick={() => onInspectRun(run.run_id)}
                    >
                      <TableCell className="font-medium">
                        {run.plan?.namespace ?? 'unknown'}
                      </TableCell>
                      <TableCell className="font-mono text-xs text-muted-foreground">
                        {run.run_id.substring(0, 8)}...
                      </TableCell>
                      <TableCell>
                        <RunStatusBadge run={run} />
                      </TableCell>
                      <TableCell className="tabular-nums">
                        {run.plan?.config?.virtual_users ?? 0}
                      </TableCell>
                      <TableCell className="tabular-nums">
                        {formatDurationMs(run.elapsed_ms)}
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            )}
          </CardContent>
        </Card>
      </section>
    </div>
  );
}
