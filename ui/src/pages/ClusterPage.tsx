import * as React from 'react';
import {
  AlertTriangle,
  Cpu,
  Crown,
  HardDrive,
  RefreshCw,
  Server,
  X,
} from 'lucide-react';
import { fetchClusterTopology } from '@/api/client';
import type {
  ClusterTopologyResponse,
  ManagerTopologyItem,
  NodeLiveness,
  WorkerAvailabilityState,
  WorkerTopologyItem,
} from '@/api/types';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { formatTimestamp } from '@/lib/format';
import { cn } from '@/lib/utils';

interface ClusterPageProps {
  autoRefresh: boolean;
  onInspectRun: (runId: string) => void;
}

const AVAILABILITY_META: Record<
  WorkerAvailabilityState,
  { label: string; pillClass: string; dotClass: string; badgeVariant: 'success' | 'warning' | 'info' | 'destructive' }
> = {
  available: {
    label: 'Available',
    pillClass:
      'border-emerald-500/40 bg-emerald-500/12 text-emerald-700 dark:text-emerald-300 hover:bg-emerald-500/20',
    dotClass: 'bg-emerald-500',
    badgeVariant: 'success',
  },
  busy: {
    label: 'Busy / Degraded',
    pillClass:
      'border-amber-500/40 bg-amber-500/12 text-amber-700 dark:text-amber-300 hover:bg-amber-500/20',
    dotClass: 'bg-amber-500',
    badgeVariant: 'warning',
  },
  saturated: {
    label: 'Saturated / Draining',
    pillClass:
      'border-sky-500/40 bg-sky-500/12 text-sky-700 dark:text-sky-300 hover:bg-sky-500/20',
    dotClass: 'bg-sky-500',
    badgeVariant: 'info',
  },
  offline: {
    label: 'Offline',
    pillClass:
      'border-red-500/40 bg-red-500/12 text-red-700 dark:text-red-300 hover:bg-red-500/20',
    dotClass: 'bg-red-500',
    badgeVariant: 'destructive',
  },
};

function livenessBadge(liveness: NodeLiveness): {
  label: string;
  variant: 'success' | 'warning' | 'destructive';
  dotClass: string;
} {
  if (liveness === 'online') {
    return { label: 'Online', variant: 'success', dotClass: 'bg-emerald-500' };
  }
  if (liveness === 'stale') {
    return { label: 'Stale', variant: 'warning', dotClass: 'bg-amber-500' };
  }
  return { label: 'Offline', variant: 'destructive', dotClass: 'bg-red-500' };
}

function compareLivenessAndHeartbeat(
  a: { liveness: NodeLiveness; last_heartbeat_at: string },
  b: { liveness: NodeLiveness; last_heartbeat_at: string },
): number {
  const rank = { online: 0, stale: 1, offline: 2 };
  const livenessOrder = (rank[a.liveness] ?? 2) - (rank[b.liveness] ?? 2);
  if (livenessOrder !== 0) return livenessOrder;
  const aTime = Date.parse(a.last_heartbeat_at);
  const bTime = Date.parse(b.last_heartbeat_at);
  const aValid = Number.isFinite(aTime);
  const bValid = Number.isFinite(bTime);
  if (aValid && bValid && aTime !== bTime) return bTime - aTime;
  if (aValid !== bValid) return aValid ? -1 : 1;
  return 0;
}

function sortWorkers(workers: WorkerTopologyItem[]): WorkerTopologyItem[] {
  return [...workers].sort((a, b) =>
    compareLivenessAndHeartbeat(a, b) || a.worker_id.localeCompare(b.worker_id),
  );
}

function sortManagers(managers: ManagerTopologyItem[]): ManagerTopologyItem[] {
  return [...managers].sort((a, b) => {
    const aLeader = a.liveness === 'online' && a.is_scheduler_leader;
    const bLeader = b.liveness === 'online' && b.is_scheduler_leader;
    if (aLeader !== bLeader) return aLeader ? -1 : 1;
    return compareLivenessAndHeartbeat(a, b) || a.manager_id.localeCompare(b.manager_id);
  });
}

export function ClusterPage({ autoRefresh, onInspectRun }: ClusterPageProps) {
  const [topology, setTopology] = React.useState<ClusterTopologyResponse | null>(null);
  const [loading, setLoading] = React.useState(true);
  const [error, setError] = React.useState<string | null>(null);
  const [selectedWorkerId, setSelectedWorkerId] = React.useState<string | null>(null);
  const [refreshing, setRefreshing] = React.useState(false);

  const loadTopology = React.useCallback(async (signal?: AbortSignal) => {
    try {
      const next = await fetchClusterTopology(signal);
      if (!signal?.aborted) {
        setTopology(next);
        setError(null);
        setLoading(false);
      }
    } catch (err) {
      if (!signal?.aborted) {
        setError(err instanceof Error ? err.message : 'Failed to load cluster topology');
        setLoading(false);
      }
    }
  }, []);

  React.useEffect(() => {
    const controller = new AbortController();
    void loadTopology(controller.signal);
    return () => controller.abort();
  }, [loadTopology]);

  React.useEffect(() => {
    if (!autoRefresh) return;
    const timer = window.setInterval(() => {
      void loadTopology();
    }, 5000);
    return () => window.clearInterval(timer);
  }, [autoRefresh, loadTopology]);

  const handleManualRefresh = async () => {
    setRefreshing(true);
    await loadTopology();
    setRefreshing(false);
  };

  const selectedWorker: WorkerTopologyItem | null = React.useMemo(() => {
    if (!topology || !selectedWorkerId) return null;
    for (const m of topology.managers) {
      const found = m.workers.find((w) => w.worker_id === selectedWorkerId);
      if (found) return found;
    }
    return (
      topology.unassigned_workers.find((w) => w.worker_id === selectedWorkerId) ?? null
    );
  }, [topology, selectedWorkerId]);

  const summary = topology?.summary;
  const managers = React.useMemo(() => sortManagers(topology?.managers ?? []), [topology]);
  const unassignedWorkers = React.useMemo(
    () => sortWorkers(topology?.unassigned_workers ?? []),
    [topology],
  );

  return (
    <div id="cluster-page" className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h2 className="text-lg font-semibold tracking-tight">Cluster Topology</h2>
          <p className="text-xs text-muted-foreground">
            Live Manager control-plane nodes, Worker availability headroom, and active VU shards
            {topology?.storage_backend ? ` · Storage: ${topology.storage_backend}` : ''}
          </p>
        </div>
        <Button
          variant="outline"
          size="sm"
          onClick={() => void handleManualRefresh()}
          disabled={refreshing}
        >
          <RefreshCw className={cn('size-3.5', refreshing && 'animate-spin')} />
          <span>Refresh Topology</span>
        </Button>
      </div>

      {error && (
        <Alert variant="destructive">
          <AlertTriangle className="size-4" />
          <AlertTitle>Cluster Topology Unavailable</AlertTitle>
          <AlertDescription>{error}</AlertDescription>
        </Alert>
      )}

      {/* KPI Summary Cards */}
      <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
        <Card id="kpi-managers-online">
          <CardHeader className="pb-1">
            <CardTitle className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">
              Managers Online
            </CardTitle>
          </CardHeader>
          <CardContent>
            <div className="text-2xl font-bold tabular-nums">
              {summary ? `${summary.managers_online} / ${summary.managers_total}` : '—'}
            </div>
            <p className="text-xs text-muted-foreground mt-1">Stateless control-plane nodes</p>
          </CardContent>
        </Card>

        <Card id="kpi-workers-online">
          <CardHeader className="pb-1">
            <CardTitle className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">
              Workers Online
            </CardTitle>
          </CardHeader>
          <CardContent>
            <div className="text-2xl font-bold tabular-nums">
              {summary ? `${summary.workers_online} / ${summary.workers_total}` : '—'}
            </div>
            <p className="text-xs text-muted-foreground mt-1">Registered VU execution agents</p>
          </CardContent>
        </Card>

        <Card id="kpi-vu-capacity">
          <CardHeader className="pb-1">
            <CardTitle className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">
              Available VU Capacity
            </CardTitle>
          </CardHeader>
          <CardContent>
            <div className="text-2xl font-bold tabular-nums">
              {summary
                ? `${summary.effective_available_vus} / ${summary.total_vu_capacity}`
                : '—'}
            </div>
            <p className="text-xs text-muted-foreground mt-1 tabular-nums">
              {summary ? `${summary.active_vus} active VUs executing` : 'Headroom adjusted'}
            </p>
          </CardContent>
        </Card>

        <Card id="kpi-queue-shards">
          <CardHeader className="pb-1">
            <CardTitle className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">
              Queued Runs &amp; Active Shards
            </CardTitle>
          </CardHeader>
          <CardContent>
            <div className="text-2xl font-bold tabular-nums">
              {summary ? `${summary.queued_runs} queued · ${summary.active_shards} shards` : '—'}
            </div>
            <p className="text-xs text-muted-foreground mt-1 tabular-nums">
              {summary ? `${summary.queued_vus} queued VUs in FIFO` : 'FIFO cluster queue'}
            </p>
          </CardContent>
        </Card>
      </div>

      {/* Availability Pill Color Legend */}
      <div
        aria-label="Worker availability legend"
        className="flex flex-wrap items-center gap-3 rounded-lg border border-border bg-muted/30 px-3.5 py-2.5 text-xs"
      >
        <span className="font-semibold text-muted-foreground uppercase tracking-wider text-[11px]">
          Worker Availability:
        </span>
        {(['available', 'busy', 'saturated', 'offline'] as WorkerAvailabilityState[]).map(
          (stateKey) => {
            const meta = AVAILABILITY_META[stateKey];
            return (
              <span
                key={stateKey}
                className={cn(
                  'inline-flex items-center gap-1.5 rounded-[4px] border px-2.5 py-0.5 text-[11px] font-medium',
                  meta.pillClass,
                )}
              >
                <span className={cn('size-2 rounded-full', meta.dotClass)} />
                {meta.label}
              </span>
            );
          },
        )}
      </div>

      {/* Selected Worker Detail Telemetry Card */}
      {selectedWorker && (
        <Card id="worker-detail-panel" className="border-primary/40">
          <CardHeader className="flex-row items-start justify-between space-y-0 pb-2">
            <div className="space-y-1">
              <div className="flex flex-wrap items-center gap-2">
                <CardTitle className="text-base font-mono">{selectedWorker.worker_id}</CardTitle>
                <Badge variant={AVAILABILITY_META[selectedWorker.availability_state].badgeVariant}>
                  {AVAILABILITY_META[selectedWorker.availability_state].label}
                </Badge>
                <Badge variant="outline" className="font-mono text-[11px]">
                  {selectedWorker.kind}
                </Badge>
              </div>
              <CardDescription className="font-mono text-xs">
                Host: {selectedWorker.hostname} · Manager: {selectedWorker.manager_id} · Status:{' '}
                {selectedWorker.status} · Version: {selectedWorker.version}
              </CardDescription>
            </div>
            <Button
              variant="ghost"
              size="icon"
              className="size-7"
              onClick={() => setSelectedWorkerId(null)}
              aria-label="Close worker details"
            >
              <X className="size-4" />
            </Button>
          </CardHeader>
          <CardContent className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-6 gap-3 text-xs">
            <div className="rounded-md border border-border bg-muted/30 p-2.5">
              <div className="text-muted-foreground">Active / Max VUs</div>
              <div className="mt-1 text-sm font-semibold tabular-nums text-foreground">
                {selectedWorker.active_vus} / {selectedWorker.max_vus}
              </div>
            </div>
            <div className="rounded-md border border-border bg-muted/30 p-2.5">
              <div className="text-muted-foreground">Effective Available</div>
              <div className="mt-1 text-sm font-semibold tabular-nums text-foreground">
                {selectedWorker.effective_available_vus} VUs
              </div>
            </div>
            <div className="rounded-md border border-border bg-muted/30 p-2.5">
              <div className="text-muted-foreground">CPU Usage</div>
              <div className="mt-1 text-sm font-semibold tabular-nums text-foreground">
                {selectedWorker.cpu_pct.toFixed(1)}%
              </div>
            </div>
            <div className="rounded-md border border-border bg-muted/30 p-2.5">
              <div className="text-muted-foreground">Memory Usage</div>
              <div className="mt-1 text-sm font-semibold tabular-nums text-foreground">
                {selectedWorker.mem_pct.toFixed(1)}% ({selectedWorker.mem_used_mb.toFixed(0)} /{' '}
                {selectedWorker.mem_total_mb.toFixed(0)} MB)
              </div>
            </div>
            <div className="rounded-md border border-border bg-muted/30 p-2.5">
              <div className="text-muted-foreground">Active Shards</div>
              <div className="mt-1 text-sm font-semibold tabular-nums text-foreground">
                {selectedWorker.active_shards}
              </div>
            </div>
            <div className="rounded-md border border-border bg-muted/30 p-2.5">
              <div className="text-muted-foreground">Last Heartbeat</div>
              <div className="mt-1 text-sm font-semibold tabular-nums text-foreground">
                {selectedWorker.heartbeat_age_secs}s ago
              </div>
            </div>
          </CardContent>
        </Card>
      )}

      {/* Orphaned / Unassigned Workers Alert */}
      {topology && topology.unassigned_workers.length > 0 && (
        <Alert id="unassigned-workers-alert" variant="warning">
          <AlertTriangle className="size-4" />
          <AlertTitle>
            Unassigned or Orphaned Workers ({topology.unassigned_workers.length})
          </AlertTitle>
          <AlertDescription className="space-y-2 pt-1">
            <p className="text-xs">
              These workers last reported to a manager that is currently offline or unregistered.
            </p>
            <div className="flex flex-wrap gap-2">
              {unassignedWorkers.map((w) => {
                const meta = AVAILABILITY_META[w.availability_state];
                return (
                  <button
                    key={w.worker_id}
                    type="button"
                    data-availability={w.availability_state}
                    onClick={() =>
                      setSelectedWorkerId((cur) =>
                        cur === w.worker_id ? null : w.worker_id,
                      )
                    }
                    className={cn(
                      'inline-flex items-center gap-2 rounded-[4px] border px-3 py-1 text-xs font-medium transition-colors',
                      meta.pillClass,
                      selectedWorkerId === w.worker_id && 'ring-2 ring-primary ring-offset-1',
                    )}
                  >
                    <span className={cn('size-2 rounded-full shrink-0', meta.dotClass)} />
                    <span className="font-medium">{w.worker_id}</span>
                    <span className="tabular-nums font-semibold">
                      {w.active_vus}/{w.max_vus} VUs
                    </span>
                  </button>
                );
              })}
            </div>
          </AlertDescription>
        </Alert>
      )}

      {/* Manager Cards with Associated Worker Pills */}
      {loading && !topology ? (
        <Card>
          <CardContent className="py-8 text-center text-sm text-muted-foreground">
            Loading cluster topology...
          </CardContent>
        </Card>
      ) : topology && topology.managers.length === 0 ? (
        <Card>
          <CardContent className="py-8 text-center text-sm text-muted-foreground">
            No managers registered yet. Start Evento in server mode to register a control-plane
            node.
          </CardContent>
        </Card>
      ) : (
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
          {managers.map((mgr) => {
            const live = livenessBadge(mgr.liveness);
            return (
              <Card key={mgr.manager_id} data-manager-id={mgr.manager_id}>
                <CardHeader className="pb-3 space-y-2">
                  <div className="flex flex-wrap items-start justify-between gap-2">
                    <div className="flex items-center gap-2 min-w-0">
                      <Server className="size-4 text-primary shrink-0" />
                      <CardTitle className="text-base font-mono truncate">
                        {mgr.manager_id}
                      </CardTitle>
                      {mgr.is_scheduler_leader && (
                        <Badge variant="warning" className="gap-1">
                          <Crown className="size-3" />
                          Leader
                        </Badge>
                      )}
                    </div>
                    <Badge variant={live.variant} className="gap-1.5">
                      <span className={cn('size-1.5 rounded-full', live.dotClass)} />
                      {live.label}
                    </Badge>
                  </div>
                  <dl aria-label="Manager telemetry" className="grid grid-cols-2 gap-2 sm:grid-cols-3 xl:grid-cols-5">
                    <div className="rounded-md border border-border bg-muted/30 px-2.5 py-2">
                      <dt className="text-[11px] font-medium text-muted-foreground">Mode</dt>
                      <dd className="mt-0.5 text-sm font-semibold text-foreground">{mgr.mode}</dd>
                    </div>
                    <div className="rounded-md border border-border bg-muted/30 px-2.5 py-2">
                      <dt className="text-[11px] font-medium text-muted-foreground">Version</dt>
                      <dd className="mt-0.5 text-sm font-semibold tabular-nums text-foreground">v{mgr.version}</dd>
                    </div>
                    <div className="rounded-md border border-border bg-muted/30 px-2.5 py-2">
                      <dt className="flex items-center gap-1 text-[11px] font-medium text-muted-foreground"><Cpu className="size-3" aria-hidden="true" /> CPU</dt>
                      <dd className="mt-0.5 text-sm font-semibold tabular-nums text-foreground">{mgr.cpu_pct.toFixed(1)}%</dd>
                    </div>
                    <div className="rounded-md border border-border bg-muted/30 px-2.5 py-2">
                      <dt className="flex items-center gap-1 text-[11px] font-medium text-muted-foreground"><HardDrive className="size-3" aria-hidden="true" /> Memory</dt>
                      <dd className="mt-0.5 text-sm font-semibold tabular-nums text-foreground">{mgr.rss_mb.toFixed(1)} MB</dd>
                    </div>
                    <div className="rounded-md border border-border bg-muted/30 px-2.5 py-2">
                      <dt className="text-[11px] font-medium text-muted-foreground">Heartbeat</dt>
                      <dd className="mt-0.5 text-sm font-semibold tabular-nums text-foreground">{mgr.heartbeat_age_secs}s ago</dd>
                    </div>
                  </dl>
                </CardHeader>
                <CardContent className="space-y-2">
                  <div className="text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
                    Associated Workers ({mgr.workers.length})
                  </div>
                  {mgr.workers.length === 0 ? (
                    <p className="text-xs text-muted-foreground">
                      No workers currently associated with this manager.
                    </p>
                  ) : (
                    <div className="flex flex-wrap gap-2">
                      {sortWorkers(mgr.workers).map((w) => {
                        const meta = AVAILABILITY_META[w.availability_state];
                        const isSelected = selectedWorkerId === w.worker_id;
                        return (
                          <button
                            key={w.worker_id}
                            type="button"
                            data-availability={w.availability_state}
                            aria-label={`Worker ${w.worker_id} (${meta.label})`}
                            onClick={() =>
                              setSelectedWorkerId((cur) =>
                                cur === w.worker_id ? null : w.worker_id,
                              )
                            }
                            className={cn(
                              'inline-flex items-center gap-2 rounded-[4px] border px-3 py-1 text-xs font-medium transition-colors',
                              meta.pillClass,
                              isSelected && 'ring-2 ring-primary ring-offset-1',
                            )}
                          >
                            <span
                              className={cn('size-2 rounded-full shrink-0', meta.dotClass)}
                            />
                            <span className="font-medium">{w.worker_id}</span>
                            <span className="tabular-nums font-semibold">
                              {w.active_vus}/{w.max_vus} VUs
                            </span>
                          </button>
                        );
                      })}
                    </div>
                  )}
                </CardContent>
              </Card>
            );
          })}
        </div>
      )}

      {/* Active Shards Table */}
      {topology && topology.active_shards.length > 0 && (
        <Card id="active-shards-card">
          <CardHeader>
            <CardTitle className="text-base">Active Shard Leases</CardTitle>
            <CardDescription>
              VU ranges currently queued or executing across worker nodes
            </CardDescription>
          </CardHeader>
          <CardContent className="p-0">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Run ID</TableHead>
                  <TableHead>Shard</TableHead>
                  <TableHead>VU Range</TableHead>
                  <TableHead>Worker</TableHead>
                  <TableHead>Status</TableHead>
                  <TableHead>Lease Expires</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {topology.active_shards.map((shard) => (
                  <TableRow key={shard.shard_id}>
                    <TableCell>
                      <Button
                        variant="link"
                        size="sm"
                        className="h-auto p-0 font-mono text-xs"
                        onClick={() => onInspectRun(shard.run_id)}
                      >
                        {shard.run_id.substring(0, 8)}...
                      </Button>
                    </TableCell>
                    <TableCell className="font-mono text-xs tabular-nums">
                      #{shard.shard_index} / {shard.total_shards}
                    </TableCell>
                    <TableCell className="font-mono text-xs tabular-nums">
                      {shard.vu_start}..{shard.vu_end}
                    </TableCell>
                    <TableCell className="font-mono text-xs">
                      {shard.worker_id ?? shard.target_worker_id ?? 'unassigned'}
                    </TableCell>
                    <TableCell>
                      <Badge variant="outline">{shard.status}</Badge>
                    </TableCell>
                    <TableCell className="text-xs text-muted-foreground tabular-nums">
                      {formatTimestamp(shard.lease_expires_at)}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </CardContent>
        </Card>
      )}
    </div>
  );
}
