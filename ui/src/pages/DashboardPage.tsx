import * as React from 'react';
import {
  AlertTriangle,
  ArrowRight,
  Database,
  Network,
  Pencil,
  SlidersHorizontal,
} from 'lucide-react';
import {
  updateConcurrencySettings,
  updateFlightLimits,
  updateStorageSettings,
} from '@/api/client';
import type {
  ConcurrencySettings,
  FlightLimitsSettings,
  RunDetail,
  StoragePoolSettings,
  SystemMetricSnapshot,
  SystemStatus,
} from '@/api/types';
import {
  McpToolingIcon,
  RunManagerIcon,
  SledStorageIcon,
} from '@/components/icons/atlasuri-icons';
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
  type HealthTone,
} from '@/lib/format';
import { cn } from '@/lib/utils';

interface DashboardPageProps {
  status: SystemStatus | null;
  metricsHistory: SystemMetricSnapshot[];
  recentRuns: RunDetail[];
  concurrencySettings?: ConcurrencySettings | null;
  onConcurrencySettingsUpdated?: (next: ConcurrencySettings) => void;
  storageSettings?: StoragePoolSettings | null;
  onStorageSettingsUpdated?: (next: StoragePoolSettings) => void;
  flightLimits?: FlightLimitsSettings | null;
  onFlightLimitsUpdated?: (next: FlightLimitsSettings) => void;
  onInspectRun: (runId: string) => void;
  onViewAllRuns: () => void;
  onOpenCluster?: () => void;
  theme?: 'dark' | 'light';
  fontScale?: number;
}

function healthDotColor(tone: HealthTone, info?: boolean): string {
  if (tone === 'healthy') {
    return info ? 'var(--status-info)' : 'var(--status-success)';
  }
  if (tone === 'degraded') return 'var(--status-warning)';
  return 'var(--status-danger)';
}

function concurrencyBarMeta(active: number, max: number): {
  pct: number;
  tone: 'accent' | 'warning' | 'danger';
  color: string;
} {
  const pct = (active / Math.max(1, max)) * 100;
  if (pct >= 90) {
    return { pct, tone: 'danger', color: 'var(--status-danger)' };
  }
  if (pct >= 70) {
    return { pct, tone: 'warning', color: 'var(--status-warning)' };
  }
  return { pct, tone: 'accent', color: 'var(--accent-primary)' };
}

export function DashboardPage({
  status,
  metricsHistory,
  recentRuns,
  concurrencySettings = null,
  onConcurrencySettingsUpdated,
  storageSettings = null,
  onStorageSettingsUpdated,
  flightLimits = null,
  onFlightLimitsUpdated,
  onInspectRun,
  onViewAllRuns,
  onOpenCluster,
  theme,
  fontScale = 1,
}: DashboardPageProps) {
  const [editingLimits, setEditingLimits] = React.useState(false);
  const [runsInput, setRunsInput] = React.useState('');
  const [vusInput, setVusInput] = React.useState('');
  const [savingLimits, setSavingLimits] = React.useState(false);
  const [limitsError, setLimitsError] = React.useState<string | null>(null);

  const [editingStoragePool, setEditingStoragePool] = React.useState(false);
  const [poolMaxInput, setPoolMaxInput] = React.useState('');
  const [savingStoragePool, setSavingStoragePool] = React.useState(false);
  const [storagePoolError, setStoragePoolError] = React.useState<string | null>(null);

  const [editingFlightLimits, setEditingFlightLimits] = React.useState(false);
  const [flightMaxMbInput, setFlightMaxMbInput] = React.useState('');
  const [flightMaxRowsInput, setFlightMaxRowsInput] = React.useState('');
  const [savingFlightLimits, setSavingFlightLimits] = React.useState(false);
  const [flightLimitsError, setFlightLimitsError] = React.useState<string | null>(null);

  React.useEffect(() => {
    if (!editingFlightLimits && flightLimits) {
      setFlightMaxMbInput(String(Math.round((flightLimits.max_bytes / (1024 * 1024)) * 100) / 100));
      setFlightMaxRowsInput(flightLimits.max_rows ? String(flightLimits.max_rows) : '');
    }
  }, [flightLimits, editingFlightLimits]);

  const handleSaveFlightLimits = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!flightLimits) return;
    const parsedMb = Number(flightMaxMbInput);
    const maxBytes = Math.round(parsedMb * 1024 * 1024);
    if (!Number.isFinite(parsedMb) || maxBytes < flightLimits.min_max_bytes || maxBytes > flightLimits.max_bytes_cap) {
      setFlightLimitsError(
        `Max bytes must be between ${flightLimits.min_max_bytes.toLocaleString()} bytes and ${Math.round(flightLimits.max_bytes_cap / (1024 * 1024))} MiB`,
      );
      return;
    }
    const rowsTrim = flightMaxRowsInput.trim();
    const payload: { max_bytes: number; max_rows?: number; clear_max_rows?: boolean } = {
      max_bytes: maxBytes,
    };
    if (rowsTrim === '') {
      payload.clear_max_rows = true;
    } else {
      const parsedRows = Number(rowsTrim);
      if (!Number.isInteger(parsedRows) || parsedRows < 1 || parsedRows > flightLimits.max_rows_cap) {
        setFlightLimitsError(`Max rows must be an integer between 1 and ${flightLimits.max_rows_cap.toLocaleString()}`);
        return;
      }
      payload.max_rows = parsedRows;
    }
    setSavingFlightLimits(true);
    setFlightLimitsError(null);
    try {
      const updated = await updateFlightLimits(payload);
      onFlightLimitsUpdated?.(updated);
      setEditingFlightLimits(false);
    } catch (err) {
      setFlightLimitsError(err instanceof Error ? err.message : 'Failed to update Arrow Flight limits');
    } finally {
      setSavingFlightLimits(false);
    }
  };

  React.useEffect(() => {
    if (!editingLimits && concurrencySettings) {
      setRunsInput(String(concurrencySettings.max_concurrent_runs));
      setVusInput(String(concurrencySettings.max_active_vus));
    }
  }, [concurrencySettings, editingLimits]);

  React.useEffect(() => {
    if (!editingStoragePool && storageSettings) {
      setPoolMaxInput(String(storageSettings.configured_max_connections));
    }
  }, [storageSettings, editingStoragePool]);

  const startEditingStoragePool = () => {
    if (!storageSettings) return;
    setPoolMaxInput(String(storageSettings.configured_max_connections));
    setStoragePoolError(null);
    setEditingStoragePool(true);
  };

  const handleSaveStoragePool = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!storageSettings) return;
    const parsedMax = Number(poolMaxInput.trim());
    if (
      !Number.isInteger(parsedMax) ||
      parsedMax < 1 ||
      parsedMax > storageSettings.max_connections_cap
    ) {
      setStoragePoolError(
        `Max connections must be an integer between 1 and ${storageSettings.max_connections_cap.toLocaleString()}`,
      );
      return;
    }

    setSavingStoragePool(true);
    setStoragePoolError(null);
    try {
      const updated = await updateStorageSettings({
        db_max_connections: parsedMax,
      });
      onStorageSettingsUpdated?.(updated);
      setEditingStoragePool(false);
    } catch (err) {
      setStoragePoolError(
        err instanceof Error ? err.message : 'Failed to update storage pool settings',
      );
    } finally {
      setSavingStoragePool(false);
    }
  };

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
  const coreStatus = status?.atlasuri_core ?? 'Loading';
  const storageBackendRaw =
    status?.storage_backend ??
    (status?.postgres_store === 'Green' ? 'postgres' : 'sqlite');
  const storageLabel =
    storageBackendRaw.toLowerCase().includes('postgres') ? 'PostgreSQL' : 'SQLite';
  const storageStatus =
    status?.storage_status ?? status?.sled_store ?? 'Loading';
  const clusterMode = status?.cluster_mode ?? 'standalone';
  const managersOnline = status?.managers_online ?? 1;
  const workersOnline = status?.workers_online ?? 1;
  const mcpStatus = status?.mcp_server ?? 'Loading';

  const coreTone = classifyHealthStatus(coreStatus);
  const storageTone = classifyHealthStatus(storageStatus);
  const clusterTone: HealthTone = managersOnline > 0 ? 'healthy' : 'error';
  const mcpTone = classifyHealthStatus(mcpStatus);

  const runsBar = concurrencySettings
    ? concurrencyBarMeta(
        concurrencySettings.active_runs,
        concurrencySettings.max_concurrent_runs,
      )
    : null;
  const vusBar = concurrencySettings
    ? concurrencyBarMeta(
        concurrencySettings.active_vus,
        concurrencySettings.max_active_vus,
      )
    : null;

  const latestRuns = recentRuns.slice(0, 5);

  return (
    <div id="dashboard" className="space-y-6">
      <section aria-labelledby="health-heading" className="space-y-3">
        <div className="flex items-center justify-between">
          <h2 id="health-heading" className="text-ui-13 font-semibold text-[var(--text-secondary)]">
            System health
          </h2>
        </div>

        <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
          <Card id="card-atlasuri" className="py-4 px-5 gap-2">
            <CardHeader className="flex-row items-center justify-between space-y-0 p-0">
              <CardTitle className="flex items-center gap-2">
                <RunManagerIcon className="size-4 text-primary" />
                Core Engine
              </CardTitle>
              <span
                id="badge-atlasuri"
                className="inline-flex items-center gap-1.5 text-ui-12 font-medium text-[var(--text-secondary)]"
              >
                <span
                  className="size-[6px] shrink-0 rounded-full"
                  style={{ backgroundColor: healthDotColor(coreTone) }}
                  aria-hidden="true"
                />
                <span id="status-atlasuri">{coreStatus}</span>
              </span>
            </CardHeader>
            <CardContent className="p-0">
              <div id="uptime" className="text-2xl font-bold tabular-nums">
                {formatUptime(status?.uptime_seconds)}
              </div>
              <p className="text-xs text-muted-foreground mt-1 tabular-nums">
                Uptime ({status?.uptime_seconds ?? 0}s)
              </p>
            </CardContent>
          </Card>

          <Card id="card-storage" className="py-4 px-5 gap-2">
            <CardHeader className="flex-row items-center justify-between space-y-0 p-0">
              <CardTitle className="flex items-center gap-2">
                <SledStorageIcon className="size-4 text-emerald-500" />
                Unified Storage
              </CardTitle>
              <span
                id="badge-storage"
                className="inline-flex items-center gap-1.5 text-ui-12 font-medium text-[var(--text-secondary)]"
              >
                <span
                  className="size-[6px] shrink-0 rounded-full"
                  style={{ backgroundColor: healthDotColor(storageTone) }}
                  aria-hidden="true"
                />
                <span id="status-storage">{storageStatus}</span>
              </span>
            </CardHeader>
            <CardContent className="p-0">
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
            className={cn(
              'py-4 px-5 gap-2',
              onOpenCluster && 'cursor-pointer hover:border-primary/50 transition-colors',
            )}
          >
            <CardHeader className="flex-row items-center justify-between space-y-0 p-0">
              <CardTitle className="flex items-center gap-2">
                <Network className="size-4 text-sky-500" />
                Cluster Topology
              </CardTitle>
              <span
                id="badge-cluster"
                className="inline-flex items-center gap-1.5 text-ui-12 font-medium text-[var(--text-secondary)]"
              >
                <span
                  className="size-[6px] shrink-0 rounded-full"
                  style={{ backgroundColor: healthDotColor(clusterTone, true) }}
                  aria-hidden="true"
                />
                <span id="status-cluster">{clusterMode}</span>
              </span>
            </CardHeader>
            <CardContent className="p-0">
              <div className="text-2xl font-bold tabular-nums">
                {managersOnline} Mgr · {workersOnline} Wkr
              </div>
              <p className="text-xs text-muted-foreground mt-1">
                Click to inspect live nodes &amp; pills
              </p>
            </CardContent>
          </Card>

          <Card id="card-mcp" className="py-4 px-5 gap-2">
            <CardHeader className="flex-row items-center justify-between space-y-0 p-0">
              <CardTitle className="flex items-center gap-2">
                <McpToolingIcon className="size-4 text-violet-500" />
                MCP Server
              </CardTitle>
              <span
                id="badge-mcp"
                className="inline-flex items-center gap-1.5 text-ui-12 font-medium text-[var(--text-secondary)]"
              >
                <span
                  className="size-[6px] shrink-0 rounded-full"
                  style={{ backgroundColor: healthDotColor(mcpTone) }}
                  aria-hidden="true"
                />
                <span id="status-mcp">{mcpStatus}</span>
              </span>
            </CardHeader>
            <CardContent className="p-0">
              <div className="text-2xl font-bold">
                {mcpTone === 'healthy' ? 'SSE Active' : 'Inactive'}
              </div>
              <p className="text-xs text-muted-foreground mt-1">AI agent control plane</p>
            </CardContent>
          </Card>
        </div>
      </section>

      {concurrencySettings && runsBar && vusBar && (
        <section aria-labelledby="concurrency-limits-heading" className="space-y-3">
          <Card id="card-concurrency-limits">
            <CardHeader className="flex-row flex-wrap items-center justify-between gap-3 space-y-0">
              <div className="space-y-1">
                <div className="flex flex-wrap items-center gap-2.5">
                  <h2
                    id="concurrency-limits-heading"
                    className="text-ui-13 font-semibold text-[var(--text-secondary)] flex items-center gap-2"
                  >
                    <SlidersHorizontal className="size-4 text-primary" />
                    Server concurrency limits
                  </h2>
                  <span className="text-ui-12 font-normal text-[var(--text-muted)]">
                    source: {concurrencySettings.source}
                  </span>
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
              <div className="relative grid grid-cols-1 md:grid-cols-2 gap-8">
                <div className="space-y-2.5">
                  <div className="flex items-baseline justify-between gap-3">
                    <span className="text-ui-11 font-medium uppercase tracking-[0.05em] text-[var(--text-secondary)]">
                      Concurrent Runs
                    </span>
                    <div id="concurrency-runs-ratio" className="flex items-baseline gap-1 tabular-nums">
                      <span className="text-ui-24 leading-none font-bold text-foreground tabular-nums">
                        {concurrencySettings.active_runs}
                      </span>
                      <span className="text-ui-14 font-normal text-[var(--text-muted)] tabular-nums">
                        {' '}
                        / {concurrencySettings.max_concurrent_runs}
                      </span>
                    </div>
                  </div>
                  <div className="h-[6px] w-full rounded-[4px] bg-[var(--surface-track)] overflow-hidden">
                    <div
                      data-testid="concurrency-runs-bar"
                      data-bar-tone={runsBar.tone}
                      className="h-full rounded-[4px] transition-all duration-300"
                      style={{
                        width: `${Math.min(100, runsBar.pct).toFixed(1)}%`,
                        backgroundColor: runsBar.color,
                      }}
                    />
                  </div>
                </div>

                <div
                  data-testid="concurrency-grid-divider"
                  className="hidden md:block absolute top-0 bottom-0 left-1/2 w-px -translate-x-1/2 bg-[var(--border-subtle)]"
                  aria-hidden="true"
                />

                <div className="space-y-2.5">
                  <div className="flex items-baseline justify-between gap-3">
                    <span className="text-ui-11 font-medium uppercase tracking-[0.05em] text-[var(--text-secondary)]">
                      Active Virtual Users
                    </span>
                    <div id="concurrency-vus-ratio" className="flex items-baseline gap-1 tabular-nums">
                      <span className="text-ui-24 leading-none font-bold text-foreground tabular-nums">
                        {concurrencySettings.active_vus}
                      </span>
                      <span className="text-ui-14 font-normal text-[var(--text-muted)] tabular-nums">
                        {' '}
                        / {concurrencySettings.max_active_vus}
                      </span>
                    </div>
                  </div>
                  <div className="h-[6px] w-full rounded-[4px] bg-[var(--surface-track)] overflow-hidden">
                    <div
                      data-testid="concurrency-vus-bar"
                      data-bar-tone={vusBar.tone}
                      className="h-full rounded-[4px] transition-all duration-300"
                      style={{
                        width: `${Math.min(100, vusBar.pct).toFixed(1)}%`,
                        backgroundColor: vusBar.color,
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

      {storageSettings && (
        <section aria-labelledby="storage-pool-heading" className="space-y-3">
          <Card id="card-storage-pool">
            <CardHeader className="flex-row flex-wrap items-center justify-between gap-3 space-y-0">
              <div className="space-y-1">
                <div className="flex flex-wrap items-center gap-2.5">
                  <h2
                    id="storage-pool-heading"
                    className="text-ui-13 font-semibold text-[var(--text-secondary)] flex items-center gap-2"
                  >
                    <Database className="size-4 text-primary" />
                    Database connection pool
                  </h2>
                  <span className="text-ui-12 font-normal text-[var(--text-muted)]">
                    {storageSettings.backend} · source: {storageSettings.source}
                  </span>
                  {storageSettings.restart_required && (
                    <Badge id="storage-pool-restart-badge" variant="warning" className="gap-1">
                      <AlertTriangle className="size-3" />
                      Restart required (pending: {storageSettings.configured_max_connections})
                    </Badge>
                  )}
                </div>
                <CardDescription>
                  Per-manager SQL connection pool cap (`--db-max-connections` / `ATLASURI_DB_MAX_CONNECTIONS`).
                  {storageSettings.cli_or_env_override
                    ? ' CLI/env override is active and takes precedence over persisted settings on restart.'
                    : ' Changes persist to server_settings and apply on next Manager restart.'}
                </CardDescription>
              </div>
              {!editingStoragePool && (
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  onClick={startEditingStoragePool}
                >
                  <Pencil className="size-3.5" />
                  Edit Pool Size
                </Button>
              )}
            </CardHeader>
            <CardContent className="space-y-4">
              <div className="flex flex-wrap items-baseline justify-between gap-4">
                <div className="space-y-1">
                  <span className="text-ui-11 font-medium uppercase tracking-[0.05em] text-[var(--text-secondary)]">
                    Active Pool Connections
                  </span>
                  <div id="storage-pool-ratio" className="flex items-baseline gap-1.5 tabular-nums">
                    <span className="text-ui-24 leading-none font-bold text-foreground tabular-nums">
                      {storageSettings.pool_size}
                    </span>
                    <span className="text-ui-14 font-normal text-[var(--text-muted)] tabular-nums">
                      {' '}
                      / {storageSettings.active_max_connections} max ({storageSettings.pool_idle} idle)
                    </span>
                  </div>
                </div>
                <div className="text-xs text-[var(--text-muted)] tabular-nums">
                  Configured: {storageSettings.configured_max_connections} · Default: {storageSettings.default_max_connections}
                </div>
              </div>

              {storagePoolError && (
                <Alert id="storage-pool-error" variant="destructive">
                  <AlertTriangle className="size-4" />
                  <AlertTitle>Storage Pool Update Failed</AlertTitle>
                  <AlertDescription className="text-xs font-mono">{storagePoolError}</AlertDescription>
                </Alert>
              )}

              {editingStoragePool && (
                <form
                  noValidate
                  onSubmit={(e) => void handleSaveStoragePool(e)}
                  className="grid grid-cols-1 sm:grid-cols-2 gap-3 items-end rounded-lg border border-border bg-muted/20 p-3.5"
                >
                  <div className="space-y-1.5">
                    <label
                      htmlFor="input-db-max-connections"
                      className="text-xs font-medium text-muted-foreground block"
                    >
                      DB Max Connections (1–{storageSettings.max_connections_cap.toLocaleString()})
                    </label>
                    <Input
                      id="input-db-max-connections"
                      type="number"
                      min={1}
                      max={storageSettings.max_connections_cap}
                      value={poolMaxInput}
                      onChange={(e) => setPoolMaxInput(e.target.value)}
                      disabled={savingStoragePool}
                    />
                  </div>
                  <div className="flex items-center gap-2 justify-end">
                    <Button
                      type="button"
                      variant="ghost"
                      size="sm"
                      disabled={savingStoragePool}
                      onClick={() => {
                        setEditingStoragePool(false);
                        setStoragePoolError(null);
                      }}
                    >
                      Cancel
                    </Button>
                    <Button type="submit" size="sm" disabled={savingStoragePool}>
                      {savingStoragePool ? 'Saving...' : 'Save Pool Size'}
                    </Button>
                  </div>
                </form>
              )}
            </CardContent>
          </Card>
        </section>
      )}

      {flightLimits && (
        <section aria-labelledby="flight-limits-heading" className="space-y-3">
          <Card id="flight-limits-card">
            <CardHeader className="flex-row items-start justify-between gap-4 space-y-0">
              <div className="space-y-1">
                <div className="flex flex-wrap items-center gap-2">
                  <h2
                    id="flight-limits-heading"
                    className="text-ui-13 font-semibold text-[var(--text-secondary)] flex items-center gap-2"
                  >
                    <Database className="size-4 text-[var(--accent-primary)]" />
                    Arrow Flight read limits
                  </h2>
                  <span className="text-ui-12 font-normal text-[var(--text-muted)]">
                    source: {flightLimits.source}
                  </span>
                </div>
                <CardDescription>
                  Runtime per-step Arrow Flight / FlightSQL read caps (default 10 MiB; step `flight.max_bytes` / `flight.max_rows` override these values).
                </CardDescription>
              </div>
              {!editingFlightLimits && (
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  onClick={() => {
                    setFlightLimitsError(null);
                    setEditingFlightLimits(true);
                  }}
                >
                  <Pencil className="size-3.5" />
                  Edit Flight Limits
                </Button>
              )}
            </CardHeader>
            <CardContent className="space-y-4">
              <div className="flex flex-wrap items-baseline justify-between gap-4">
                <div className="space-y-1">
                  <span className="text-ui-11 font-medium uppercase tracking-[0.05em] text-[var(--text-secondary)]">
                    Max Bytes Per Step Read
                  </span>
                  <div id="flight-limits-summary" className="flex items-baseline gap-1.5 tabular-nums">
                    <span className="text-ui-24 leading-none font-bold text-foreground tabular-nums">
                      {(flightLimits.max_bytes / (1024 * 1024)).toFixed(flightLimits.max_bytes % (1024 * 1024) === 0 ? 0 : 2)} MiB
                    </span>
                    <span className="text-ui-14 font-normal text-[var(--text-muted)] tabular-nums">
                      {flightLimits.max_rows ? `· max ${flightLimits.max_rows.toLocaleString()} rows` : '· unlimited rows'}
                    </span>
                  </div>
                </div>
                <div className="text-xs text-[var(--text-muted)] tabular-nums">
                  Default: {(flightLimits.default_max_bytes / (1024 * 1024)).toFixed(0)} MiB
                </div>
              </div>

              {flightLimitsError && (
                <Alert id="flight-limits-error" variant="destructive">
                  <AlertTriangle className="size-4" />
                  <AlertTitle>Arrow Flight Limits Update Failed</AlertTitle>
                  <AlertDescription className="text-xs font-mono">{flightLimitsError}</AlertDescription>
                </Alert>
              )}

              {editingFlightLimits && (
                <form
                  noValidate
                  onSubmit={(e) => void handleSaveFlightLimits(e)}
                  className="grid grid-cols-1 sm:grid-cols-3 gap-3 items-end rounded-lg border border-border bg-muted/20 p-3.5"
                >
                  <div className="space-y-1.5">
                    <label
                      htmlFor="input-flight-max-mb"
                      className="text-xs font-medium text-muted-foreground block"
                    >
                      Max Size (MiB)
                    </label>
                    <Input
                      id="input-flight-max-mb"
                      type="number"
                      step="0.25"
                      min="0.01"
                      value={flightMaxMbInput}
                      onChange={(e) => setFlightMaxMbInput(e.target.value)}
                      disabled={savingFlightLimits}
                    />
                  </div>
                  <div className="space-y-1.5">
                    <label
                      htmlFor="input-flight-max-rows"
                      className="text-xs font-medium text-muted-foreground block"
                    >
                      Max Rows (optional)
                    </label>
                    <Input
                      id="input-flight-max-rows"
                      type="number"
                      min={1}
                      placeholder="Unlimited"
                      value={flightMaxRowsInput}
                      onChange={(e) => setFlightMaxRowsInput(e.target.value)}
                      disabled={savingFlightLimits}
                    />
                  </div>
                  <div className="flex items-center gap-2 justify-end">
                    <Button
                      type="button"
                      variant="ghost"
                      size="sm"
                      disabled={savingFlightLimits}
                      onClick={() => {
                        setEditingFlightLimits(false);
                        setFlightLimitsError(null);
                      }}
                    >
                      Cancel
                    </Button>
                    <Button type="submit" size="sm" disabled={savingFlightLimits}>
                      {savingFlightLimits ? 'Saving...' : 'Save Limits'}
                    </Button>
                  </div>
                </form>
              )}
            </CardContent>
          </Card>
        </section>
      )}

      <section aria-labelledby="metrics-heading" className="space-y-3">
        <div className="flex items-center justify-between">
          <h2 id="metrics-heading" className="text-ui-13 font-semibold text-[var(--text-secondary)]">
            System metrics
          </h2>
          <span className="text-ui-12 text-[var(--text-muted)]">Past 2 hours</span>
        </div>
        <MetricsCharts history={metricsHistory} theme={theme} fontScale={fontScale} />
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
