import { useUiSettings } from '@/lib/uiSettings';
import * as React from 'react';
import {
  fetchAllRuns,
  fetchConcurrencySettings,
  fetchFlightLimits,
  fetchMetricsHistory,
  fetchStorageSettings,
  fetchSystemStatus,
} from '@/api/client';
import type {
  ConcurrencySettings,
  FlightLimitsSettings,
  RunDetail,
  StoragePoolSettings,
  SystemMetricSnapshot,
  SystemStatus,
} from '@/api/types';
import { AppShell, type ActiveTab } from '@/components/AppShell';
import { parseRunState } from '@/lib/format';
import { ClusterPage } from '@/pages/ClusterPage';
import { ComparePage, type ComparePreset } from '@/pages/ComparePage';
import { DashboardPage } from '@/pages/DashboardPage';
import { DataSourcesPage } from '@/pages/DataSourcesPage';
import { ProfilesPage } from '@/pages/ProfilesPage';
import { RunsPage } from '@/pages/RunsPage';
import { TestCasesPage } from '@/pages/TestCasesPage';

interface RouteState {
  tab: ActiveTab;
  runId: string | null;
}

function parseLocationRoute(): RouteState {
  const path = (window.location.pathname.replace(/\/+$/, '') || '/');
  if (path === '/cluster') {
    return { tab: 'cluster', runId: null };
  }
  if (path === '/compare') {
    return { tab: 'compare', runId: null };
  }
  if (path === '/profiles') {
    return { tab: 'profiles', runId: null };
  }
  if (path === '/testcases') {
    return { tab: 'testcases', runId: null };
  }
  if (path === '/data-sources' || path === '/datasources') {
    return { tab: 'datasources', runId: null };
  }
  if (path === '/runs') {
    return { tab: 'runs', runId: null };
  }
  if (path.startsWith('/runs/')) {
    const id = decodeURIComponent(path.slice('/runs/'.length)).trim();
    return { tab: 'runs', runId: id || null };
  }
  return { tab: 'dashboard', runId: null };
}

function buildRoutePath(tab: ActiveTab, runId: string | null): string {
  if (tab === 'dashboard') return '/';
  if (tab === 'cluster') return '/cluster';
  if (tab === 'compare') return '/compare';
  if (tab === 'testcases') return '/testcases';
  if (tab === 'datasources') return '/data-sources';
  if (tab === 'profiles') return '/profiles';
  if (runId) return `/runs/${encodeURIComponent(runId)}`;
  return '/runs';
}

export function App() {
  const initialRoute = React.useMemo(() => parseLocationRoute(), []);
  const [activeTab, setActiveTab] = React.useState<ActiveTab>(initialRoute.tab);
  const [selectedRunId, setSelectedRunId] = React.useState<string | null>(
    initialRoute.runId,
  );
  const { settings, setSettings, theme } = useUiSettings();
  const [autoRefresh, setAutoRefresh] = React.useState(true);

  const [status, setStatus] = React.useState<SystemStatus | null>(null);
  const [statusError, setStatusError] = React.useState<string | null>(null);
  const [concurrencySettings, setConcurrencySettings] =
    React.useState<ConcurrencySettings | null>(null);
  const [storageSettings, setStorageSettings] =
    React.useState<StoragePoolSettings | null>(null);
  const [flightLimits, setFlightLimits] =
    React.useState<FlightLimitsSettings | null>(null);
  const [metricsHistory, setMetricsHistory] = React.useState<
    SystemMetricSnapshot[]
  >([]);
  const [runs, setRuns] = React.useState<RunDetail[]>([]);
  const [runsLoading, setRunsLoading] = React.useState(false);
  const [runsError, setRunsError] = React.useState<string | null>(null);
  const [isRefreshing, setIsRefreshing] = React.useState(false);
  const [refreshSignal, setRefreshSignal] = React.useState(0);
  const [comparePreset, setComparePreset] = React.useState<ComparePreset | null>(
    null,
  );

  // Listen to browser back/forward navigation
  React.useEffect(() => {
    const onPopState = () => {
      const next = parseLocationRoute();
      setActiveTab(next.tab);
      setSelectedRunId(next.runId);
    };
    window.addEventListener('popstate', onPopState);
    return () => window.removeEventListener('popstate', onPopState);
  }, []);

  const navigate = React.useCallback((tab: ActiveTab, runId: string | null) => {
    setActiveTab(tab);
    setSelectedRunId(runId);
    const nextPath = buildRoutePath(tab, runId);
    if (window.location.pathname !== nextPath) {
      window.history.pushState(null, '', nextPath);
    }
  }, []);

  const loadStatus = React.useCallback(async (signal?: AbortSignal) => {
    try {
      const next = await fetchSystemStatus(signal);
      if (!signal?.aborted) {
        setStatus(next);
        setStatusError(null);
      }
    } catch (err) {
      if (!signal?.aborted) {
        setStatusError(
          err instanceof Error ? err.message : 'Status endpoint unavailable',
        );
      }
    }
  }, []);

  const loadConcurrencySettings = React.useCallback(async (signal?: AbortSignal) => {
    try {
      const next = await fetchConcurrencySettings(signal);
      if (!signal?.aborted) {
        setConcurrencySettings(next);
      }
    } catch {
      // Preserve last loaded limits on transient failure
    }
  }, []);

  const loadStorageSettings = React.useCallback(async (signal?: AbortSignal) => {
    try {
      const next = await fetchStorageSettings(signal);
      if (!signal?.aborted) {
        setStorageSettings(next);
      }
    } catch {
      // Preserve last loaded storage pool settings on transient failure
    }
  }, []);

  const loadFlightLimits = React.useCallback(async (signal?: AbortSignal) => {
    try {
      const next = await fetchFlightLimits(signal);
      if (!signal?.aborted) {
        setFlightLimits(next);
      }
    } catch {
      // Preserve last loaded Arrow Flight limits on transient failure
    }
  }, []);

  const loadMetrics = React.useCallback(async (signal?: AbortSignal) => {
    try {
      const next = await fetchMetricsHistory(signal);
      if (!signal?.aborted) {
        setMetricsHistory(next);
      }
    } catch {
      // Preserve last loaded chart history on transient failure
    }
  }, []);

  const loadRuns = React.useCallback(async (signal?: AbortSignal) => {
    setRunsLoading(true);
    try {
      const next = await fetchAllRuns(signal);
      if (!signal?.aborted) {
        setRuns(next);
        setRunsError(null);
      }
    } catch (err) {
      if (!signal?.aborted) {
        setRunsError(
          err instanceof Error ? err.message : 'Failed to load test runs',
        );
      }
    } finally {
      if (!signal?.aborted) {
        setRunsLoading(false);
      }
    }
  }, []);

  // Initial data fetch
  React.useEffect(() => {
    const controller = new AbortController();
    void loadStatus(controller.signal);
    void loadConcurrencySettings(controller.signal);
    void loadStorageSettings(controller.signal);
    void loadFlightLimits(controller.signal);
    void loadMetrics(controller.signal);
    void loadRuns(controller.signal);
    return () => controller.abort();
  }, [loadStatus, loadConcurrencySettings, loadStorageSettings, loadFlightLimits, loadMetrics, loadRuns]);

  // Periodic polling matching backend intervals (3s status, 10s metrics)
  React.useEffect(() => {
    if (!autoRefresh) return;
    const statusTimer = window.setInterval(() => {
      void loadStatus();
      void loadConcurrencySettings();
      void loadStorageSettings();
    }, 3000);
    const metricsTimer = window.setInterval(() => {
      void loadMetrics();
    }, 10000);
    return () => {
      window.clearInterval(statusTimer);
      window.clearInterval(metricsTimer);
    };
  }, [autoRefresh, loadStatus, loadConcurrencySettings, loadStorageSettings, loadMetrics]);

  const hasActiveRuns = React.useMemo(
    () => runs.some((r) => parseRunState(r.state).isActive),
    [runs],
  );

  React.useEffect(() => {
    if (!autoRefresh || !hasActiveRuns) return;
    const runsTimer = window.setInterval(() => {
      void loadRuns();
    }, 5000);
    return () => window.clearInterval(runsTimer);
  }, [autoRefresh, hasActiveRuns, loadRuns]);

  // Refresh runs list when switching to the runs tab
  const handleSelectTab = React.useCallback(
    (tab: ActiveTab) => {
      navigate(tab, tab === 'runs' ? selectedRunId : null);
      if (tab === 'runs') {
        void loadRuns();
      }
    },
    [navigate, selectedRunId, loadRuns],
  );

  const handleInspectRunFromDashboard = React.useCallback(
    (runId: string) => {
      navigate('runs', runId);
      void loadRuns();
    },
    [navigate, loadRuns],
  );

  const handleOpenCompare = React.useCallback(
    (preset: ComparePreset) => {
      setComparePreset(preset);
      navigate('compare', null);
    },
    [navigate],
  );

  const handleManualRefresh = React.useCallback(async () => {
    setIsRefreshing(true);
    setRefreshSignal((prev) => prev + 1);
    await Promise.all([
      loadStatus(),
      loadConcurrencySettings(),
      loadStorageSettings(),
      loadMetrics(),
      loadRuns(),
    ]);
    setIsRefreshing(false);
  }, [loadStatus, loadConcurrencySettings, loadStorageSettings, loadMetrics, loadRuns]);

  return (
    <AppShell
      activeTab={activeTab}
      onSelectTab={handleSelectTab}
      settings={settings}
      onSettingsChange={setSettings}
      autoRefresh={autoRefresh}
      onToggleAutoRefresh={setAutoRefresh}
      onManualRefresh={() => void handleManualRefresh()}
      isRefreshing={isRefreshing}
      backendReachable={statusError === null}
      statusError={statusError}
      version={status?.version ?? '0.4.0'}
    >
      {activeTab === 'dashboard' ? (
        <DashboardPage
          status={status}
          metricsHistory={metricsHistory}
          recentRuns={runs}
          concurrencySettings={concurrencySettings}
          onConcurrencySettingsUpdated={setConcurrencySettings}
          storageSettings={storageSettings}
          onStorageSettingsUpdated={setStorageSettings}
          flightLimits={flightLimits}
          onFlightLimitsUpdated={setFlightLimits}
          onInspectRun={handleInspectRunFromDashboard}
          onViewAllRuns={() => handleSelectTab('runs')}
          onOpenCluster={() => handleSelectTab('cluster')}
          theme={theme}
          fontScale={settings.uiScale / 100}
        />
      ) : activeTab === 'cluster' ? (
        <ClusterPage
          autoRefresh={autoRefresh}
          onInspectRun={handleInspectRunFromDashboard}
        />
      ) : activeTab === 'compare' ? (
        <ComparePage runs={runs} preset={comparePreset} />
      ) : activeTab === 'testcases' ? (
        <TestCasesPage
          onInspectRun={handleInspectRunFromDashboard}
          onOpenCompare={handleOpenCompare}
          refreshSignal={refreshSignal}
        />
      ) : activeTab === 'datasources' ? (
        <DataSourcesPage refreshSignal={refreshSignal} />
      ) : activeTab === 'profiles' ? (
        <ProfilesPage />
      ) : (
        <RunsPage
          runs={runs}
          loading={runsLoading}
          error={runsError}
          selectedRunId={selectedRunId}
          defaultLiveInterval={status?.live_stats_interval}
          onSelectRun={(id) => navigate('runs', id)}
          onRefreshRuns={() => void loadRuns()}
          onNavigateTab={handleSelectTab}
          onCompareRuns={(leftId, rightId) =>
            handleOpenCompare({ kind: 'run', leftId, rightId, autoRun: true })
          }
        />
      )}
    </AppShell>
  );
}

export default App;
