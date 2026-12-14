import * as React from 'react';
import {
  fetchAllRuns,
  fetchMetricsHistory,
  fetchSystemStatus,
} from '@/api/client';
import type {
  RunDetail,
  SystemMetricSnapshot,
  SystemStatus,
} from '@/api/types';
import { AppShell, type ActiveTab } from '@/components/AppShell';
import { ClusterPage } from '@/pages/ClusterPage';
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
  const path = window.location.pathname;
  if (path === '/cluster') {
    return { tab: 'cluster', runId: null };
  }
  if (path === '/profiles') {
    return { tab: 'profiles', runId: null };
  }
  if (path === '/testcases') {
    return { tab: 'testcases', runId: null };
  }
  if (path === '/data-sources') {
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
  const [theme, setTheme] = React.useState<'dark' | 'light'>(() => {
    try {
      return localStorage.getItem('evento-theme') === 'light' ? 'light' : 'dark';
    } catch {
      return 'dark';
    }
  });
  const [autoRefresh, setAutoRefresh] = React.useState(true);

  const [status, setStatus] = React.useState<SystemStatus | null>(null);
  const [statusError, setStatusError] = React.useState<string | null>(null);
  const [metricsHistory, setMetricsHistory] = React.useState<
    SystemMetricSnapshot[]
  >([]);
  const [runs, setRuns] = React.useState<RunDetail[]>([]);
  const [runsLoading, setRunsLoading] = React.useState(false);
  const [runsError, setRunsError] = React.useState<string | null>(null);
  const [isRefreshing, setIsRefreshing] = React.useState(false);

  // Sync theme class with document root
  React.useEffect(() => {
    const root = document.documentElement;
    if (theme === 'dark') {
      root.classList.add('dark');
    } else {
      root.classList.remove('dark');
    }
    try {
      localStorage.setItem('evento-theme', theme);
    } catch {
      // Ignore storage failures
    }
  }, [theme]);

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
    void loadMetrics(controller.signal);
    void loadRuns(controller.signal);
    return () => controller.abort();
  }, [loadStatus, loadMetrics, loadRuns]);

  // Periodic polling matching backend intervals (3s status, 10s metrics)
  React.useEffect(() => {
    if (!autoRefresh) return;
    const statusTimer = window.setInterval(() => {
      void loadStatus();
    }, 3000);
    const metricsTimer = window.setInterval(() => {
      void loadMetrics();
    }, 10000);
    return () => {
      window.clearInterval(statusTimer);
      window.clearInterval(metricsTimer);
    };
  }, [autoRefresh, loadStatus, loadMetrics]);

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

  const handleManualRefresh = React.useCallback(async () => {
    setIsRefreshing(true);
    await Promise.all([loadStatus(), loadMetrics(), loadRuns()]);
    setIsRefreshing(false);
  }, [loadStatus, loadMetrics, loadRuns]);

  return (
    <AppShell
      activeTab={activeTab}
      onSelectTab={handleSelectTab}
      theme={theme}
      onToggleTheme={() => setTheme((prev) => (prev === 'dark' ? 'light' : 'dark'))}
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
          onInspectRun={handleInspectRunFromDashboard}
          onViewAllRuns={() => handleSelectTab('runs')}
          onOpenCluster={() => handleSelectTab('cluster')}
        />
      ) : activeTab === 'cluster' ? (
        <ClusterPage
          autoRefresh={autoRefresh}
          onInspectRun={handleInspectRunFromDashboard}
        />
      ) : activeTab === 'testcases' ? (
        <TestCasesPage onInspectRun={handleInspectRunFromDashboard} />
      ) : activeTab === 'datasources' ? (
        <DataSourcesPage />
      ) : activeTab === 'profiles' ? (
        <ProfilesPage />
      ) : (
        <RunsPage
          runs={runs}
          loading={runsLoading}
          error={runsError}
          selectedRunId={selectedRunId}
          onSelectRun={(id) => navigate('runs', id)}
          onRefreshRuns={() => void loadRuns()}
          onNavigateTab={handleSelectTab}
        />
      )}
    </AppShell>
  );
}

export default App;
