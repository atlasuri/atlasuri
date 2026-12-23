import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { ConcurrencySettings, StoragePoolSettings, SystemStatus } from '@/api/types';
import { TooltipProvider } from '@/components/ui/tooltip';
import { DashboardPage } from '@/pages/DashboardPage';

const baseStatus: SystemStatus = {
  atlasuri_core: 'Active',
  storage_backend: 'sqlite',
  storage_status: 'Green',
  cluster_mode: 'standalone',
  managers_online: 1,
  workers_online: 1,
  mcp_server: 'Green (:8090)',
  uptime_seconds: 120,
  version: '0.4.6',
  live_stats_interval: '1m',
};

const baseSettings: ConcurrencySettings = {
  max_concurrent_runs: 10,
  max_active_vus: 500,
  active_runs: 2,
  active_vus: 50,
  max_concurrent_runs_cap: 10_000,
  max_active_vus_cap: 100_000,
  over_limit: false,
  source: 'default',
};

describe('DashboardPage Server Concurrency Limits (#31)', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it('displays current vs max concurrency limits and updates them inline via PUT', async () => {
    const user = userEvent.setup();
    const updatedSettings: ConcurrencySettings = {
      ...baseSettings,
      max_concurrent_runs: 20,
      max_active_vus: 1000,
      source: 'runtime',
    };

    const fetchMock = vi.fn((_input: RequestInfo | URL, init?: RequestInit) => {
      if (init?.method === 'PUT') {
        return Promise.resolve(
          new Response(JSON.stringify(updatedSettings), {
            status: 200,
            headers: { 'Content-Type': 'application/json' },
          }),
        );
      }
      return Promise.resolve(new Response('{}', { status: 404 }));
    });
    vi.stubGlobal('fetch', fetchMock);

    const onUpdated = vi.fn();
    render(
      <TooltipProvider>
        <DashboardPage
          status={baseStatus}
          metricsHistory={[]}
          recentRuns={[]}
          concurrencySettings={baseSettings}
          onConcurrencySettingsUpdated={onUpdated}
          onInspectRun={vi.fn()}
          onViewAllRuns={vi.fn()}
        />
      </TooltipProvider>,
    );

    expect(document.querySelector('#card-concurrency-limits')).toBeInTheDocument();
    expect(document.querySelector('#concurrency-runs-ratio')).toHaveTextContent('2 / 10');
    expect(document.querySelector('#concurrency-vus-ratio')).toHaveTextContent('50 / 500');
    expect(screen.getByText('source: default')).toBeInTheDocument();
    expect(screen.getByText('System health')).toHaveClass('text-ui-13', 'font-semibold');
    expect(screen.getByText('Server concurrency limits')).toHaveClass('text-ui-13', 'font-semibold');
    expect(screen.getByText('System metrics')).toHaveClass('text-ui-13', 'font-semibold');
    expect(document.querySelector('#card-atlasuri')).toHaveClass('py-4', 'px-5', 'rounded-[8px]', 'shadow-none');
    expect(document.querySelector('#badge-atlasuri [aria-hidden="true"]')).toHaveClass('size-[6px]', 'rounded-full');
    expect(screen.getByTestId('concurrency-grid-divider')).toBeInTheDocument();
    expect(screen.getByTestId('concurrency-runs-bar')).toHaveAttribute('data-bar-tone', 'accent');
    expect(screen.getByTestId('concurrency-vus-bar')).toHaveAttribute('data-bar-tone', 'accent');

    await user.click(screen.getByRole('button', { name: 'Edit Limits' }));
    const runsInput = screen.getByLabelText(/Max Concurrent Runs/i);
    const vusInput = screen.getByLabelText(/Max Active VUs/i);
    await user.clear(runsInput);
    await user.type(runsInput, '20');
    await user.clear(vusInput);
    await user.type(vusInput, '1000');
    await user.click(screen.getByRole('button', { name: 'Save Limits' }));

    await waitFor(() => {
      expect(onUpdated).toHaveBeenCalledWith(updatedSettings);
    });
    expect(fetchMock).toHaveBeenCalledWith(
      '/api/v1/admin/settings/concurrency',
      expect.objectContaining({
        method: 'PUT',
        body: JSON.stringify({ max_concurrent_runs: 20, max_active_vus: 1000 }),
      }),
    );
  });

  it('rejects out-of-range inputs client-side, surfaces 503 DB errors, and renders over-limit badge', async () => {
    const user = userEvent.setup();
    const fetchMock = vi.fn(() =>
      Promise.resolve(
        new Response(
          JSON.stringify({
            error: 'Failed to persist concurrency limits: database unavailable',
            code: 'settings_store_unavailable',
          }),
          { status: 503, headers: { 'Content-Type': 'application/json' } },
        ),
      ),
    );
    vi.stubGlobal('fetch', fetchMock);

    render(
      <TooltipProvider>
        <DashboardPage
          status={baseStatus}
          metricsHistory={[]}
          recentRuns={[]}
          concurrencySettings={{
            ...baseSettings,
            max_concurrent_runs: 1,
            max_active_vus: 10,
            active_runs: 2,
            active_vus: 25,
            over_limit: true,
            source: 'runtime',
          }}
          onConcurrencySettingsUpdated={vi.fn()}
          onInspectRun={vi.fn()}
          onViewAllRuns={vi.fn()}
        />
      </TooltipProvider>,
    );

    expect(document.querySelector('#badge-over-limit')).toHaveTextContent(
      'Over Limit — running tests unaffected',
    );

    // Invalid 0 is caught client-side before sending PUT
    await user.click(screen.getByRole('button', { name: 'Edit Limits' }));
    const runsInput = screen.getByLabelText(/Max Concurrent Runs/i);
    await user.clear(runsInput);
    await user.type(runsInput, '0');
    await user.click(screen.getByRole('button', { name: 'Save Limits' }));

    expect(document.querySelector('#concurrency-limits-error')).toHaveTextContent(
      /between 1 and 10,000/i,
    );
    expect(fetchMock).not.toHaveBeenCalled();

    // Valid value triggers PUT and surfaces 503 DB failure loudly
    await user.clear(runsInput);
    await user.type(runsInput, '15');
    await user.click(screen.getByRole('button', { name: 'Save Limits' }));

    await waitFor(() => {
      expect(document.querySelector('#concurrency-limits-error')).toHaveTextContent(
        'database unavailable',
      );
    });
  });

  it('uses warning (70-89%) and danger (>=90%) concurrency progress bar thresholds and renders GB + theme-reactive charts (#39)', () => {
    document.documentElement.setAttribute('data-theme', 'dark');
    document.documentElement.style.setProperty('--chart-grid', '#1e293b');
    document.documentElement.style.setProperty('--chart-cpu', '#38bdf8');
    document.documentElement.style.setProperty('--chart-memory', '#a78bfa');

    const { rerender } = render(
      <TooltipProvider>
        <DashboardPage
          status={baseStatus}
          metricsHistory={[
            {
              timestamp: 1700000000,
              cpu_usage: 24.5,
              memory_used: 2 * 1024 * 1024 * 1024,
              memory_total: 16 * 1024 * 1024 * 1024,
              network_rx: 1024,
              network_tx: 2048,
              tasks_created: 4,
              tasks_completed: 3,
            },
          ]}
          recentRuns={[]}
          concurrencySettings={{
            ...baseSettings,
            active_runs: 7,
            max_concurrent_runs: 10,
            active_vus: 450,
            max_active_vus: 500,
          }}
          theme="dark"
          onInspectRun={vi.fn()}
          onViewAllRuns={vi.fn()}
        />
      </TooltipProvider>,
    );

    expect(screen.getByTestId('concurrency-runs-bar')).toHaveAttribute('data-bar-tone', 'warning');
    expect(screen.getByTestId('concurrency-vus-bar')).toHaveAttribute('data-bar-tone', 'danger');
    expect(screen.getByText('Memory Consumption (GB)')).toBeInTheDocument();
    expect(screen.getByTestId('memory-chart-primary-value')).toHaveTextContent('2.00 GB');
    expect(screen.getByText('2.00 GB of 16.00 GB')).toBeInTheDocument();

    const chartsEl = screen.getByTestId('metrics-charts');
    expect(chartsEl).toHaveAttribute('data-chart-grid', '#1e293b');
    expect(chartsEl).toHaveAttribute('data-chart-cpu', '#38bdf8');
    expect(chartsEl).toHaveAttribute('data-chart-memory', '#a78bfa');

    document.documentElement.setAttribute('data-theme', 'light');
    document.documentElement.style.setProperty('--chart-grid', '#e2e8f0');
    document.documentElement.style.setProperty('--chart-cpu', '#2563eb');
    document.documentElement.style.setProperty('--chart-memory', '#7c3aed');

    rerender(
      <TooltipProvider>
        <DashboardPage
          status={baseStatus}
          metricsHistory={[
            {
              timestamp: 1700000000,
              cpu_usage: 24.5,
              memory_used: 2 * 1024 * 1024 * 1024,
              memory_total: 16 * 1024 * 1024 * 1024,
              network_rx: 1024,
              network_tx: 2048,
              tasks_created: 4,
              tasks_completed: 3,
            },
          ]}
          recentRuns={[]}
          concurrencySettings={{
            ...baseSettings,
            active_runs: 7,
            max_concurrent_runs: 10,
            active_vus: 450,
            max_active_vus: 500,
          }}
          theme="light"
          onInspectRun={vi.fn()}
          onViewAllRuns={vi.fn()}
        />
      </TooltipProvider>,
    );

    expect(chartsEl).toHaveAttribute('data-chart-grid', '#e2e8f0');
    expect(chartsEl).toHaveAttribute('data-chart-cpu', '#2563eb');
    expect(chartsEl).toHaveAttribute('data-chart-memory', '#7c3aed');
  });

  it('displays database connection pool card, updates via PUT, and shows restart-required badge (#58)', async () => {
    const user = userEvent.setup();
    const basePool: StoragePoolSettings = {
      backend: 'PostgreSQL',
      active_max_connections: 20,
      configured_max_connections: 20,
      default_max_connections: 20,
      max_connections_cap: 1000,
      restart_required: false,
      source: 'default',
      cli_or_env_override: false,
      pool_size: 4,
      pool_idle: 3,
    };
    const updatedPool: StoragePoolSettings = {
      ...basePool,
      configured_max_connections: 8,
      restart_required: true,
      source: 'persisted_pending_restart',
    };

    const fetchMock = vi.fn((_input: RequestInfo | URL, init?: RequestInit) => {
      if (init?.method === 'PUT') {
        return Promise.resolve(
          new Response(JSON.stringify(updatedPool), {
            status: 200,
            headers: { 'Content-Type': 'application/json' },
          }),
        );
      }
      return Promise.resolve(new Response('{}', { status: 404 }));
    });
    vi.stubGlobal('fetch', fetchMock);

    const onUpdated = vi.fn();
    const { rerender } = render(
      <TooltipProvider>
        <DashboardPage
          status={baseStatus}
          metricsHistory={[]}
          recentRuns={[]}
          storageSettings={basePool}
          onStorageSettingsUpdated={onUpdated}
          onInspectRun={vi.fn()}
          onViewAllRuns={vi.fn()}
        />
      </TooltipProvider>,
    );

    expect(document.querySelector('#card-storage-pool')).toBeInTheDocument();
    expect(document.querySelector('#storage-pool-ratio')).toHaveTextContent('4 / 20 max (3 idle)');
    expect(document.querySelector('#storage-pool-restart-badge')).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Edit Pool Size' }));
    const poolInput = screen.getByLabelText(/DB Max Connections/i);
    await user.clear(poolInput);
    await user.type(poolInput, '0');
    await user.click(screen.getByRole('button', { name: 'Save Pool Size' }));

    expect(document.querySelector('#storage-pool-error')).toHaveTextContent(/between 1 and 1,000/i);
    expect(fetchMock).not.toHaveBeenCalled();

    await user.clear(poolInput);
    await user.type(poolInput, '8');
    await user.click(screen.getByRole('button', { name: 'Save Pool Size' }));

    await waitFor(() => {
      expect(onUpdated).toHaveBeenCalledWith(updatedPool);
    });
    expect(fetchMock).toHaveBeenCalledWith(
      '/api/v1/admin/settings/storage',
      expect.objectContaining({
        method: 'PUT',
        body: JSON.stringify({ db_max_connections: 8 }),
      }),
    );

    rerender(
      <TooltipProvider>
        <DashboardPage
          status={baseStatus}
          metricsHistory={[]}
          recentRuns={[]}
          storageSettings={updatedPool}
          onStorageSettingsUpdated={onUpdated}
          onInspectRun={vi.fn()}
          onViewAllRuns={vi.fn()}
        />
      </TooltipProvider>,
    );
    expect(document.querySelector('#storage-pool-restart-badge')).toHaveTextContent(
      'Restart required (pending: 8)',
    );
  });
  it('displays Arrow Flight read limits card and updates via PUT (#70)', async () => {
    const user = userEvent.setup();
    const fetchMock = vi.fn().mockResolvedValue({
      ok: true,
      json: async () => ({
        max_bytes: 20 * 1024 * 1024,
        max_rows: 5000,
        default_max_bytes: 10 * 1024 * 1024,
        min_max_bytes: 1024,
        max_bytes_cap: 1024 * 1024 * 1024,
        max_rows_cap: 10000000,
        source: 'persisted',
      }),
    });
    vi.stubGlobal('fetch', fetchMock);
    const onUpdated = vi.fn();

    render(
      <TooltipProvider>
        <DashboardPage
          status={baseStatus}
          metricsHistory={[]}
          recentRuns={[]}
          flightLimits={{
            max_bytes: 10 * 1024 * 1024,
            max_rows: null,
            default_max_bytes: 10 * 1024 * 1024,
            min_max_bytes: 1024,
            max_bytes_cap: 1024 * 1024 * 1024,
            max_rows_cap: 10000000,
            source: 'default',
          }}
          onFlightLimitsUpdated={onUpdated}
          onInspectRun={vi.fn()}
          onViewAllRuns={vi.fn()}
        />
      </TooltipProvider>,
    );

    expect(document.querySelector('#flight-limits-summary')).toHaveTextContent('10 MiB');
    await user.click(screen.getByRole('button', { name: 'Edit Flight Limits' }));
    const sizeInput = screen.getByLabelText('Max Size (MiB)');
    const rowsInput = screen.getByLabelText('Max Rows (optional)');
    await user.clear(sizeInput);
    await user.type(sizeInput, '20');
    await user.type(rowsInput, '5000');
    await user.click(screen.getByRole('button', { name: 'Save Limits' }));

    await waitFor(() => {
      expect(fetchMock).toHaveBeenCalledWith('/api/v1/admin/settings/flight', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          max_bytes: 20 * 1024 * 1024,
          max_rows: 5000,
        }),
      });
    });
    expect(onUpdated).toHaveBeenCalledWith(
      expect.objectContaining({
        max_bytes: 20 * 1024 * 1024,
        max_rows: 5000,
        source: 'persisted',
      }),
    );
  });
});

describe('Unified Storage backend', () => {
  it.each([
    ['PostgreSQL', 'PostgreSQL', 'Shared multi-manager SQL store'],
    ['postgres', 'PostgreSQL', 'Shared multi-manager SQL store'],
    ['SQLite', 'SQLite', 'Embedded SQLite (WAL mode)'],
  ])('shows %s correctly', (backend, label, description) => {
    const { container } = render(
      <TooltipProvider>
        <DashboardPage status={{ ...baseStatus, storage_backend: backend }} metricsHistory={[]}
          recentRuns={[]} onInspectRun={vi.fn()} onViewAllRuns={vi.fn()} />
      </TooltipProvider>,
    );
    expect(container.querySelector('#card-storage')).toHaveTextContent(label);
    expect(container.querySelector('#card-storage')).toHaveTextContent(description);
  });
});
