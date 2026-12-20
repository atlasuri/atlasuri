import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type {
  ClusterTopologyResponse,
  ManagerTopologyItem,
  NodeLiveness,
  WorkerTopologyItem,
} from '@/api/types';
import { ClusterPage } from '@/pages/ClusterPage';

function worker(id: string, liveness: NodeLiveness, heartbeat: string): WorkerTopologyItem {
  return {
    worker_id: id, manager_id: 'leader', hostname: id, kind: 'remote', version: '1',
    status: liveness, liveness, availability_state: liveness === 'online' ? 'busy' : 'offline',
    heartbeat_age_secs: 5, max_vus: 10, active_vus: 0, available_vus: 10,
    effective_available_vus: 10, active_shards: 0, cpu_pct: 0, mem_used_mb: 0,
    mem_total_mb: 100, mem_pct: 0, accepting_work: true, started_at: heartbeat,
    last_heartbeat_at: heartbeat,
  };
}

function manager(
  id: string, liveness: NodeLiveness, heartbeat: string, leader = false,
  workers: WorkerTopologyItem[] = [],
): ManagerTopologyItem {
  return {
    manager_id: id, hostname: id, http_addr: '', grpc_addr: '', mode: 'manager',
    version: '1', liveness, is_scheduler_leader: leader, heartbeat_age_secs: 5,
    cpu_pct: 0, rss_mb: 0, started_at: heartbeat, last_heartbeat_at: heartbeat, workers,
  };
}

describe('Cluster topology ordering', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it('orders managers and both worker lists by liveness, leader, and heartbeat after refresh', async () => {
    const old = '2026-12-18T10:00:00Z';
    const recent = '2026-12-18T11:00:00Z';
    const workers = [
      worker('offline-old', 'offline', old),
      worker('online-busy', 'online', old),
      worker('offline-recent', 'offline', recent),
      worker('stale', 'stale', old),
      worker('online-new', 'online', recent),
    ];
    const topology: ClusterTopologyResponse = {
      generated_at: recent, storage_backend: 'sqlite',
      summary: {
        managers_online: 2, managers_total: 5, workers_online: 2, workers_total: 5,
        total_vu_capacity: 20, effective_available_vus: 20, active_vus: 0,
        queued_runs: 0, queued_vus: 0, active_shards: 0,
      },
      managers: [
        manager('offline-old', 'offline', old, true),
        manager('online-peer', 'online', recent),
        manager('offline-recent', 'offline', recent),
        manager('leader', 'online', old, true, workers),
        manager('stale', 'stale', recent),
      ],
      unassigned_workers: workers.map((w) => ({ ...w, worker_id: `orphan-${w.worker_id}` })),
      active_shards: [],
    };
    const before = structuredClone(topology);
    const refreshed = structuredClone(topology);
    refreshed.managers.find((item) => item.manager_id === 'leader')!.is_scheduler_leader = false;
    refreshed.managers.find((item) => item.manager_id === 'online-peer')!.is_scheduler_leader = true;
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(new Response(JSON.stringify(topology), {
        status: 200, headers: { 'Content-Type': 'application/json' },
      }))
      .mockResolvedValueOnce(new Response(JSON.stringify(refreshed), {
        status: 200, headers: { 'Content-Type': 'application/json' },
      }));
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();
    const { container } = render(<ClusterPage autoRefresh={false} onInspectRun={vi.fn()} />);

    await screen.findByText('online-peer');
    const managerOrder = () => Array.from(container.querySelectorAll('[data-manager-id]'))
      .map((element) => element.getAttribute('data-manager-id'));
    expect(managerOrder()).toEqual(['leader', 'online-peer', 'stale', 'offline-recent', 'offline-old']);
    const leader = container.querySelector('[data-manager-id="leader"]') as HTMLElement;
    expect(within(leader).getAllByRole('button').map((button) => button.textContent))
      .toEqual([
        'online-new0/10 VUs', 'online-busy0/10 VUs', 'stale0/10 VUs',
        'offline-recent0/10 VUs', 'offline-old0/10 VUs',
      ]);
    const orphan = container.querySelector('#unassigned-workers-alert') as HTMLElement;
    expect(within(orphan).getAllByRole('button').map((button) => button.textContent))
      .toEqual([
        'orphan-online-new0/10 VUs', 'orphan-online-busy0/10 VUs', 'orphan-stale0/10 VUs',
        'orphan-offline-recent0/10 VUs', 'orphan-offline-old0/10 VUs',
      ]);
    await user.click(within(leader).getByRole('button', { name: /Worker online-busy/ }));
    expect(container.querySelector('#worker-detail-panel')).toHaveTextContent('online-busy');
    await user.click(screen.getByRole('button', { name: /Refresh Topology/ }));
    await waitFor(() => expect(managerOrder()[0]).toBe('online-peer'));
    expect(container.querySelector('#worker-detail-panel')).toHaveTextContent('online-busy');
    expect(topology).toEqual(before);
  });

  it('uses node ID to break ties and places invalid heartbeat timestamps last', async () => {
    const timestamp = '2026-12-18T10:00:00Z';
    const topology: ClusterTopologyResponse = {
      generated_at: timestamp, storage_backend: 'sqlite',
      summary: {
        managers_online: 0, managers_total: 3, workers_online: 0, workers_total: 0,
        total_vu_capacity: 0, effective_available_vus: 0, active_vus: 0,
        queued_runs: 0, queued_vus: 0, active_shards: 0,
      },
      managers: [
        manager('invalid', 'offline', 'invalid'),
        manager('zulu', 'offline', timestamp),
        manager('alpha', 'offline', timestamp),
      ],
      unassigned_workers: [], active_shards: [],
    };
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(JSON.stringify(topology), {
      status: 200, headers: { 'Content-Type': 'application/json' },
    })));
    const { container } = render(<ClusterPage autoRefresh={false} onInspectRun={vi.fn()} />);
    await screen.findByText('invalid');
    expect(Array.from(container.querySelectorAll('[data-manager-id]'))
      .map((element) => element.getAttribute('data-manager-id')))
      .toEqual(['alpha', 'zulu', 'invalid']);
  });
});

it('presents manager telemetry and worker capacity as distinct readable values', async () => {
  const timestamp = '2026-12-18T10:00:00Z';
  const item = manager('primary', 'online', timestamp, true, [
    { ...worker('agent', 'online', timestamp), active_vus: 7, max_vus: 10, cpu_pct: 32.5,
      mem_pct: 45.5, mem_used_mb: 455, mem_total_mb: 1000, heartbeat_age_secs: 3 },
  ]);
  item.cpu_pct = 12.5;
  item.rss_mb = 256;
  item.heartbeat_age_secs = 4;
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(JSON.stringify({
    generated_at: timestamp, storage_backend: 'sqlite',
    summary: { managers_online: 1, managers_total: 1, workers_online: 1, workers_total: 1,
      total_vu_capacity: 10, effective_available_vus: 3, active_vus: 7,
      queued_runs: 0, queued_vus: 0, active_shards: 0 },
    managers: [item], unassigned_workers: [], active_shards: [],
  }), { status: 200, headers: { 'Content-Type': 'application/json' } })));
  const user = userEvent.setup();
  const { container } = render(<ClusterPage autoRefresh={false} onInspectRun={vi.fn()} />);
  const telemetry = await screen.findByLabelText('Manager telemetry');
  expect(telemetry).toHaveTextContent('Mode');
  expect(telemetry).toHaveTextContent('12.5%');
  expect(telemetry).toHaveTextContent('256.0 MB');
  expect(telemetry).toHaveTextContent('4s ago');
  expect(within(telemetry).getByText('12.5%')).toHaveClass('text-foreground', 'tabular-nums');
  await user.click(screen.getByRole('button', { name: /Worker agent/ }));
  const details = container.querySelector('#worker-detail-panel') as HTMLElement;
  expect(details).toHaveTextContent('Version: 1');
  expect(details).toHaveTextContent('7 / 10');
  expect(details).toHaveTextContent('32.5%');
  expect(details).toHaveTextContent('45.5%');
  expect(within(details).getByText('32.5%')).toHaveClass('text-foreground', 'tabular-nums');
  vi.unstubAllGlobals();
});
