import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { DataSourceInspectResponse, DataSourceItem } from '@/api/types';
import { DataSourcesPage } from '@/pages/DataSourcesPage';

const sampleItem: DataSourceItem = {
  id: 'ds-ef-1',
  name: 'keys_5m',
  namespace: 'perf',
  format: 'csv',
  sha256: 'a'.repeat(64),
  row_count: 5_000_000,
  byte_size: 132_120_576,
  headers: ['id', 'token'],
  tags: ['prod'],
  index_format: 'elias_fano',
  index_byte_size: 4_613_734,
  created_at: '2026-12-15T12:00:00Z',
  updated_at: '2026-12-15T12:00:00Z',
};

const inspectResp: DataSourceInspectResponse = {
  data_source: sampleItem,
  headers: ['id', 'token'],
  index_format: 'elias_fano',
  index_byte_size: 4_613_734,
  inferred_schema: { id: 'string', token: 'string' },
  sample_rows: [{ id: '001', token: 'tok-1' }],
  sampled_count: 1,
  capped: false,
};

describe('DataSourcesPage Elias-Fano Index Display (#34)', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it('displays index_format and index_byte_size in the table and inspect preview', async () => {
    const user = userEvent.setup();
    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      const url = typeof input === 'string' ? input : input.toString();
      if (url.includes('/api/v1/data-sources/keys_5m')) {
        return Promise.resolve(
          new Response(JSON.stringify(inspectResp), {
            status: 200,
            headers: { 'Content-Type': 'application/json' },
          }),
        );
      }
      if (url.includes('/api/v1/data-sources')) {
        return Promise.resolve(
          new Response(JSON.stringify({ data_sources: [sampleItem], total: 1 }), {
            status: 200,
            headers: { 'Content-Type': 'application/json' },
          }),
        );
      }
      return Promise.resolve(new Response('{}', { status: 404 }));
    });
    vi.stubGlobal('fetch', fetchMock);

    render(<DataSourcesPage />);

    await screen.findByText('keys_5m');
    expect(screen.getByText('elias_fano')).toBeInTheDocument();
    expect(screen.getByText('4.40 MiB')).toBeInTheDocument();
    expect(screen.getByText('126.00 MiB')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Inspect keys_5m' }));

    await waitFor(() => {
      expect(screen.getByText(/Preview: keys_5m/)).toBeInTheDocument();
    });
    expect(screen.getByText('index: elias_fano')).toBeInTheDocument();
    expect(screen.getByText('index size: 4.40 MiB')).toBeInTheDocument();
  });
});
