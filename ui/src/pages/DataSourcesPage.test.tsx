import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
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

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe('DataSourcesPage Elias-Fano Index Display (#34)', () => {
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

function mockDataSources() {
  const sources: DataSourceItem[] = ['qa', 'orders', 'orders'].map((namespace, index) => ({
    id: String(index),
    name: `dataset_${index}`,
    namespace,
    format: 'csv',
    sha256: '0'.repeat(64),
    row_count: 1,
    byte_size: 5,
    headers: ['id'],
    tags: [],
    created_at: '2026-01-01T00:00:00Z',
    updated_at: '2026-01-01T00:00:00Z',
  }));
  const uploads: FormData[] = [];
  vi.stubGlobal('fetch', vi.fn(async (input: string, init?: RequestInit) => {
    if (init?.method === 'POST') {
      uploads.push(init.body as FormData);
      return Response.json(sources[0], { status: 201 });
    }
    const namespace = new URL(input, 'http://localhost').searchParams.get('namespace');
    const matching = namespace ? sources.filter((source) => source.namespace === namespace) : sources;
    return Response.json({ data_sources: matching, total: matching.length });
  }));
  return uploads;
}

async function fillUpload(user: ReturnType<typeof userEvent.setup>) {
  await user.click(screen.getByRole('button', { name: 'Upload Dataset' }));
  const dialog = within(screen.getByRole('dialog', { name: 'Upload Data Source Feed' }));
  await user.type(dialog.getByLabelText('Dataset Name'), 'new_feed');
  await user.upload(dialog.getByLabelText('Feed File'), new File(['id\n1\n'], 'feed.csv'));
  return dialog;
}

it('requires a namespace and uploads a trimmed new namespace', async () => {
  const uploads = mockDataSources();
  const user = userEvent.setup();
  render(<DataSourcesPage />);
  const dialog = await fillUpload(user);
  const namespace = dialog.getByLabelText('Namespace');
  const submit = dialog.getByRole<HTMLButtonElement>('button', { name: 'Upload' });
  expect(namespace).toBeRequired();
  expect(namespace).toBeInvalid();
  await user.click(submit);
  expect(uploads).toHaveLength(0);

  await user.type(namespace, '   ');
  fireEvent.submit(submit.form!);
  expect(dialog.getByRole('alert')).toHaveTextContent('Namespace is required.');
  expect(uploads).toHaveLength(0);

  await user.type(namespace, 'new-namespace  ');
  fireEvent.submit(submit.form!);
  await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
  expect(uploads.map((form) => form.get('namespace'))).toEqual(['new-namespace']);
  await user.click(screen.getByRole('button', { name: 'Upload Dataset' }));
  expect(screen.getByLabelText('Namespace')).toHaveValue('');
});

it('suggests distinct existing namespaces across table filters', async () => {
  const uploads = mockDataSources();
  const user = userEvent.setup();
  render(<DataSourcesPage />);
  await screen.findByText('dataset_1');
  await user.type(screen.getByPlaceholderText('Filter namespace...'), 'qa');
  await waitFor(() => expect(screen.queryByText('dataset_1')).not.toBeInTheDocument());
  const dialog = await fillUpload(user);
  const namespace = dialog.getByLabelText<HTMLInputElement>('Namespace');
  await user.click(await dialog.findByRole('combobox', { name: 'Select existing namespace' }));
  const options = await screen.findAllByRole('option');
  expect(options.map((option) => option.textContent)).toEqual(['orders', 'qa']);
  await user.click(screen.getByRole('option', { name: 'orders' }));
  expect(namespace).toHaveValue('orders');
  fireEvent.submit(namespace.form!);
  await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
  expect(uploads.map((form) => form.get('namespace'))).toEqual(['orders']);
});
