import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, expect, it, vi } from 'vitest';
import { ProfilesPage } from './ProfilesPage';

afterEach(() => {
  globalThis.localStorage?.clear();
  vi.unstubAllGlobals();
});

it('requires confirmation and returns to default after removing an empty environment', async () => {
  const user = userEvent.setup();
  let calls = 0;
  vi.stubGlobal('fetch', vi.fn(async (input: string, init?: RequestInit) => {
    if (init?.method === 'DELETE') {
      calls += 1;
      expect(input).toBe('/api/v1/environments/scratch');
      if (calls === 1) {
        return new Response(JSON.stringify({ error: 'Remove scoped variables first.' }), { status: 409 });
      }
      return new Response(null, { status: 204 });
    }
    const data = input === '/api/v1/environments'
      ? [{ name: 'default', auth_count: 0, tls_count: 0, connection_count: 0 }]
      : [];
    return new Response(JSON.stringify(data));
  }));
  render(<ProfilesPage />);
  await user.click(screen.getByRole('button', { name: 'New Environment' }));
  const creation = screen.getByRole('dialog');
  await user.type(within(creation).getByRole('textbox'), 'scratch');
  await user.click(within(creation).getByRole('button', { name: /create/i }));
  await user.click(await screen.findByRole('button', { name: 'Delete Environment' }));
  expect(calls).toBe(0);
  const confirmation = screen.getByRole('dialog', { name: /delete environment scratch/i });
  await user.click(within(confirmation).getByRole('button', { name: 'Delete environment' }));
  expect(await within(confirmation).findByRole('alert')).toHaveTextContent('Remove scoped variables first.');
  await user.click(within(confirmation).getByRole('button', { name: 'Delete environment' }));
  expect(await screen.findByRole('combobox', { name: 'Select environment' })).toHaveTextContent('default');
  expect(calls).toBe(2);
});

it('restores an existing selection and clears a removed environment on reload', async () => {
  const values = new Map([['atlasuri-profiles-environment', JSON.stringify('stage')]]);
  vi.stubGlobal('localStorage', {
    getItem: (key: string) => values.get(key) ?? null,
    setItem: (key: string, value: string) => values.set(key, value),
    clear: () => values.clear(),
  });
  let exists = true;
  vi.stubGlobal('fetch', vi.fn(async (input: string) => {
    const data = input === '/api/v1/environments'
      ? (exists ? ['default', 'stage'] : ['default']).map((name) => ({
        name, auth_count: 0, tls_count: 0, connection_count: 0,
      }))
      : [];
    return new Response(JSON.stringify(data));
  }));
  const { unmount } = render(<ProfilesPage />);
  expect(await screen.findByText('stage', { exact: true })).toBeInTheDocument();
  unmount();
  exists = false;
  render(<ProfilesPage />);
  await waitFor(() => {
    expect(screen.getByRole('combobox', { name: 'Select environment' })).toHaveTextContent('default');
    expect(values.get('atlasuri-profiles-environment')).toBe('"default"');
  });
});
