import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, expect, it, vi } from 'vitest';
import { TestCaseParametersDialog } from './TestCaseParametersDialog';
import type { ParameterRow } from '@/lib/requestParameters';

afterEach(() => vi.unstubAllGlobals());

it('remembers safe inputs for the same case and excludes secret headers', async () => {
  const stored = new Map<string, string>();
  vi.stubGlobal('localStorage', {
    getItem: (key: string) => stored.get(key) ?? null,
    setItem: (key: string, value: string) => stored.set(key, value),
  });
  const inputs: ParameterRow[] = [
    { kind: 'variable', name: 'item', value: 'default', enabled: false },
    { kind: 'headers', step: 'lookup', name: 'Authorization', value: '', enabled: false, secret: true },
  ];
  const onRun = vi.fn(async () => true);
  const onClose = vi.fn();
  const dialog = <TestCaseParametersDialog caseId="orders" parameters={inputs} onRun={onRun} onClose={onClose} />;
  const user = userEvent.setup();
  const { unmount } = render(dialog);
  await user.clear(screen.getByLabelText('Variable value item'));
  await user.type(screen.getByLabelText('Variable value item'), 'A123');
  await user.type(screen.getByLabelText('Header value Authorization'), 'Bearer private');
  await user.click(screen.getByRole('button', { name: 'Run test case' }));
  await waitFor(() => expect(onClose).toHaveBeenCalled());
  expect(onRun).toHaveBeenCalledWith({
    variables: { item: 'A123' }, requests: { lookup: { headers: { Authorization: 'Bearer private' } } },
  });
  expect(stored.get('atlasuri-testcase-parameters:orders')).not.toContain('Bearer private');
  unmount();
  render(dialog);
  expect(screen.getByLabelText('Variable value item')).toHaveValue('A123');
  expect(screen.getByLabelText('Header value Authorization')).toHaveValue('');
});
