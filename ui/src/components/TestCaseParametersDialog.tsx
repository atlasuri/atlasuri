import * as React from 'react';
import { Button } from '@/components/ui/button';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { isText, readPreference, writePreference } from '@/lib/preferences';
import { fields, parameterKey, requestParameters, sensitive, type ParameterRow } from '@/lib/requestParameters';

type Inputs = ReturnType<typeof requestParameters>;

const labels = { variable: 'Variable', endpoint: 'Endpoint', path: 'Path', params: 'Query', headers: 'Header' };
const rememberedHeaders = new Set(['accept', 'accept-language', 'content-type', 'x-request-id', 'x-correlation-id']);

function remember(row: ParameterRow): boolean {
  if (row.secret || sensitive(row.name)) return false;
  if (row.kind === 'variable' || row.kind === 'params') return true;
  if (row.kind === 'headers') return rememberedHeaders.has(row.name.toLowerCase());
  if (row.kind === 'path') return row.value.startsWith('/') && !/[?#]/.test(row.value);
  return false;
}

export function TestCaseParametersDialog({
  caseId, parameters, onClose, onRun,
}: {
  caseId: string;
  parameters: ParameterRow[];
  onClose: () => void;
  onRun: (inputs: Inputs) => Promise<boolean>;
}) {
  const key = `atlasuri-testcase-parameters:${caseId}`;
  const [rows, setRows] = React.useState(() => {
    const saved = fields(readPreference<unknown>(key, {}, (value): value is object =>
      !!value && typeof value === 'object' && !Array.isArray(value)));
    const rows = parameters.map((row) => {
      const previous = saved[parameterKey(row)];
      return remember(row) && isText(previous) ? { ...row, value: previous, enabled: true } : row;
    });
    const currentKeys = new Set(parameters.map(parameterKey));
    for (const [id, value] of Object.entries(saved)) {
      if (currentKeys.has(id) || typeof value !== 'string') continue;
      try {
        const parsed: unknown = JSON.parse(id);
        if (!Array.isArray(parsed)) continue;
        const [step, kind, name] = parsed;
        if (typeof name !== 'string' || sensitive(name)) continue;
        if (kind === 'variable' || ((kind === 'params' || kind === 'headers') && typeof step === 'string' &&
              parameters.some((row) => row.step === step))) {
          const added: ParameterRow = { step: kind === 'variable' ? undefined : step, kind, name, value, enabled: true };
          if (remember(added)) rows.push(added);
        }
      } catch {
        // Ignore stale or malformed preference entries.
      }
    }
    return rows;
  });
  const [running, setRunning] = React.useState(false);
  const [launchError, setLaunchError] = React.useState(false);
  const stepNames = [...new Set(parameters.flatMap((row) => row.step ? [row.step] : []))];
  const change = (index: number, edit: Partial<ParameterRow>) => {
    setRows((current) => current.map((row, i) => i === index ? { ...row, ...edit } : row));
  };
  const add = (kind: 'variable' | 'params' | 'headers', step?: string) => {
    setRows((current) => [...current, { kind, step, name: '', value: '', enabled: true }]);
  };
  const submit = async (event: React.FormEvent) => {
    event.preventDefault();
    setRunning(true);
    setLaunchError(false);
    try {
      if (await onRun(requestParameters(rows))) {
        writePreference(key, Object.fromEntries(rows.filter((row) => row.enabled && row.name && remember(row))
          .map((row) => [parameterKey(row), row.value])));
        onClose();
      } else {
        setLaunchError(true);
      }
    } finally {
      setRunning(false);
    }
  };
  return (
    <Dialog open onOpenChange={(open) => { if (!open && !running) onClose(); }}>
      <DialogContent className="w-[min(94vw,52rem)] max-w-none max-h-[88dvh] overflow-y-auto">
        <DialogHeader>
          <DialogTitle>Test case parameters</DialogTitle>
          <DialogDescription>Edit the inputs for this run. Blank secret inputs keep the configured value.</DialogDescription>
        </DialogHeader>
        <form onSubmit={submit} className="space-y-3">
          {rows.map((row, i) => (
            <div key={i} className="grid gap-2 sm:grid-cols-[minmax(9rem,1fr)_2fr] sm:items-end">
              <label className="text-sm">
                {labels[row.kind]}{row.step && ` · ${row.step}`}
                <Input aria-label={`${labels[row.kind]} name ${i + 1}`} value={row.name}
                  readOnly={i < parameters.length} onChange={(e) => change(i, { name: e.target.value })} />
              </label>
              <Input aria-label={`${labels[row.kind]} value ${row.name || i + 1}`}
                type={row.secret || sensitive(row.name) ? 'password' : 'text'}
                autoComplete="off" value={row.value}
                onChange={(e) => change(i, { value: e.target.value, enabled: true })} />
            </div>
          ))}
          <div className="flex flex-wrap gap-2">
            <Button type="button" variant="outline" onClick={() => add('variable')}>Add variable</Button>
            {stepNames.map((step) => (
              <React.Fragment key={step}>
                <Button type="button" variant="outline" onClick={() => add('params', step)}>Add query · {step}</Button>
                <Button type="button" variant="outline" onClick={() => add('headers', step)}>Add header · {step}</Button>
              </React.Fragment>
            ))}
          </div>
          {launchError && <p role="alert">The server rejected the run. Check the parameters and try again.</p>}
          <DialogFooter>
            <Button type="button" variant="outline" onClick={onClose} disabled={running}>Cancel</Button>
            <Button type="submit" disabled={running}>Run test case</Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
