import { load } from 'js-yaml';
import type { HttpRequestOverride } from '@/api/types';

type Fields = Record<string, unknown>;
export const fields = (value: unknown): Fields =>
  value && typeof value === 'object' && !Array.isArray(value) ? value as Fields : {};

export const sensitive = (name: string) =>
  /password|passwd|pwd|secret|token|authorization|api[_-]?key|cookie|private[_-]?key|client[_-]?key|credential|connection[_-]?string|jwt|bearer/i.test(name);

export function visitSteps(value: unknown, visit: (step: Fields) => void, visited = new WeakSet<object>()) {
  if (!value || typeof value !== 'object' || visited.has(value)) return;
  visited.add(value);
  if (Array.isArray(value)) {
    value.forEach((step) => visitSteps(step, visit, visited));
    return;
  }
  const step = fields(value);
  if (!Object.keys(step).length) return;
  visit(step);
  visitSteps(step.parallel, visit, visited);
  visitSteps(step.do ?? step.do_steps, visit, visited);
}

export function templateNames(value: unknown): string[] {
  const names = new Set<string>();
  const visited = new WeakSet<object>();
  function walk(child: unknown) {
    if (typeof child === 'string') {
      for (const match of child.matchAll(/\{\{\s*([\w.-]+)\s*\}\}|\$\{\s*(?:\$context\.|\$)?([\w.-]+)\s*\}/g)) {
        names.add(match[1] ?? match[2]);
      }
    } else if (child && typeof child === 'object' && !visited.has(child)) {
      visited.add(child);
      for (const [name, value] of Object.entries(child)) {
        walk(name);
        walk(value);
      }
    }
  }
  walk(value);
  return [...names];
}

export interface ParameterRow {
  kind: 'variable' | 'endpoint' | 'path' | 'params' | 'headers';
  step?: string;
  name: string;
  value: string;
  enabled: boolean;
  secret?: boolean;
}

export const parameterKey = (row: ParameterRow) => JSON.stringify([row.step, row.kind, row.name]);
const stringify = (value: unknown) => typeof value === 'string' ? value : JSON.stringify(value) ?? '';

export function collectParameters(yaml: string): ParameterRow[] {
  const plan = fields(load(yaml, { json: false }));
  const requests: ParameterRow[] = [];
  const defaults = fields(fields(plan.config).variables);
  const names = new Map<string, boolean>();
  visitSteps(plan.scenario, (step) => {
    if (step.protocol === 'script') return;
    for (const name of templateNames([step.endpoint, step.connection, step.path, step.params, step.query_params, step.headers, step.body, step.message, step.metadata, step.query, step.topic, step.service])) {
      if (!/^(global|context|run|vu|faker|random)\./.test(name) && name !== 'env') {
        names.set(name, names.get(name) ?? sensitive(name));
      }
    }
    for (const [key, value] of Object.entries(fields(step.headers))) {
      if (sensitive(key)) templateNames(value).forEach((name) => {
        if (names.has(name)) names.set(name, true);
      });
    }
    if ((step.protocol !== 'http' && step.protocol !== 'https') || typeof step.name !== 'string') return;
    const makeRow = (kind: ParameterRow['kind'], name: string, value: unknown, secret = false) =>
      requests.push({ kind, step: step.name as string, name, value: secret ? '' : stringify(value), enabled: false, secret });
    for (const [key, value] of Object.entries(fields(step.params ?? step.query_params))) {
      makeRow('params', key, value, sensitive(key));
    }
    for (const [key, value] of Object.entries(fields(step.headers))) makeRow('headers', key, value, sensitive(key));
    for (const kind of ['path', 'endpoint'] as const) {
      if (typeof step[kind] === 'string') makeRow(kind, kind, step[kind]);
    }
  });
  if (!names.size && !requests.some((row) => row.kind === 'params' || row.kind === 'headers') &&
      !requests.some((row) => row.kind === 'path')) return [];
  return [
    ...Array.from(names, ([name, secret]): ParameterRow => ({
      kind: 'variable', name, enabled: false, secret,
      value: secret ? '' : stringify(defaults[name]),
    })),
    ...requests,
  ];
}

export function requestParameters(rows: ParameterRow[]) {
  const vars = new Map<string, string>();
  const requests = new Map<string, HttpRequestOverride>();
  for (const row of rows) {
    const name = row.name.trim();
    if (!row.enabled || !name || (row.secret && !row.value)) continue;
    if (row.kind === 'variable') {
      vars.set(name, row.value);
      continue;
    }
    if (!row.step) continue;
    const request = requests.get(row.step) ?? {};
    if (row.kind === 'endpoint' || row.kind === 'path') {
      request[row.kind] = row.value;
    } else {
      request[row.kind] = { ...request[row.kind], [name]: row.value };
    }
    requests.set(row.step, request);
  }
  return { variables: Object.fromEntries(vars), requests: Object.fromEntries(requests) };
}
