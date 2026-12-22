import { fields, sensitive, templateNames, visitSteps } from '@/lib/requestParameters';
import type {
  AuthProfileView,
  BatchReplayItemResult,
  HttpRequestOverride,
  ReplayConfigOverrides,
  RunDetail,
} from '@/api/types';
import * as React from 'react';
import {
  AlertTriangle,
  CheckCircle2,
  Plus,
  RotateCcw,
  Trash2,
  XCircle,
} from 'lucide-react';
import { ReplayTrafficIcon } from '@/components/icons/atlasuri-icons';
import {
  batchReplayRuns,
  fetchEnvironments,
  fetchProfiles,
  replayRun,
} from '@/api/client';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { cn } from '@/lib/utils';

type RequestTab = 'params' | 'headers' | 'auth' | 'body' | 'variables';

interface KvRow {
  id: number;
  key: string;
  value: string;
  enabled: boolean;
  originalKey?: string;
  originalValue?: string;
  isSecret?: boolean;
}

interface HttpStepMeta {
  name: string;
  method: string;
  endpoint: string;
  originalParams: Array<{ key: string; value: string }>;
  originalHeaders: Array<{ key: string; value: string; isSecret: boolean }>;
  originalAuthProfile: string;
  hasOriginalBody: boolean;
  originalBodyFormat: 'json' | 'raw';
  originalBodyValue: string;
}

interface StepDraft {
  params: KvRow[];
  headers: KvRow[];
  authProfile: string; // '__keep__' | '__none__' | <profile name>
  bodyFormat: 'json' | 'raw';
  bodyValue: string;
  bodyDirty: boolean;
  bodyCleared: boolean;
}

interface VariableRow {
  id: number;
  key: string;
  value: string;
  enabled: boolean;
  originalValue?: string;
  isSecret?: boolean;
}

function stringifyValue(value: unknown): string {
  if (typeof value === 'string') return value;
  if (value === undefined || value === null) return '';
  return JSON.stringify(value);
}

function extractHttpSteps(run: RunDetail | undefined): HttpStepMeta[] {
  if (!run?.plan?.tasks) return [];
  const rawSteps = new Map<string, Record<string, unknown>>();
  const ambiguous = new Set<string>();
  visitSteps(
    run.plan.tasks.map((task) => task.step_definition),
    (step) => {
      if (typeof step.name !== 'string') return;
      if (rawSteps.has(step.name)) ambiguous.add(step.name);
      if (step.protocol === 'http' || step.protocol === 'https') {
        rawSteps.set(step.name, step);
      }
    },
  );
  ambiguous.forEach((name) => rawSteps.delete(name));

  const metas: HttpStepMeta[] = [];
  for (const [name, step] of rawSteps.entries()) {
    const method =
      typeof step.method === 'string' && step.method.trim()
        ? step.method.trim().toUpperCase()
        : 'GET';
    const endpoint =
      typeof step.endpoint === 'string'
        ? step.endpoint
        : typeof step.path === 'string'
          ? step.path
          : '';
    const paramsMap = fields(step.params ?? step.query_params);
    const originalParams = Object.entries(paramsMap).map(([key, value]) => ({
      key,
      value: stringifyValue(value),
    }));
    const headersMap = fields(step.headers);
    const originalHeaders = Object.entries(headersMap).map(([key, value]) => {
      const str = stringifyValue(value);
      const isSecret = sensitive(key) || str === '[REDACTED]';
      return { key, value: isSecret ? '' : str, isSecret };
    });
    const originalAuthProfile =
      typeof step.auth_profile === 'string' ? step.auth_profile : '';
    const hasOriginalBody = step.body !== undefined && step.body !== null;
    const originalBodyFormat: 'json' | 'raw' =
      typeof step.body === 'string' ? 'raw' : 'json';
    const originalBodyValue = !hasOriginalBody
      ? ''
      : typeof step.body === 'string'
        ? step.body
        : JSON.stringify(step.body, null, 2);

    metas.push({
      name,
      method,
      endpoint,
      originalParams,
      originalHeaders,
      originalAuthProfile,
      hasOriginalBody,
      originalBodyFormat,
      originalBodyValue,
    });
  }
  return metas;
}

function originalVariables(runs: RunDetail[]) {
  const all = new Map<string, { value: string; isSecret: boolean }>();
  for (const run of runs) {
    const data = {
      ...run.resolved_global_variables,
      ...run.plan?.plan_variables,
      ...run.plan?.initial_variables,
    };
    const names = [
      ...Object.keys(data),
      ...templateNames(run.plan?.tasks?.map((task) => task.step_definition)),
    ];
    for (const name of names) {
      const value = data[name];
      const redacted =
        sensitive(name) ||
        run.secret_variable_names?.includes(name) ||
        value === '[REDACTED]';
      const rendered =
        redacted || value === undefined
          ? ''
          : typeof value === 'string'
            ? value
            : JSON.stringify(value);
      if (!all.has(name)) {
        all.set(name, { value: rendered, isSecret: !!redacted });
      } else {
        const existing = all.get(name)!;
        if (existing.value !== rendered) {
          all.set(name, { value: '', isSecret: existing.isSecret || !!redacted });
        }
      }
    }
  }
  return [...all.entries()].sort(([left], [right]) => left.localeCompare(right));
}

function methodBadgeClass(method: string): string {
  switch (method) {
    case 'GET':
      return 'bg-emerald-500/15 text-emerald-700 dark:text-emerald-400 border-emerald-500/30';
    case 'POST':
      return 'bg-sky-500/15 text-sky-700 dark:text-sky-400 border-sky-500/30';
    case 'PUT':
    case 'PATCH':
      return 'bg-amber-500/15 text-amber-700 dark:text-amber-400 border-amber-500/30';
    case 'DELETE':
      return 'bg-rose-500/15 text-rose-700 dark:text-rose-400 border-rose-500/30';
    default:
      return 'bg-muted text-muted-foreground border-border';
  }
}

interface ReplayDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  targetRuns: RunDetail[];
  onReplayComplete: (results: BatchReplayItemResult[]) => void;
  onInspectRun: (runId: string) => void;
}

export function ReplayDialog({
  open,
  onOpenChange,
  targetRuns,
  onReplayComplete,
  onInspectRun,
}: ReplayDialogProps) {
  const nextRowId = React.useRef(1);
  const allocId = () => nextRowId.current++;

  const isBatch = targetRuns.length > 1;
  const singleRun = !isBatch ? targetRuns[0] : undefined;
  const origCfg = singleRun?.plan?.config;

  const httpSteps = React.useMemo(
    () => (singleRun ? extractHttpSteps(singleRun) : []),
    [singleRun],
  );

  const [selectedStep, setSelectedStep] = React.useState('');
  const [activeTab, setActiveTab] = React.useState<RequestTab>('headers');
  const [stepDrafts, setStepDrafts] = React.useState<Record<string, StepDraft>>({});
  const [blankParam, setBlankParam] = React.useState({ key: '', value: '' });
  const [blankHeader, setBlankHeader] = React.useState({ key: '', value: '' });
  const [blankVar, setBlankVar] = React.useState({ key: '', value: '' });

  const [virtualUsers, setVirtualUsers] = React.useState('');
  const [envOverride, setEnvOverride] = React.useState('keep');
  const [availableEnvs, setAvailableEnvs] = React.useState<string[]>(['default']);
  const [availableAuthProfiles, setAvailableAuthProfiles] = React.useState<string[]>([]);
  const [mockStrategy, setMockStrategy] = React.useState('keep');
  const [traceMode, setTraceMode] = React.useState('keep');
  const [strictVars, setStrictVars] = React.useState('keep');
  const [varRows, setVarRows] = React.useState<VariableRow[]>([]);

  const [submitting, setSubmitting] = React.useState(false);
  const [submitError, setSubmitError] = React.useState<string | null>(null);
  const [batchResults, setBatchResults] = React.useState<BatchReplayItemResult[] | null>(
    null,
  );

  const initializeDrafts = React.useCallback(() => {
    const drafts: Record<string, StepDraft> = {};
    for (const step of httpSteps) {
      drafts[step.name] = {
        params: step.originalParams.map((p) => ({
          id: allocId(),
          key: p.key,
          value: p.value,
          enabled: true,
          originalKey: p.key,
          originalValue: p.value,
        })),
        headers: step.originalHeaders.map((h) => ({
          id: allocId(),
          key: h.key,
          value: h.value,
          enabled: true,
          originalKey: h.key,
          originalValue: h.value,
          isSecret: h.isSecret,
        })),
        authProfile: '__keep__',
        bodyFormat: step.originalBodyFormat,
        bodyValue: step.originalBodyValue,
        bodyDirty: false,
        bodyCleared: false,
      };
    }
    setStepDrafts(drafts);

    const firstStep = httpSteps[0];
    setSelectedStep(firstStep?.name ?? '');
    if (firstStep) {
      if (firstStep.originalHeaders.length > 0) setActiveTab('headers');
      else if (firstStep.originalParams.length > 0) setActiveTab('params');
      else if (firstStep.hasOriginalBody) setActiveTab('body');
      else setActiveTab('headers');
    } else {
      setActiveTab('variables');
    }

    setBlankParam({ key: '', value: '' });
    setBlankHeader({ key: '', value: '' });
    setBlankVar({ key: '', value: '' });
    setVirtualUsers('');
    setEnvOverride('keep');
    setMockStrategy('keep');
    setTraceMode('keep');
    setStrictVars('keep');

    const previous =
      targetRuns.length === 1 ? targetRuns[0].plan?.initial_variables : undefined;
    setVarRows(
      originalVariables(targetRuns).map(([key, info]) => ({
        id: allocId(),
        key,
        value: info.value,
        originalValue: info.value,
        isSecret: info.isSecret,
        enabled:
          !!previous &&
          Object.hasOwn(previous, key) &&
          previous[key] === info.value &&
          !info.isSecret,
      })),
    );
    setSubmitError(null);
    setBatchResults(null);
  }, [httpSteps, targetRuns]);

  React.useEffect(() => {
    if (!open) return;
    initializeDrafts();
    setSubmitting(false);
    fetchEnvironments()
      .then((envs) => {
        const names = envs.map((e) => e.name);
        if (names.length > 0) setAvailableEnvs(names);
      })
      .catch(() => {
        // Keep default list when offline
      });
  }, [open, initializeDrafts]);

  const effectiveEnv =
    envOverride !== 'keep' ? envOverride : origCfg?.env || 'default';

  React.useEffect(() => {
    if (!open || isBatch || httpSteps.length === 0) return;
    if (typeof fetchProfiles !== 'function') return;
    let cancelled = false;
    Promise.all([
      fetchProfiles<AuthProfileView>(effectiveEnv, 'auth').catch(() => []),
      effectiveEnv !== 'default'
        ? fetchProfiles<AuthProfileView>('default', 'auth').catch(() => [])
        : Promise.resolve([]),
    ]).then(([envAuth, defAuth]) => {
      if (cancelled) return;
      const names = Array.from(
        new Set([...envAuth, ...defAuth].map((p) => p.name)),
      ).sort();
      setAvailableAuthProfiles(names);
    });
    return () => {
      cancelled = true;
    };
  }, [open, isBatch, httpSteps.length, effectiveEnv]);

  const legacyCount = targetRuns.filter((r) => r.replayable === false).length;
  const activeStepMeta = httpSteps.find((s) => s.name === selectedStep);
  const activeDraft = activeStepMeta ? stepDrafts[activeStepMeta.name] : undefined;

  const updateStepDraft = (
    stepName: string,
    updater: (draft: StepDraft) => StepDraft,
  ) => {
    setStepDrafts((prev) => {
      const current = prev[stepName];
      if (!current) return prev;
      return { ...prev, [stepName]: updater(current) };
    });
  };

  const updateKvRow = (
    stepName: string,
    kind: 'params' | 'headers',
    id: number,
    patch: Partial<KvRow>,
  ) => {
    updateStepDraft(stepName, (draft) => ({
      ...draft,
      [kind]: draft[kind].map((row) => (row.id === id ? { ...row, ...patch } : row)),
    }));
  };

  const removeKvRow = (
    stepName: string,
    kind: 'params' | 'headers',
    row: KvRow,
  ) => {
    updateStepDraft(stepName, (draft) => ({
      ...draft,
      [kind]: row.originalKey
        ? draft[kind].map((r) => (r.id === row.id ? { ...r, enabled: false } : r))
        : draft[kind].filter((r) => r.id !== row.id),
    }));
  };

  const promoteBlankKv = (
    stepName: string,
    kind: 'params' | 'headers',
    field: 'key' | 'value',
    val: string,
  ) => {
    const prevBlank = kind === 'params' ? blankParam : blankHeader;
    const next = { ...prevBlank, [field]: val };
    if (next.key !== '' || next.value !== '') {
      updateStepDraft(stepName, (draft) => ({
        ...draft,
        [kind]: [
          ...draft[kind],
          { id: allocId(), key: next.key, value: next.value, enabled: true },
        ],
      }));
      if (kind === 'params') setBlankParam({ key: '', value: '' });
      else setBlankHeader({ key: '', value: '' });
    }
  };

  const promoteBlankVar = (field: 'key' | 'value', val: string) => {
    const next = { ...blankVar, [field]: val };
    if (next.key !== '' || next.value !== '') {
      setVarRows((prev) => [
        ...prev,
        { id: allocId(), key: next.key, value: next.value, enabled: true },
      ]);
      setBlankVar({ key: '', value: '' });
    }
  };

  const updateVariableRow = (
    id: number,
    patch: Partial<VariableRow>,
  ) => {
    setVarRows((prev) =>
      prev.map((row) => (row.id === id ? { ...row, ...patch } : row)),
    );
  };

  const removeVariableRow = (id: number) => {
    setVarRows((prev) => prev.filter((row) => row.id !== id));
  };

  const buildOverrides = (): {
    config?: ReplayConfigOverrides;
    variables?: Record<string, string>;
    requests?: Record<string, HttpRequestOverride>;
    validationError?: string;
  } => {
    const config: ReplayConfigOverrides = {};
    if (virtualUsers.trim() !== '') {
      const parsedVus = Number(virtualUsers.trim());
      if (!Number.isInteger(parsedVus) || parsedVus < 1) {
        return { validationError: 'Virtual Users must be an integer >= 1.' };
      }
      config.virtual_users = parsedVus;
    }
    if (mockStrategy !== 'keep') config.mock_strategy = mockStrategy;
    if (traceMode !== 'keep') config.trace_mode = traceMode;
    if (strictVars === 'true') config.strict_variables = true;
    else if (strictVars === 'false') config.strict_variables = false;
    if (envOverride !== 'keep') config.env = envOverride;

    const varEntries: [string, string][] = [];
    for (const row of varRows) {
      const k = row.key.trim();
      if (!k || !row.enabled || row.value === '[REDACTED]') continue;
      if (row.isSecret && row.value === '') continue;
      varEntries.push([k, row.value]);
    }
    const variables = Object.fromEntries(varEntries);

    const requests: Record<string, HttpRequestOverride> = {};
    if (!isBatch) {
      for (const meta of httpSteps) {
        const draft = stepDrafts[meta.name];
        if (!draft) continue;

        const override: HttpRequestOverride = {};

        // Params diff
        const removeParams: string[] = [];
        const addOrEditParams: Record<string, string> = {};
        for (const row of draft.params) {
          const trimmedKey = row.key.trim();
          if (row.originalKey !== undefined) {
            if (!row.enabled || trimmedKey !== row.originalKey) {
              removeParams.push(row.originalKey);
            }
            if (
              row.enabled &&
              trimmedKey &&
              (trimmedKey !== row.originalKey || row.value !== row.originalValue)
            ) {
              addOrEditParams[trimmedKey] = row.value;
            }
          } else if (row.enabled && trimmedKey) {
            addOrEditParams[trimmedKey] = row.value;
          }
        }
        if (removeParams.length > 0) override.remove_params = removeParams;
        if (Object.keys(addOrEditParams).length > 0) override.params = addOrEditParams;

        // Headers diff
        const removeHeaders: string[] = [];
        const addOrEditHeaders: Record<string, string> = {};
        for (const row of draft.headers) {
          const trimmedKey = row.key.trim();
          if (row.originalKey !== undefined) {
            if (!row.enabled || trimmedKey.toLowerCase() !== row.originalKey.toLowerCase()) {
              removeHeaders.push(row.originalKey);
            }
            if (row.enabled && trimmedKey) {
              const unchangedSecret = row.isSecret && row.value === '';
              const keyChanged =
                trimmedKey.toLowerCase() !== row.originalKey.toLowerCase();
              const valChanged = !unchangedSecret && row.value !== row.originalValue;
              if (keyChanged || valChanged) {
                if (!unchangedSecret && row.value !== '[REDACTED]') {
                  addOrEditHeaders[trimmedKey] = row.value;
                }
              }
            }
          } else if (row.enabled && trimmedKey && row.value !== '[REDACTED]') {
            addOrEditHeaders[trimmedKey] = row.value;
          }
        }
        if (removeHeaders.length > 0) override.remove_headers = removeHeaders;
        if (Object.keys(addOrEditHeaders).length > 0) override.headers = addOrEditHeaders;

        // Auth profile diff
        if (draft.authProfile === '__none__' && meta.originalAuthProfile) {
          override.clear_auth_profile = true;
        } else if (
          draft.authProfile !== '__keep__' &&
          draft.authProfile !== '__none__' &&
          draft.authProfile !== meta.originalAuthProfile
        ) {
          override.auth_profile = draft.authProfile;
        }

        // Body diff
        if (draft.bodyCleared && meta.hasOriginalBody) {
          override.clear_body = true;
        } else if (draft.bodyDirty) {
          if (draft.bodyFormat === 'json') {
            try {
              const parsed: unknown = JSON.parse(draft.bodyValue);
              override.body = { format: 'json', value: parsed };
            } catch {
              return {
                validationError: `Step '${meta.name}': Enter valid JSON or select Raw text.`,
              };
            }
          } else {
            override.body = { format: 'raw', value: draft.bodyValue };
          }
        }

        if (Object.keys(override).length > 0) {
          requests[meta.name] = override;
        }
      }
    }

    return {
      config: Object.keys(config).length > 0 ? config : undefined,
      variables: Object.keys(variables).length > 0 ? variables : undefined,
      requests: Object.keys(requests).length > 0 ? requests : undefined,
    };
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (targetRuns.length === 0) return;

    const { config, variables, requests, validationError } = buildOverrides();
    if (validationError) {
      setSubmitError(validationError);
      return;
    }

    setSubmitting(true);
    setSubmitError(null);

    try {
      if (!isBatch) {
        const source = targetRuns[0];
        const res = await replayRun(source.run_id, { config, variables, requests });
        const item: BatchReplayItemResult = {
          source_run_id: source.run_id,
          status: res.status,
          run_id: res.run_id,
          replayed_from_run_id: res.replayed_from_run_id,
          namespace: res.namespace,
          http_status: 202,
        };
        onReplayComplete([item]);
        onOpenChange(false);
      } else {
        const resp = await batchReplayRuns({
          run_ids: targetRuns.map((r) => r.run_id),
          config,
          variables,
        });
        setBatchResults(resp.results);
        onReplayComplete(resp.results);
        if (resp.failed === 0) {
          onOpenChange(false);
        }
      }
    } catch (err) {
      setSubmitError(err instanceof Error ? err.message : 'Replay request failed');
    } finally {
      setSubmitting(false);
    }
  };

  const renderKvStatus = (row: KvRow) => {
    if (row.originalKey === undefined) {
      return (
        <Badge variant="info" className="text-[10px] px-1.5 py-0 shrink-0">
          Added
        </Badge>
      );
    }
    if (!row.enabled) {
      return (
        <Badge variant="destructive" className="text-[10px] px-1.5 py-0 shrink-0">
          Removed
        </Badge>
      );
    }
    const modified =
      row.key.trim() !== row.originalKey ||
      (row.value !== row.originalValue && !(row.isSecret && row.value === ''));
    return modified ? (
      <Badge variant="info" className="text-[10px] px-1.5 py-0 shrink-0">
        Modified
      </Badge>
    ) : (
      <Badge variant="secondary" className="text-[10px] px-1.5 py-0 shrink-0">
        Original
      </Badge>
    );
  };

  const activeParamsCount = activeDraft
    ? activeDraft.params.filter((r) => r.enabled && r.key.trim()).length
    : 0;
  const activeHeadersCount = activeDraft
    ? activeDraft.headers.filter((r) => r.enabled && r.key.trim()).length
    : 0;
  const activeAuthPresent =
    activeStepMeta && activeDraft
      ? activeDraft.authProfile === '__keep__'
        ? !!activeStepMeta.originalAuthProfile
        : activeDraft.authProfile !== '__none__'
      : false;
  const activeBodyModified =
    activeDraft ? activeDraft.bodyDirty || activeDraft.bodyCleared : false;
  const activeVarsCount = varRows.filter((r) => r.key.trim()).length;

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="w-[min(94vw,48rem)] max-w-[min(95vw,56rem)] max-h-[90dvh] flex flex-col overflow-hidden">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <ReplayTrafficIcon className="size-4 text-primary" />
            {isBatch
              ? `Replay ${targetRuns.length} Test Runs`
              : `Replay Run ${targetRuns[0]?.run_id.substring(0, 8) ?? ''}`}
          </DialogTitle>
          <DialogDescription>
            Re-execute persisted YAML plans with live request, config, and variable overrides.
          </DialogDescription>
        </DialogHeader>

        <form onSubmit={handleSubmit} className="flex flex-col min-h-0 flex-1 gap-4">
          <div className="space-y-4 overflow-y-auto pr-1 min-h-0 flex-1">
          {/* Target Runs & Active Step Summary Bar */}
          <div className="rounded-md border border-border bg-muted/30 p-3 space-y-2">
            {targetRuns.map((run) => (
              <div
                key={run.run_id}
                className="flex items-center justify-between gap-2 text-xs"
              >
                <div className="truncate">
                  <span className="font-semibold text-sm">
                    {run.plan?.namespace ?? 'unknown'}
                  </span>{' '}
                  <span className="font-mono text-muted-foreground">
                    ({run.run_id.substring(0, 8)}...)
                  </span>
                </div>
                {run.replayable === false ? (
                  <Badge variant="warning">No YAML</Badge>
                ) : (
                  <Badge variant="success">Ready</Badge>
                )}
              </div>
            ))}

            {activeStepMeta && (
              <div className="flex flex-wrap items-center justify-between gap-2 pt-1.5 border-t border-border/60">
                <div className="flex items-center gap-2 min-w-0 flex-1">
                  <span
                    className={cn(
                      'inline-flex items-center rounded border px-1.5 py-0.5 text-[11px] font-mono font-semibold shrink-0',
                      methodBadgeClass(activeStepMeta.method),
                    )}
                  >
                    {activeStepMeta.method}
                  </span>
                  <span
                    className="font-mono text-xs text-foreground truncate"
                    title={activeStepMeta.endpoint}
                  >
                    {activeStepMeta.endpoint || '(endpoint from connection profile)'}
                  </span>
                </div>
                <div className="shrink-0">
                  <Select value={selectedStep} onValueChange={setSelectedStep}>
                    <SelectTrigger
                      aria-label="Select HTTP step"
                      className="h-7 text-xs gap-1.5 min-w-[11rem]"
                    >
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      {httpSteps.map((step, idx) => (
                        <SelectItem key={step.name} value={step.name}>
                          Step: {step.name} ({idx + 1}/{httpSteps.length})
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>
              </div>
            )}
          </div>

          {legacyCount > 0 && (
            <Alert variant="warning">
              <AlertTriangle className="size-4" />
              <AlertTitle>Legacy Run(s) Detected</AlertTitle>
              <AlertDescription>
                {legacyCount} selected run(s) have no persisted YAML and will return an explicit
                failure if included.
              </AlertDescription>
            </Alert>
          )}

          {/* Tabbed Request & Variable Overrides */}
          <div className="rounded-md border border-border p-3 space-y-3">
            <div className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">
              {activeStepMeta ? 'Request Overrides' : 'Variable Overrides'}
            </div>

            <Tabs
              value={activeTab}
              onValueChange={(v) => setActiveTab(v as RequestTab)}
              className="w-full"
            >
              <TabsList className="w-full justify-start overflow-x-auto">
                {activeStepMeta && (
                  <>
                    <TabsTrigger value="params" className="gap-1.5 text-xs">
                      Params
                      {activeParamsCount > 0 && (
                        <Badge variant="secondary" className="h-4 px-1.5 text-[10px]">
                          {activeParamsCount}
                        </Badge>
                      )}
                    </TabsTrigger>
                    <TabsTrigger value="headers" className="gap-1.5 text-xs">
                      Headers
                      {activeHeadersCount > 0 && (
                        <Badge variant="secondary" className="h-4 px-1.5 text-[10px]">
                          {activeHeadersCount}
                        </Badge>
                      )}
                    </TabsTrigger>
                    <TabsTrigger value="auth" className="gap-1.5 text-xs">
                      Auth
                      <span
                        className={cn(
                          'size-1.5 rounded-full',
                          activeAuthPresent ? 'bg-emerald-500' : 'bg-muted-foreground/40',
                        )}
                      />
                    </TabsTrigger>
                    <TabsTrigger value="body" className="gap-1.5 text-xs">
                      Body
                      {(activeStepMeta.hasOriginalBody || activeBodyModified) && (
                        <span
                          className={cn(
                            'size-1.5 rounded-full',
                            activeBodyModified ? 'bg-primary' : 'bg-emerald-500',
                          )}
                        />
                      )}
                    </TabsTrigger>
                  </>
                )}
                <TabsTrigger value="variables" className="gap-1.5 text-xs">
                  Variables
                  <Badge variant="secondary" className="h-4 px-1.5 text-[10px]">
                    {activeVarsCount}
                  </Badge>
                </TabsTrigger>
              </TabsList>

              {/* PARAMS TAB */}
              {activeStepMeta && activeDraft && (
                <TabsContent value="params" className="space-y-2 pt-2">
                  {activeDraft.params.map((row) => (
                    <div key={row.id} className="flex items-center gap-2">
                      <input
                        type="checkbox"
                        aria-label={`Enable param ${row.key || 'row'}`}
                        checked={row.enabled}
                        onChange={(e) =>
                          updateKvRow(activeStepMeta.name, 'params', row.id, {
                            enabled: e.target.checked,
                          })
                        }
                        className="size-4 rounded border-input accent-primary cursor-pointer shrink-0"
                      />
                      <Input
                        aria-label="Param name"
                        placeholder="name"
                        value={row.key}
                        onChange={(e) =>
                          updateKvRow(activeStepMeta.name, 'params', row.id, {
                            key: e.target.value,
                            enabled: true,
                          })
                        }
                        className={cn(
                          'h-8 text-xs font-mono',
                          !row.enabled && 'opacity-50 line-through',
                        )}
                      />
                      <Input
                        aria-label="Param value"
                        placeholder="value"
                        value={row.value}
                        onChange={(e) =>
                          updateKvRow(activeStepMeta.name, 'params', row.id, {
                            value: e.target.value,
                            enabled: true,
                          })
                        }
                        className={cn(
                          'h-8 text-xs font-mono',
                          !row.enabled && 'opacity-50',
                        )}
                      />
                      {renderKvStatus(row)}
                      <Button
                        type="button"
                        variant="ghost"
                        size="icon"
                        className="size-8 shrink-0 text-muted-foreground hover:text-rose-500"
                        onClick={() => removeKvRow(activeStepMeta.name, 'params', row)}
                        aria-label={`Remove param ${row.key || 'row'}`}
                      >
                        <Trash2 className="size-3.5" />
                      </Button>
                    </div>
                  ))}

                  {/* Always-ready blank row */}
                  <div className="flex items-center gap-2">
                    <input
                      type="checkbox"
                      disabled
                      checked={false}
                      aria-label="New param row"
                      className="size-4 rounded border-input opacity-40 shrink-0"
                    />
                    <Input
                      aria-label="New param name"
                      placeholder="name"
                      value={blankParam.key}
                      onChange={(e) =>
                        promoteBlankKv(activeStepMeta.name, 'params', 'key', e.target.value)
                      }
                      className="h-8 text-xs font-mono"
                    />
                    <Input
                      aria-label="New param value"
                      placeholder="value"
                      value={blankParam.value}
                      onChange={(e) =>
                        promoteBlankKv(activeStepMeta.name, 'params', 'value', e.target.value)
                      }
                      className="h-8 text-xs font-mono"
                    />
                  </div>
                </TabsContent>
              )}

              {/* HEADERS TAB */}
              {activeStepMeta && activeDraft && (
                <TabsContent value="headers" className="space-y-2 pt-2">
                  {activeDraft.headers.map((row) => (
                    <div key={row.id} className="flex items-center gap-2">
                      <input
                        type="checkbox"
                        aria-label={`Enable header ${row.key || 'row'}`}
                        checked={row.enabled}
                        onChange={(e) =>
                          updateKvRow(activeStepMeta.name, 'headers', row.id, {
                            enabled: e.target.checked,
                          })
                        }
                        className="size-4 rounded border-input accent-primary cursor-pointer shrink-0"
                      />
                      <Input
                        aria-label="Header name"
                        placeholder="name"
                        value={row.key}
                        onChange={(e) =>
                          updateKvRow(activeStepMeta.name, 'headers', row.id, {
                            key: e.target.value,
                            enabled: true,
                          })
                        }
                        className={cn(
                          'h-8 text-xs font-mono',
                          !row.enabled && 'opacity-50 line-through',
                        )}
                      />
                      <Input
                        aria-label="Header value"
                        placeholder={
                          row.isSecret ? 'Secret (unchanged)' : 'value'
                        }
                        value={row.value}
                        onChange={(e) =>
                          updateKvRow(activeStepMeta.name, 'headers', row.id, {
                            value: e.target.value,
                            enabled: true,
                          })
                        }
                        className={cn(
                          'h-8 text-xs font-mono',
                          !row.enabled && 'opacity-50',
                        )}
                      />
                      {renderKvStatus(row)}
                      <Button
                        type="button"
                        variant="ghost"
                        size="icon"
                        className="size-8 shrink-0 text-muted-foreground hover:text-rose-500"
                        onClick={() => removeKvRow(activeStepMeta.name, 'headers', row)}
                        aria-label={`Remove header ${row.key || 'row'}`}
                      >
                        <Trash2 className="size-3.5" />
                      </Button>
                    </div>
                  ))}

                  {/* Always-ready blank row */}
                  <div className="flex items-center gap-2">
                    <input
                      type="checkbox"
                      disabled
                      checked={false}
                      aria-label="New header row"
                      className="size-4 rounded border-input opacity-40 shrink-0"
                    />
                    <Input
                      aria-label="New header name"
                      placeholder="name"
                      value={blankHeader.key}
                      onChange={(e) =>
                        promoteBlankKv(activeStepMeta.name, 'headers', 'key', e.target.value)
                      }
                      className="h-8 text-xs font-mono"
                    />
                    <Input
                      aria-label="New header value"
                      placeholder="value"
                      value={blankHeader.value}
                      onChange={(e) =>
                        promoteBlankKv(activeStepMeta.name, 'headers', 'value', e.target.value)
                      }
                      className="h-8 text-xs font-mono"
                    />
                  </div>
                </TabsContent>
              )}

              {/* AUTH TAB */}
              {activeStepMeta && activeDraft && (
                <TabsContent value="auth" className="space-y-3 pt-2">
                  <div className="space-y-1.5">
                    <label className="text-xs font-medium">
                      Auth Profile for <span className="font-mono">{activeStepMeta.name}</span>
                    </label>
                    <Select
                      value={activeDraft.authProfile}
                      onValueChange={(val) =>
                        updateStepDraft(activeStepMeta.name, (d) => ({
                          ...d,
                          authProfile: val,
                        }))
                      }
                    >
                      <SelectTrigger aria-label="Auth profile override">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value="__keep__">
                          {activeStepMeta.originalAuthProfile
                            ? `${activeStepMeta.originalAuthProfile} (original)`
                            : 'None (original)'}
                        </SelectItem>
                        {activeStepMeta.originalAuthProfile && (
                          <SelectItem value="__none__">None (clear auth profile)</SelectItem>
                        )}
                        {availableAuthProfiles
                          .filter((name) => name !== activeStepMeta.originalAuthProfile)
                          .map((name) => (
                            <SelectItem key={name} value={name}>
                              {name}
                            </SelectItem>
                          ))}
                      </SelectContent>
                    </Select>
                    <p className="text-[11px] text-muted-foreground">
                      To override inline auth headers (such as <code>Authorization</code> or{' '}
                      <code>X-API-Key</code>), edit or add them in the <strong>Headers</strong> tab.
                    </p>
                  </div>
                </TabsContent>
              )}

              {/* BODY TAB */}
              {activeStepMeta && activeDraft && (
                <TabsContent value="body" className="space-y-2.5 pt-2">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex items-center gap-2">
                      <Select
                        value={activeDraft.bodyFormat}
                        onValueChange={(format: 'json' | 'raw') =>
                          updateStepDraft(activeStepMeta.name, (d) => ({
                            ...d,
                            bodyFormat: format,
                            bodyDirty: true,
                            bodyCleared: false,
                          }))
                        }
                      >
                        <SelectTrigger
                          aria-label="Request body format"
                          className="h-8 w-32 text-xs"
                        >
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          <SelectItem value="json">JSON</SelectItem>
                          <SelectItem value="raw">Raw text</SelectItem>
                        </SelectContent>
                      </Select>
                      {activeDraft.bodyCleared ? (
                        <Badge variant="destructive" className="text-[10px]">
                          Cleared
                        </Badge>
                      ) : activeDraft.bodyDirty ? (
                        <Badge variant="info" className="text-[10px]">
                          Modified
                        </Badge>
                      ) : activeStepMeta.hasOriginalBody ? (
                        <Badge variant="secondary" className="text-[10px]">
                          Original
                        </Badge>
                      ) : (
                        <span className="text-xs text-muted-foreground">No body in original step</span>
                      )}
                    </div>

                    {activeStepMeta.hasOriginalBody && (
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        className="h-7 px-2 text-xs"
                        onClick={() =>
                          updateStepDraft(activeStepMeta.name, (d) => ({
                            ...d,
                            bodyCleared: !d.bodyCleared,
                            bodyDirty: false,
                          }))
                        }
                      >
                        {activeDraft.bodyCleared ? 'Restore Original Body' : 'Clear Body'}
                      </Button>
                    )}
                  </div>

                  {!activeDraft.bodyCleared && (
                    <textarea
                      aria-label="Request body"
                      placeholder={
                        activeDraft.bodyFormat === 'json'
                          ? '{"key": "value"}'
                          : 'Enter raw request body...'
                      }
                      className="w-full rounded-md border border-input bg-background p-2 font-mono text-xs"
                      rows={Math.min(12, Math.max(4, activeDraft.bodyValue.split('\n').length + 1))}
                      value={activeDraft.bodyValue}
                      onChange={(event) =>
                        updateStepDraft(activeStepMeta.name, (d) => ({
                          ...d,
                          bodyValue: event.target.value,
                          bodyDirty: true,
                          bodyCleared: false,
                        }))
                      }
                    />
                  )}
                </TabsContent>
              )}

              {/* VARIABLES TAB */}
              <TabsContent value="variables" className="space-y-2 pt-2">
                <div className="flex items-center justify-end">
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-7 px-2 text-xs"
                    onClick={() =>
                      setVarRows((prev) => [
                        ...prev,
                        { id: allocId(), key: '', value: '', enabled: true },
                      ])
                    }
                  >
                    <Plus className="size-3.5" />
                    Add Variable
                  </Button>
                </div>
                {varRows.map((row) => (
                  <div key={row.id} className="flex items-center gap-2">
                    <input
                      type="checkbox"
                      aria-label={`Enable variable ${row.key || 'row'}`}
                      checked={row.enabled}
                      onChange={(e) =>
                        updateVariableRow(row.id, { enabled: e.target.checked })
                      }
                      className="size-4 rounded border-input accent-primary cursor-pointer shrink-0"
                    />
                    <Input
                      aria-label="Variable key"
                      placeholder="Key"
                      value={row.key}
                      onChange={(e) =>
                        updateVariableRow(row.id, { key: e.target.value, enabled: true })
                      }
                      className="h-8 text-xs font-mono"
                    />
                    <Input
                      aria-label="Variable value"
                      placeholder={row.isSecret ? 'Secret (unchanged)' : 'Value'}
                      value={row.value}
                      onChange={(e) =>
                        updateVariableRow(row.id, { value: e.target.value, enabled: true })
                      }
                      className="h-8 text-xs font-mono"
                    />
                    <Button
                      type="button"
                      variant="ghost"
                      size="icon"
                      className="size-8 shrink-0 text-muted-foreground hover:text-rose-500"
                      onClick={() => removeVariableRow(row.id)}
                      aria-label="Remove variable"
                    >
                      <Trash2 className="size-3.5" />
                    </Button>
                  </div>
                ))}

                {/* Always-ready blank variable row */}
                <div className="flex items-center gap-2">
                  <input
                    type="checkbox"
                    disabled
                    checked={false}
                    aria-label="New variable row"
                    className="size-4 rounded border-input opacity-40 shrink-0"
                  />
                  <Input
                    aria-label="New variable key"
                    placeholder="Key"
                    value={blankVar.key}
                    onChange={(e) => promoteBlankVar('key', e.target.value)}
                    className="h-8 text-xs font-mono"
                  />
                  <Input
                    aria-label="New variable value"
                    placeholder="Value"
                    value={blankVar.value}
                    onChange={(e) => promoteBlankVar('value', e.target.value)}
                    className="h-8 text-xs font-mono"
                  />
                </div>
              </TabsContent>
            </Tabs>
          </div>

          {/* Execution Config Overrides (showing actual original values) */}
          <div className="space-y-3 rounded-md border border-border p-3">
            <div className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">
              Execution Config Overrides
            </div>

            <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
              <div className="space-y-1">
                <label htmlFor="replay-vus" className="text-xs font-medium">
                  Virtual Users
                </label>
                <Input
                  id="replay-vus"
                  type="number"
                  min={1}
                  placeholder={
                    origCfg ? `${origCfg.virtual_users} (original)` : 'Keep original'
                  }
                  value={virtualUsers}
                  onChange={(e) => setVirtualUsers(e.target.value)}
                />
              </div>

              <div className="space-y-1">
                <label className="text-xs font-medium">Mock Strategy</label>
                <Select value={mockStrategy} onValueChange={setMockStrategy}>
                  <SelectTrigger aria-label="Mock Strategy override">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="keep">
                      {origCfg ? `${origCfg.mock_strategy} (original)` : 'Keep original'}
                    </SelectItem>
                    <SelectItem value="auto">auto</SelectItem>
                    <SelectItem value="required">required</SelectItem>
                    <SelectItem value="disabled">disabled</SelectItem>
                  </SelectContent>
                </Select>
              </div>

              <div className="space-y-1">
                <label className="text-xs font-medium">Trace Mode</label>
                <Select value={traceMode} onValueChange={setTraceMode}>
                  <SelectTrigger aria-label="Trace Mode override">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="keep">
                      {origCfg ? `${origCfg.trace_mode} (original)` : 'Keep original'}
                    </SelectItem>
                    <SelectItem value="full">full</SelectItem>
                    <SelectItem value="failures_only">failures_only</SelectItem>
                    <SelectItem value="off">off</SelectItem>
                  </SelectContent>
                </Select>
              </div>

              <div className="space-y-1">
                <label className="text-xs font-medium">Strict Variables</label>
                <Select value={strictVars} onValueChange={setStrictVars}>
                  <SelectTrigger aria-label="Strict Variables override">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="keep">
                      {origCfg
                        ? `${origCfg.strict_variables ? 'Enabled' : 'Disabled'} (original)`
                        : 'Keep original'}
                    </SelectItem>
                    <SelectItem value="true">Enabled</SelectItem>
                    <SelectItem value="false">Disabled</SelectItem>
                  </SelectContent>
                </Select>
              </div>

              <div className="space-y-1 sm:col-span-2">
                <label className="text-xs font-medium">Environment Namespace</label>
                <Select value={envOverride} onValueChange={setEnvOverride}>
                  <SelectTrigger aria-label="Environment override">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="keep">
                      {origCfg
                        ? `${origCfg.env || 'default'} (original)`
                        : 'Keep original'}
                    </SelectItem>
                    {availableEnvs.map((env) => (
                      <SelectItem key={env} value={env}>
                        {env}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
            </div>
          </div>

          {submitError && (
            <Alert variant="destructive">
              <XCircle className="size-4" />
              <AlertTitle>Replay Failed</AlertTitle>
              <AlertDescription className="break-words">{submitError}</AlertDescription>
            </Alert>
          )}

          {batchResults && (
            <div className="rounded-md border border-border p-3 space-y-2 text-xs">
              <div className="font-semibold">Batch Replay Outcome</div>
              <div className="space-y-1.5 max-h-40 overflow-y-auto">
                {batchResults.map((item) => (
                  <div
                    key={item.source_run_id}
                    className="flex items-start justify-between gap-2 rounded border border-border bg-muted/20 p-2"
                  >
                    <div className="space-y-0.5 min-w-0">
                      <div className="flex items-center gap-1.5 font-mono">
                        {item.run_id ? (
                          <CheckCircle2 className="size-3.5 text-emerald-500 shrink-0" />
                        ) : (
                          <XCircle className="size-3.5 text-rose-500 shrink-0" />
                        )}
                        <span>{item.source_run_id.substring(0, 8)}...</span>
                      </div>
                      {item.error && (
                        <div className="text-rose-500 break-words">
                          HTTP {item.http_status}: {item.error}
                        </div>
                      )}
                    </div>
                    {item.run_id && (
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        className="h-6 px-2 text-ui-11 shrink-0"
                        onClick={() => {
                          onInspectRun(item.run_id!);
                          onOpenChange(false);
                        }}
                      >
                        Inspect {item.run_id.substring(0, 8)}
                      </Button>
                    )}
                  </div>
                ))}
              </div>
            </div>
          )}

          </div>

          <DialogFooter className="sm:justify-between gap-2 shrink-0 pt-2 border-t border-border">
            <Button
              type="button"
              variant="ghost"
              size="sm"
              onClick={initializeDrafts}
              disabled={submitting}
              className="text-muted-foreground"
            >
              <RotateCcw className="size-3.5" />
              Reset Overrides
            </Button>
            <div className="flex items-center gap-2">
              <Button
                type="button"
                variant="outline"
                onClick={() => onOpenChange(false)}
                disabled={submitting}
              >
                Close
              </Button>
              <Button type="submit" disabled={submitting || targetRuns.length === 0}>
                <ReplayTrafficIcon className="size-3.5" />
                {submitting
                  ? 'Replaying...'
                  : isBatch
                    ? `Replay ${targetRuns.length} Runs`
                    : 'Start Replay'}
              </Button>
            </div>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
