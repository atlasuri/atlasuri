import * as React from 'react';
import { CheckCircle2, ChevronDown, ChevronRight, XCircle } from 'lucide-react';
import type {
  ContextChange,
  ExecutionPlan,
  PollTimeoutDiagnostic,
  StepResult,
} from '@/api/types';
import {
  ContextDiffIcon,
  MockStrategyIcon,
  ProtocolCassandraIcon,
  ProtocolGrpcIcon,
  ProtocolHttpIcon,
  ProtocolKafkaIcon,
  ProtocolPostgresIcon,
  ProtocolRhaiIcon,
  StatusVerifyIcon,
  StepTelemetryIcon,
  VuContextIcon,
} from '@/components/icons/atlasuri-icons';
import { Badge } from '@/components/ui/badge';
import { Switch } from '@/components/ui/switch';
import { formatJsonOrText } from '@/lib/format';
import { cn } from '@/lib/utils';

interface StepTimelineProps {
  vuId: number;
  plan?: ExecutionPlan | null;
  results: StepResult[];
  loading: boolean;
  error: string | null;
}

function getProtocolIcon(protocol: string) {
  const lower = protocol.toLowerCase();
  if (lower.startsWith('http')) return ProtocolHttpIcon;
  if (lower.startsWith('postgres')) return ProtocolPostgresIcon;
  if (lower.startsWith('cassandra')) return ProtocolCassandraIcon;
  if (lower.startsWith('kafka') || lower.startsWith('eventhub')) return ProtocolKafkaIcon;
  if (lower.startsWith('grpc')) return ProtocolGrpcIcon;
  if (lower.includes('script') || lower.includes('rhai')) return ProtocolRhaiIcon;
  return StepTelemetryIcon;
}

function formatPollLimitLabel(diag: PollTimeoutDiagnostic): string {
  switch (diag.terminated_by) {
    case 'max_attempts':
      return `max_attempts (${diag.max_attempts})`;
    case 'within_timeout':
      return `within (${diag.within})`;
    case 'max_attempts_and_within_timeout':
      return `max_attempts (${diag.max_attempts}) & within (${diag.within})`;
    case 'run_deadline':
      return 'run_deadline';
    case 'cancelled':
      return 'cancelled';
  }
}

function formatPollObservedSummary(diag: PollTimeoutDiagnostic): string {
  switch (diag.observed_state) {
    case 'value':
      return diag.last_observed_value ?? '""';
    case 'null':
      return 'JSON null';
    case 'missing':
      return 'Missing';
    case 'no_response':
      return diag.last_error ? `No response (${diag.last_error})` : 'No response';
  }
}

function PollDiagnosticsBlock({ diag }: { diag: PollTimeoutDiagnostic }) {
  return (
    <div
      data-testid="step-poll-diagnostics"
      className="rounded-md border border-amber-500/40 bg-amber-500/5 p-3 space-y-1.5 text-xs"
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="font-semibold text-foreground">Poll Timeout Diagnostics</span>
        <Badge variant="outline" className="min-h-5 text-ui-10 font-mono">
          {diag.attempts}/{diag.max_attempts} attempts · {diag.elapsed_ms} ms ·{' '}
          {formatPollLimitLabel(diag)}
        </Badge>
      </div>
      <div className="grid grid-cols-1 md:grid-cols-2 gap-1.5 font-mono text-ui-11">
        <div>
          <span className="text-muted-foreground">Failed assertion: </span>
          <span className="text-rose-600 dark:text-rose-400 break-all">
            {diag.failed_assertion}
          </span>
        </div>
        <div>
          <span className="text-muted-foreground">
            Last observed{diag.target_path ? ` (${diag.target_path})` : ''}:{' '}
          </span>
          <span className="text-foreground break-all">{formatPollObservedSummary(diag)}</span>
        </div>
      </div>
    </div>
  );
}

function ContextDiffBlock({ diff }: { diff: Record<string, ContextChange> }) {
  const entries = Object.entries(diff || {});
  return (
    <div className="rounded-md border border-border bg-muted/30 p-3 space-y-1.5 text-xs">
      <div className="flex items-center gap-1.5 font-semibold text-foreground">
        <ContextDiffIcon className="size-3.5 text-primary" />
        <span>Context Changes</span>
      </div>
      {entries.length === 0 ? (
        <div className="text-muted-foreground">No context changes</div>
      ) : (
        <div className="space-y-1 font-mono">
          {entries.map(([key, delta]) => {
            if (delta.change === 'added') {
              return (
                <div key={key} className="text-emerald-600 dark:text-emerald-400 break-all">
                  + {key} = {delta.value}
                </div>
              );
            }
            if (delta.change === 'modified') {
              return (
                <div key={key} className="text-amber-600 dark:text-amber-400 break-all">
                  ~ {key}: {delta.before} -&gt; {delta.after}
                </div>
              );
            }
            return (
              <div key={key} className="text-rose-600 dark:text-rose-400 break-all">
                - {key} (was {delta.before})
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}

function StepCard({
  result,
  stepName,
  traceMode,
  showAllContexts,
}: {
  result: StepResult;
  stepName: string;
  traceMode: string;
  showAllContexts: boolean;
}) {
  const [localExpanded, setLocalExpanded] = React.useState(false);
  const showSnapshot = showAllContexts || localExpanded;

  const isFailed = typeof result.status === 'object' && result.status !== null && 'Failed' in result.status;
  const skipped = typeof result.status === 'object' && result.status && 'Skipped' in result.status ? result.status.Skipped : null;
  const failReason = isFailed ? (result.status as { Failed: string }).Failed : null;
  const reqLine = result.request
    ? [result.request.method, result.request.target].filter(Boolean).join(' ')
    : '';
  const ProtoIcon = result.request ? getProtocolIcon(result.request.protocol) : StepTelemetryIcon;

  return (
    <li className="relative pl-6 pb-6 last:pb-0">
      {/* Timeline marker */}
      <span
        className={cn(
          'absolute -left-[7px] top-1 size-3 rounded-full border-2 bg-background',
          skipped ? 'border-muted-foreground bg-muted' : isFailed ? 'border-rose-500 bg-rose-500' : 'border-emerald-500 bg-emerald-500',
        )}
      />

      <div className="rounded-lg border border-border bg-card/70 p-3.5 space-y-2.5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex flex-wrap items-center gap-1.5">
            <button
              type="button"
              onClick={() => setLocalExpanded((prev) => !prev)}
              className="inline-flex items-center gap-1 text-sm font-semibold hover:text-primary transition-colors cursor-pointer text-left"
            >
              {showSnapshot ? (
                <ChevronDown className="size-3.5 text-muted-foreground" />
              ) : (
                <ChevronRight className="size-3.5 text-muted-foreground" />
              )}
              <span>{stepName}</span>
            </button>
            {result.request && (
              <Badge variant="info">
                <ProtoIcon className="size-3" />
                {result.request.protocol}
              </Badge>
            )}
            {result.request && (
              <Badge variant={result.request.mocked ? 'warning' : 'secondary'}>
                {result.request.mocked && <MockStrategyIcon className="size-3" />}
                {result.request.mocked ? 'MOCK' : 'REAL'}
              </Badge>
            )}
            <Badge variant={skipped ? 'secondary' : isFailed ? 'destructive' : 'success'}>
              {skipped ? 'Skipped' : isFailed ? 'Failed' : 'Success'}
            </Badge>
            {isFailed && result.failure_class && (
              <Badge variant={result.failure_class === 'system' ? 'warning' : 'outline'}>
                {result.failure_class}
              </Badge>
            )}
            {isFailed && result.error_kind && (
              <Badge variant="secondary">{result.error_kind}</Badge>
            )}
            {result.retry_attempt > 1 && (
              <Badge variant="outline">Attempt #{result.retry_attempt}</Badge>
            )}
          </div>

          <div className="text-xs text-muted-foreground tabular-nums">
            {new Date(result.executed_at).toLocaleTimeString()} · {result.latency_ms} ms
            {result.response ? ` · HTTP ${result.response.status_code}` : ''}
          </div>
        </div>

        {skipped && <p className="text-sm text-muted-foreground">{skipped}</p>}
        {failReason && (
          <div className="rounded-md border border-rose-500/30 bg-rose-500/10 px-2.5 py-1.5 text-xs text-rose-600 dark:text-rose-300 font-mono break-words">
            Error: {failReason}
          </div>
        )}

        {result.poll_diagnostics && <PollDiagnosticsBlock diag={result.poll_diagnostics} />}

        {Array.isArray(result.validations) && result.validations.length > 0 && (
          <div className="rounded-md border border-border bg-muted/30 p-3 space-y-1 text-xs">
            <div className="flex items-center gap-1.5 font-semibold text-foreground">
              <StatusVerifyIcon className="size-3.5 text-emerald-500" />
              <span>Assertions</span>
            </div>
            {result.validations.map((v, idx) => (
              <div
                key={`${v.rule}-${idx}`}
                className={cn(
                  'flex items-center gap-1.5 font-mono',
                  v.passed
                    ? 'text-emerald-600 dark:text-emerald-400'
                    : 'text-rose-600 dark:text-rose-400',
                )}
              >
                {v.passed ? (
                  <CheckCircle2 className="size-3.5 shrink-0" />
                ) : (
                  <XCircle className="size-3.5 shrink-0" />
                )}
                <span className="break-all">{v.rule}</span>
              </div>
            ))}
          </div>
        )}

        <ContextDiffBlock diff={result.context_diff} />

        {result.request || result.response ? (
          <div className="grid grid-cols-1 xl:grid-cols-2 gap-2.5">
            {result.request && (
              <div className="rounded-md border border-border bg-muted/30 p-3 space-y-2 text-xs">
                <div className="flex items-center justify-between gap-2">
                  <span className="font-semibold">Request</span>
                  <code className="font-mono text-ui-11 text-sky-600 dark:text-sky-400 truncate">
                    {reqLine || result.request.protocol}
                  </code>
                </div>
                {result.request.headers && Object.keys(result.request.headers).length > 0 && (
                  <div>
                    <div className="text-ui-11 font-medium text-muted-foreground mb-1">
                      Request Headers
                    </div>
                    <pre className="rounded bg-background/80 p-2 font-mono text-code-11 overflow-x-auto max-h-40 border border-border">
                      {JSON.stringify(result.request.headers, null, 2)}
                    </pre>
                  </div>
                )}
                {result.request.body !== undefined && result.request.body !== null && (
                  <div>
                    <div className="text-ui-11 font-medium text-muted-foreground mb-1">
                      Request Body
                    </div>
                    <pre className="rounded bg-background/80 p-2 font-mono text-code-11 overflow-x-auto max-h-52 whitespace-pre-wrap break-words border border-border">
                      {formatJsonOrText(result.request.body)}
                    </pre>
                  </div>
                )}
              </div>
            )}

            {result.response && (
              <div className="rounded-md border border-border bg-muted/30 p-3 space-y-2 text-xs">
                <div className="flex items-center justify-between gap-2">
                  <span className="font-semibold">Response</span>
                  <Badge
                    variant={
                      result.response.status_code >= 200 && result.response.status_code < 400
                        ? 'success'
                        : 'destructive'
                    }
                  >
                    Status {result.response.status_code}
                  </Badge>
                </div>
                {result.response.headers && Object.keys(result.response.headers).length > 0 && (
                  <div>
                    <div className="text-ui-11 font-medium text-muted-foreground mb-1">
                      Response Headers
                    </div>
                    <pre className="rounded bg-background/80 p-2 font-mono text-code-11 overflow-x-auto max-h-40 border border-border">
                      {JSON.stringify(result.response.headers, null, 2)}
                    </pre>
                  </div>
                )}
                {result.response.body !== undefined && result.response.body !== null && (
                  <div>
                    <div className="text-ui-11 font-medium text-muted-foreground mb-1">
                      Response Body
                    </div>
                    <pre className="rounded bg-background/80 p-2 font-mono text-code-11 overflow-x-auto max-h-52 whitespace-pre-wrap break-words border border-border">
                      {formatJsonOrText(result.response.body)}
                    </pre>
                  </div>
                )}
              </div>
            )}
          </div>
        ) : (
          <div className="rounded-md border border-dashed border-border px-3 py-2 text-xs text-muted-foreground">
            Payload trace omitted by trace_mode ({traceMode})
          </div>
        )}

        {showSnapshot && (
          <div className="grid grid-cols-1 xl:grid-cols-2 gap-2.5 pt-1">
            <div className="rounded-md border border-border bg-muted/20 p-3 text-xs space-y-1">
              <div className="font-semibold">Full Context Before</div>
              <pre className="rounded bg-background/80 p-2 font-mono text-code-11 overflow-x-auto max-h-52 border border-border">
                {JSON.stringify(result.context_before || {}, null, 2)}
              </pre>
            </div>
            <div className="rounded-md border border-border bg-muted/20 p-3 text-xs space-y-1">
              <div className="font-semibold">Full Context After</div>
              <pre className="rounded bg-background/80 p-2 font-mono text-code-11 overflow-x-auto max-h-52 border border-border">
                {JSON.stringify(result.context_after || {}, null, 2)}
              </pre>
            </div>
          </div>
        )}
      </div>
    </li>
  );
}

export function StepTimeline({
  vuId,
  plan,
  results,
  loading,
  error,
}: StepTimelineProps) {
  const [showAllContexts, setShowAllContexts] = React.useState(false);

  const vuResults = React.useMemo(() => {
    const filtered = results.filter((r) => r.vu_id === vuId);
    return filtered.sort((a, b) => {
      const tDiff = new Date(a.executed_at).getTime() - new Date(b.executed_at).getTime();
      return tDiff !== 0 ? tDiff : a.retry_attempt - b.retry_attempt;
    });
  }, [results, vuId]);

  const cfg = plan?.config;
  const dataSources = plan?.data_sources ?? [];
  const initialVars = vuResults.length > 0 ? vuResults[0].context_before || {} : {};
  const hasInitialVars = Object.keys(initialVars).length > 0;

  return (
    <div id="timeline-container" className="space-y-4 pt-2">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h4 className="text-sm font-semibold">
          VU <span id="timeline-vuid">{vuId}</span> Timeline
        </h4>
        <label className="flex items-center gap-2 text-xs text-muted-foreground cursor-pointer select-none">
          <Switch
            id="show-context-flag"
            checked={showAllContexts}
            onCheckedChange={setShowAllContexts}
            aria-label="Show Full Context Snapshot"
          />
          <span>Show Full Context Snapshot</span>
        </label>
      </div>

      <div
        id="initial-inputs-panel"
        className="rounded-lg border border-border bg-muted/30 p-3.5 space-y-2.5 text-xs"
      >
        <div className="flex flex-wrap items-center gap-1.5">
          <VuContextIcon className="size-3.5 text-primary" />
          <span className="font-semibold mr-1">Initial Inputs &amp; Config:</span>
          <Badge variant="info">mock_strategy: {cfg?.mock_strategy ?? 'auto'}</Badge>
          <Badge variant="info">trace_mode: {cfg?.trace_mode ?? 'full'}</Badge>
          <Badge variant="info">vus: {cfg?.virtual_users ?? 1}</Badge>
          {cfg?.strict_variables !== undefined && (
            <Badge variant="outline">
              strict_variables: {String(cfg.strict_variables)}
            </Badge>
          )}
        </div>

        {dataSources.length > 0 && (
          <div>
            <div className="font-semibold mb-1">Data Sources</div>
            <pre className="rounded bg-background/80 p-2 font-mono text-code-11 overflow-x-auto max-h-40 border border-border">
              {JSON.stringify(dataSources, null, 2)}
            </pre>
          </div>
        )}

        {hasInitialVars ? (
          <div>
            <div className="font-semibold mb-1">Initial VU Variables</div>
            <pre className="rounded bg-background/80 p-2 font-mono text-code-11 overflow-x-auto max-h-48 border border-border">
              {JSON.stringify(initialVars, null, 2)}
            </pre>
          </div>
        ) : (
          dataSources.length === 0 && (
            <div className="text-muted-foreground">
              Initial VU context: empty (no data sources or seed variables)
            </div>
          )
        )}
      </div>

      {loading ? (
        <div className="rounded-lg border border-border p-4 text-xs text-muted-foreground">
          Loading VU step telemetry...
        </div>
      ) : error ? (
        <div className="rounded-lg border border-rose-500/40 bg-rose-500/10 p-4 text-xs text-rose-600 dark:text-rose-300">
          Failed to load telemetry: {error}
        </div>
      ) : vuResults.length === 0 ? (
        <div className="rounded-lg border border-dashed border-border p-4 text-xs text-muted-foreground">
          No steps executed yet for VU {vuId}.
        </div>
      ) : (
        <ul id="timeline-list" className="ml-2 border-l-2 border-border list-none p-0">
          {vuResults.map((result, idx) => {
            const stepName =
              result.step_name ||
              plan?.tasks?.find((t) => t.task_id === result.task_id)?.step_name ||
              result.task_id;
            return (
              <StepCard
                key={`${result.task_id}-${result.retry_attempt}-${result.executed_at}-${idx}`}
                result={result}
                stepName={stepName}
                traceMode={cfg?.trace_mode ?? 'off'}
                showAllContexts={showAllContexts}
              />
            );
          })}
        </ul>
      )}
    </div>
  );
}
