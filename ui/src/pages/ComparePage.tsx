import * as React from 'react';
import {
  AlertTriangle,
  Bot,
  CheckCircle2,
  Download,
  GitCompare,
  Loader2,
  Settings2,
  Sparkles,
  XCircle,
} from 'lucide-react';
import {
  compareResults,
  fetchAiProviderSettings,
  fetchSuiteRuns,
  fetchTestCases,
  testAiProviderSettings,
  updateAiProviderSettings,
} from '@/api/client';
import type {
  AiProviderMode,
  AiProviderSettingsView,
  AiProviderTestResult,
  CompareRequestPayload,
  ComparisonKind,
  MetricClassification,
  MetricDelta,
  RunComparisonReport,
  RunDetail,
  SuiteRunRecord,
  TestCaseRecord,
} from '@/api/types';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Switch } from '@/components/ui/switch';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { cn } from '@/lib/utils';

export interface ComparePreset {
  kind: ComparisonKind;
  leftId: string;
  rightId: string;
  leftVersion?: number;
  rightVersion?: number;
  autoRun?: boolean;
}

interface ComparePageProps {
  runs: RunDetail[];
  preset?: ComparePreset | null;
}

const DEFAULT_LOCAL_URL = 'http://127.0.0.1:11434/v1/chat/completions';
const DEFAULT_LOCAL_MODEL = 'llama3.2:3b';
const DEFAULT_EXTERNAL_URL = 'https://api.openai.com/v1/chat/completions';
const DEFAULT_EXTERNAL_MODEL = 'gpt-4o-mini';

function classificationBadgeVariant(
  cls: MetricClassification | string,
): 'success' | 'destructive' | 'secondary' | 'outline' | 'warning' {
  switch (cls) {
    case 'improved':
      return 'success';
    case 'regressed':
      return 'destructive';
    case 'mixed':
      return 'warning';
    case 'unchanged':
      return 'secondary';
    default:
      return 'outline';
  }
}

function formatMetricVal(val: number | null | undefined, unit?: string | null): string {
  if (val === null || val === undefined || Number.isNaN(val)) return '—';
  if (unit === 'ratio') return `${(val * 100).toFixed(2)}%`;
  if (unit === 'ms' || unit === 'steps' || unit === 'count' || unit === 'bytes') {
    return Number.isInteger(val) ? val.toLocaleString() : val.toFixed(1);
  }
  return val.toFixed(2);
}

function renderReportMarkdown(report: RunComparisonReport): string {
  const lines: string[] = [
    `# Evento Comparison Report (${report.kind} — Verdict: \`${report.overall_verdict}\`)`,
    '',
    `- **Left:** ${report.left.label} (\`${report.left.state}\`)`,
    `- **Right:** ${report.right.label} (\`${report.right.state}\`)`,
    '',
    '## AI & Diagnostic Narrative',
    '',
    report.ai_summary.narrative,
    '',
    '## Key Metrics',
    '',
    '| Metric | Left | Right | Change | Status |',
    '| --- | ---: | ---: | ---: | --- |',
  ];
  for (const m of [
    ...report.headline_metrics,
    ...report.latency_metrics,
    ...report.resource_metrics,
  ]) {
    const lv = formatMetricVal(m.left, m.unit);
    const rv = formatMetricVal(m.right, m.unit);
    const pc =
      m.percent_change !== null && m.percent_change !== undefined
        ? `${m.percent_change >= 0 ? '+' : ''}${m.percent_change.toFixed(1)}%`
        : '—';
    lines.push(`| ${m.label} | ${lv} | ${rv} | ${pc} | ${m.classification} |`);
  }
  if (report.inferences.length > 0) {
    lines.push('', '## Bottleneck Inferences', '');
    for (const inf of report.inferences) {
      lines.push(`- **[${inf.severity}] ${inf.title}:** ${inf.detail}`);
    }
  }
  return lines.join('\n');
}

function downloadFile(filename: string, content: string, mime: string) {
  const blob = new Blob([content], { type: mime });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
  URL.revokeObjectURL(url);
}

export function ComparePage({ runs, preset = null }: ComparePageProps) {
  const [kind, setKind] = React.useState<ComparisonKind>(preset?.kind ?? 'run');
  const [leftId, setLeftId] = React.useState<string>(preset?.leftId ?? '');
  const [rightId, setRightId] = React.useState<string>(preset?.rightId ?? '');
  const [leftVersion, setLeftVersion] = React.useState<string>(
    preset?.leftVersion ? String(preset.leftVersion) : '',
  );
  const [rightVersion, setRightVersion] = React.useState<string>(
    preset?.rightVersion ? String(preset.rightVersion) : '',
  );
  const [includeAi, setIncludeAi] = React.useState(true);

  const [testCases, setTestCases] = React.useState<TestCaseRecord[]>([]);
  const [suiteRuns, setSuiteRuns] = React.useState<SuiteRunRecord[]>([]);

  const [comparing, setComparing] = React.useState(false);
  const [compareError, setCompareError] = React.useState<string | null>(null);
  const [report, setReport] = React.useState<RunComparisonReport | null>(null);

  // AI provider configuration panel state
  const [aiPanelOpen, setAiPanelOpen] = React.useState(false);
  const [aiSettings, setAiSettings] = React.useState<AiProviderSettingsView | null>(null);
  const [aiMode, setAiMode] = React.useState<AiProviderMode>('disabled');
  const [aiEndpoint, setAiEndpoint] = React.useState(DEFAULT_LOCAL_URL);
  const [aiModel, setAiModel] = React.useState(DEFAULT_LOCAL_MODEL);
  const [aiApiKey, setAiApiKey] = React.useState('');
  const [aiClearKey, setAiClearKey] = React.useState(false);
  const [aiTimeoutMs, setAiTimeoutMs] = React.useState('15000');
  const [aiSaving, setAiSaving] = React.useState(false);
  const [aiTesting, setAiTesting] = React.useState(false);
  const [aiSaveMsg, setAiSaveMsg] = React.useState<string | null>(null);
  const [aiSaveError, setAiSaveError] = React.useState<string | null>(null);
  const [aiTestResult, setAiTestResult] = React.useState<AiProviderTestResult | null>(null);

  React.useEffect(() => {
    const controller = new AbortController();
    void fetchTestCases({}, controller.signal)
      .then((res) => {
        if (!controller.signal.aborted) setTestCases(res);
      })
      .catch(() => {});
    void fetchSuiteRuns(undefined, controller.signal)
      .then((res) => {
        if (!controller.signal.aborted) setSuiteRuns(res);
      })
      .catch(() => {});
    void fetchAiProviderSettings(controller.signal)
      .then((res) => {
        if (!controller.signal.aborted) {
          setAiSettings(res);
          setAiMode(res.mode);
          setAiEndpoint(res.endpoint || DEFAULT_LOCAL_URL);
          setAiModel(res.model || DEFAULT_LOCAL_MODEL);
          setAiTimeoutMs(String(res.timeout_ms));
        }
      })
      .catch(() => {});
    return () => controller.abort();
  }, []);

  const executeCompare = React.useCallback(
    async (req: CompareRequestPayload) => {
      setComparing(true);
      setCompareError(null);
      try {
        const res = await compareResults(req);
        setReport(res);
      } catch (err) {
        setCompareError(err instanceof Error ? err.message : 'Comparison failed');
      } finally {
        setComparing(false);
      }
    },
    [],
  );

  React.useEffect(() => {
    if (!preset) return;
    setKind(preset.kind);
    setLeftId(preset.leftId);
    setRightId(preset.rightId);
    setLeftVersion(preset.leftVersion ? String(preset.leftVersion) : '');
    setRightVersion(preset.rightVersion ? String(preset.rightVersion) : '');
    if (preset.autoRun && preset.leftId && preset.rightId) {
      void executeCompare({
        kind: preset.kind,
        left_id: preset.leftId,
        right_id: preset.rightId,
        left_version: preset.leftVersion,
        right_version: preset.rightVersion,
        include_ai_summary: includeAi,
      });
    }
  }, [preset, executeCompare, includeAi]);

  const handleKindChange = (nextKind: ComparisonKind) => {
    setKind(nextKind);
    setReport(null);
    setCompareError(null);
    setLeftVersion('');
    setRightVersion('');
    if (nextKind === 'run') {
      setLeftId(runs[1]?.run_id ?? runs[0]?.run_id ?? '');
      setRightId(runs[0]?.run_id ?? '');
    } else if (nextKind === 'test_case') {
      setLeftId(testCases[0]?.id ?? '');
      setRightId(testCases[1]?.id ?? testCases[0]?.id ?? '');
    } else {
      setLeftId(suiteRuns[1]?.suite_run_id ?? suiteRuns[0]?.suite_run_id ?? '');
      setRightId(suiteRuns[0]?.suite_run_id ?? '');
    }
  };

  const handleSubmitCompare = (e: React.FormEvent) => {
    e.preventDefault();
    const lv = leftVersion.trim() ? Number(leftVersion.trim()) : undefined;
    const rv = rightVersion.trim() ? Number(rightVersion.trim()) : undefined;
    void executeCompare({
      kind,
      left_id: leftId.trim(),
      right_id: rightId.trim(),
      left_version: Number.isInteger(lv) ? lv : undefined,
      right_version: Number.isInteger(rv) ? rv : undefined,
      include_ai_summary: includeAi,
    });
  };

  const handleAiModeChange = (nextMode: AiProviderMode) => {
    setAiMode(nextMode);
    setAiTestResult(null);
    setAiSaveMsg(null);
    setAiSaveError(null);
    if (nextMode === 'local') {
      if (!aiEndpoint.trim() || aiEndpoint === DEFAULT_EXTERNAL_URL) {
        setAiEndpoint(DEFAULT_LOCAL_URL);
      }
      if (!aiModel.trim() || aiModel === DEFAULT_EXTERNAL_MODEL) {
        setAiModel(DEFAULT_LOCAL_MODEL);
      }
    } else if (nextMode === 'external') {
      if (!aiEndpoint.trim() || aiEndpoint === DEFAULT_LOCAL_URL) {
        setAiEndpoint(DEFAULT_EXTERNAL_URL);
      }
      if (!aiModel.trim() || aiModel === DEFAULT_LOCAL_MODEL) {
        setAiModel(DEFAULT_EXTERNAL_MODEL);
      }
    }
  };

  const buildAiPayload = () => ({
    mode: aiMode,
    endpoint: aiEndpoint.trim(),
    model: aiModel.trim(),
    api_key: aiApiKey.trim() || undefined,
    clear_api_key: aiClearKey,
    timeout_ms: Number(aiTimeoutMs) || 15000,
  });

  const handleSaveAiSettings = async (e: React.FormEvent) => {
    e.preventDefault();
    setAiSaving(true);
    setAiSaveMsg(null);
    setAiSaveError(null);
    try {
      const saved = await updateAiProviderSettings(buildAiPayload());
      setAiSettings(saved);
      setAiApiKey('');
      setAiClearKey(false);
      setAiSaveMsg(`Saved ${saved.mode} provider configuration (${saved.model || 'none'}).`);
    } catch (err) {
      setAiSaveError(err instanceof Error ? err.message : 'Failed to save AI settings');
    } finally {
      setAiSaving(false);
    }
  };

  const handleTestAiSettings = async () => {
    setAiTesting(true);
    setAiTestResult(null);
    setAiSaveError(null);
    try {
      const res = await testAiProviderSettings(buildAiPayload());
      setAiTestResult(res);
    } catch (err) {
      setAiSaveError(err instanceof Error ? err.message : 'Connection test failed');
    } finally {
      setAiTesting(false);
    }
  };

  const renderMetricGrid = (title: string, items: MetricDelta[]) => (
    <div className="space-y-2">
      <h3 className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">
        {title}
      </h3>
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-3">
        {items.map((m) => (
          <Card key={m.key} className="bg-muted/20">
            <CardContent className="p-3.5 space-y-1.5">
              <div className="flex items-center justify-between gap-2">
                <span className="text-xs font-medium text-muted-foreground">{m.label}</span>
                <Badge variant={classificationBadgeVariant(m.classification)} className="text-[10px]">
                  {m.percent_change !== null && m.percent_change !== undefined
                    ? `${m.percent_change >= 0 ? '+' : ''}${m.percent_change.toFixed(1)}%`
                    : m.classification}
                </Badge>
              </div>
              <div className="flex items-baseline justify-between gap-2 text-sm font-bold tabular-nums">
                <span>
                  {formatMetricVal(m.left, m.unit)}
                  {m.unit && m.unit !== 'ratio' ? ` ${m.unit}` : ''}
                  {' -> '}
                  {formatMetricVal(m.right, m.unit)}
                  {m.unit && m.unit !== 'ratio' ? ` ${m.unit}` : ''}
                </span>
              </div>
            </CardContent>
          </Card>
        ))}
      </div>
    </div>
  );

  return (
    <div id="compare-page" className="space-y-5">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h2 className="text-lg font-semibold flex items-center gap-2">
            <GitCompare className="size-5 text-primary" />
            Compare Runs, Test Cases &amp; Suites
          </h2>
          <p className="text-xs text-muted-foreground">
            Compare latency percentiles, throughput, resources, config diffs, business rules, and AI bottleneck inferences.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <Badge variant="outline" className="gap-1.5 text-xs">
            <Bot className="size-3.5 text-primary" />
            {aiSettings?.mode === 'local'
              ? `Local LLM: ${aiSettings.model}`
              : aiSettings?.mode === 'external'
                ? `External LLM: ${aiSettings.model}`
                : 'Deterministic Only'}
          </Badge>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => setAiPanelOpen((v) => !v)}
          >
            <Settings2 className="size-3.5" />
            AI Provider Settings
          </Button>
        </div>
      </div>

      {aiPanelOpen && (
        <Card id="ai-provider-settings-panel" className="border-primary/30">
          <CardHeader>
            <CardTitle className="text-base flex items-center gap-2">
              <Sparkles className="size-4 text-primary" />
              LLM Inference Provider Configuration
            </CardTitle>
            <CardDescription>
              Configure a local small LLM (Ollama, llama.cpp, LM Studio) or an external OpenAI-compatible API. Only redacted aggregate metrics are sent; deterministic diagnostics always remain active.
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-4">
            <form onSubmit={(e) => void handleSaveAiSettings(e)} className="space-y-4">
              <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
                <div className="space-y-1.5">
                  <label htmlFor="ai-mode-select" className="text-xs font-medium text-muted-foreground">
                    Provider Mode
                  </label>
                  <Select value={aiMode} onValueChange={(v) => handleAiModeChange(v as AiProviderMode)}>
                    <SelectTrigger id="ai-mode-select" aria-label="AI Provider Mode">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="disabled">Disabled (Deterministic Only)</SelectItem>
                      <SelectItem value="local">Local Small LLM (Ollama / llama.cpp)</SelectItem>
                      <SelectItem value="external">External LLM API (OpenAI-Compatible)</SelectItem>
                    </SelectContent>
                  </Select>
                </div>

                <div className="space-y-1.5">
                  <label htmlFor="ai-endpoint-input" className="text-xs font-medium text-muted-foreground">
                    Endpoint URL
                  </label>
                  <Input
                    id="ai-endpoint-input"
                    value={aiEndpoint}
                    onChange={(e) => setAiEndpoint(e.target.value)}
                    placeholder={aiMode === 'external' ? DEFAULT_EXTERNAL_URL : DEFAULT_LOCAL_URL}
                    disabled={aiMode === 'disabled'}
                  />
                </div>

                <div className="space-y-1.5">
                  <label htmlFor="ai-model-input" className="text-xs font-medium text-muted-foreground">
                    Model Name
                  </label>
                  <Input
                    id="ai-model-input"
                    value={aiModel}
                    onChange={(e) => setAiModel(e.target.value)}
                    placeholder={aiMode === 'external' ? DEFAULT_EXTERNAL_MODEL : DEFAULT_LOCAL_MODEL}
                    disabled={aiMode === 'disabled'}
                  />
                </div>
              </div>

              <div className="grid grid-cols-1 sm:grid-cols-3 gap-3 items-end">
                <div className="space-y-1.5">
                  <label htmlFor="ai-apikey-input" className="text-xs font-medium text-muted-foreground">
                    API Key {aiMode === 'local' ? '(optional for local LLM)' : '(encrypted at rest)'}
                  </label>
                  <Input
                    id="ai-apikey-input"
                    type="password"
                    value={aiApiKey}
                    onChange={(e) => setAiApiKey(e.target.value)}
                    placeholder={aiSettings?.has_api_key ? 'Stored encrypted (leave blank to keep)' : 'Enter API key'}
                    disabled={aiMode === 'disabled'}
                  />
                </div>

                <div className="space-y-1.5">
                  <label htmlFor="ai-timeout-input" className="text-xs font-medium text-muted-foreground">
                    Timeout (ms)
                  </label>
                  <Input
                    id="ai-timeout-input"
                    type="number"
                    min={500}
                    max={120000}
                    value={aiTimeoutMs}
                    onChange={(e) => setAiTimeoutMs(e.target.value)}
                    disabled={aiMode === 'disabled'}
                  />
                </div>

                <div className="flex flex-wrap items-center gap-2 justify-end">
                  {aiSettings?.has_api_key && (
                    <label className="inline-flex items-center gap-1.5 text-xs text-muted-foreground mr-2">
                      <input
                        type="checkbox"
                        checked={aiClearKey}
                        onChange={(e) => setAiClearKey(e.target.checked)}
                      />
                      Clear stored key
                    </label>
                  )}
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    disabled={aiTesting || aiSaving || aiMode === 'disabled'}
                    onClick={() => void handleTestAiSettings()}
                  >
                    {aiTesting ? <Loader2 className="size-3.5 animate-spin" /> : null}
                    Test Connection
                  </Button>
                  <Button type="submit" size="sm" disabled={aiSaving}>
                    {aiSaving ? 'Saving...' : 'Save AI Settings'}
                  </Button>
                </div>
              </div>
            </form>

            {aiSaveError && (
              <Alert variant="destructive">
                <AlertTriangle className="size-4" />
                <AlertDescription className="text-xs font-mono">{aiSaveError}</AlertDescription>
              </Alert>
            )}
            {aiSaveMsg && (
              <Alert variant="default">
                <CheckCircle2 className="size-4 text-emerald-500" />
                <AlertDescription className="text-xs">{aiSaveMsg}</AlertDescription>
              </Alert>
            )}
            {aiTestResult && (
              <Alert variant={aiTestResult.ok ? 'default' : 'warning'}>
                {aiTestResult.ok ? (
                  <CheckCircle2 className="size-4 text-emerald-500" />
                ) : (
                  <XCircle className="size-4 text-rose-500" />
                )}
                <AlertTitle className="text-xs">
                  {aiTestResult.ok
                    ? `Connected to ${aiTestResult.model} in ${aiTestResult.latency_ms}ms`
                    : 'AI Provider Connection Failed'}
                </AlertTitle>
                <AlertDescription className="text-xs font-mono">
                  {aiTestResult.ok ? aiTestResult.reply_preview : aiTestResult.error}
                </AlertDescription>
              </Alert>
            )}
          </CardContent>
        </Card>
      )}

      <Card>
        <CardContent className="pt-4">
          <form onSubmit={handleSubmitCompare} className="space-y-4">
            <div className="grid grid-cols-1 md:grid-cols-12 gap-3 items-end">
              <div className="md:col-span-2 space-y-1.5">
                <label className="text-xs font-medium text-muted-foreground">Target Kind</label>
                <Select value={kind} onValueChange={(v) => handleKindChange(v as ComparisonKind)}>
                  <SelectTrigger aria-label="Comparison kind">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="run">Runs</SelectItem>
                    <SelectItem value="test_case">Test Cases</SelectItem>
                    <SelectItem value="suite">Suite Runs</SelectItem>
                  </SelectContent>
                </Select>
              </div>

              <div className={cn('space-y-1.5', kind === 'test_case' ? 'md:col-span-3' : 'md:col-span-4')}>
                <label className="text-xs font-medium text-muted-foreground">Left (Baseline)</label>
                {kind === 'run' ? (
                  <Select value={leftId} onValueChange={setLeftId}>
                    <SelectTrigger aria-label="Left target">
                      <SelectValue placeholder="Select baseline run" />
                    </SelectTrigger>
                    <SelectContent>
                      {runs.map((r) => (
                        <SelectItem key={r.run_id} value={r.run_id}>
                          {(r.plan?.namespace ?? 'run')} · {r.run_id.substring(0, 8)}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                ) : kind === 'test_case' ? (
                  <Select value={leftId} onValueChange={setLeftId}>
                    <SelectTrigger aria-label="Left target">
                      <SelectValue placeholder="Select left test case" />
                    </SelectTrigger>
                    <SelectContent>
                      {testCases.map((tc) => (
                        <SelectItem key={tc.id} value={tc.id}>
                          {tc.name} ({tc.namespace})
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                ) : (
                  <Select value={leftId} onValueChange={setLeftId}>
                    <SelectTrigger aria-label="Left target">
                      <SelectValue placeholder="Select baseline suite run" />
                    </SelectTrigger>
                    <SelectContent>
                      {suiteRuns.map((sr) => (
                        <SelectItem key={sr.suite_run_id} value={sr.suite_run_id}>
                          {sr.suite_name} · {sr.suite_run_id.substring(0, 8)} ({sr.state})
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                )}
              </div>

              {kind === 'test_case' && (
                <div className="md:col-span-1 space-y-1.5">
                  <label className="text-xs font-medium text-muted-foreground">Left Ver</label>
                  <Input
                    type="number"
                    min={1}
                    placeholder="latest"
                    value={leftVersion}
                    onChange={(e) => setLeftVersion(e.target.value)}
                  />
                </div>
              )}

              <div className={cn('space-y-1.5', kind === 'test_case' ? 'md:col-span-3' : 'md:col-span-4')}>
                <label className="text-xs font-medium text-muted-foreground">Right (Candidate)</label>
                {kind === 'run' ? (
                  <Select value={rightId} onValueChange={setRightId}>
                    <SelectTrigger aria-label="Right target">
                      <SelectValue placeholder="Select candidate run" />
                    </SelectTrigger>
                    <SelectContent>
                      {runs.map((r) => (
                        <SelectItem key={r.run_id} value={r.run_id}>
                          {(r.plan?.namespace ?? 'run')} · {r.run_id.substring(0, 8)}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                ) : kind === 'test_case' ? (
                  <Select value={rightId} onValueChange={setRightId}>
                    <SelectTrigger aria-label="Right target">
                      <SelectValue placeholder="Select right test case" />
                    </SelectTrigger>
                    <SelectContent>
                      {testCases.map((tc) => (
                        <SelectItem key={tc.id} value={tc.id}>
                          {tc.name} ({tc.namespace})
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                ) : (
                  <Select value={rightId} onValueChange={setRightId}>
                    <SelectTrigger aria-label="Right target">
                      <SelectValue placeholder="Select candidate suite run" />
                    </SelectTrigger>
                    <SelectContent>
                      {suiteRuns.map((sr) => (
                        <SelectItem key={sr.suite_run_id} value={sr.suite_run_id}>
                          {sr.suite_name} · {sr.suite_run_id.substring(0, 8)} ({sr.state})
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                )}
              </div>

              {kind === 'test_case' && (
                <div className="md:col-span-1 space-y-1.5">
                  <label className="text-xs font-medium text-muted-foreground">Right Ver</label>
                  <Input
                    type="number"
                    min={1}
                    placeholder="latest"
                    value={rightVersion}
                    onChange={(e) => setRightVersion(e.target.value)}
                  />
                </div>
              )}

              <div className="md:col-span-2 flex items-center justify-end gap-2">
                <label className="inline-flex items-center gap-1.5 text-xs text-muted-foreground">
                  <Switch checked={includeAi} onCheckedChange={setIncludeAi} />
                  AI
                </label>
                <Button type="submit" disabled={comparing || !leftId || !rightId}>
                  {comparing ? <Loader2 className="size-3.5 animate-spin" /> : null}
                  Compare
                </Button>
              </div>
            </div>
          </form>
        </CardContent>
      </Card>

      {compareError && (
        <Alert id="compare-error-alert" variant="destructive">
          <AlertTriangle className="size-4" />
          <AlertTitle>Comparison Error</AlertTitle>
          <AlertDescription className="text-xs font-mono">{compareError}</AlertDescription>
        </Alert>
      )}

      {report && (
        <div id="compare-report" className="space-y-5">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="flex flex-wrap items-center gap-2">
              <span className="text-sm font-semibold">
                {report.left.label} vs {report.right.label}
              </span>
              <Badge
                id="compare-verdict-badge"
                variant={classificationBadgeVariant(report.overall_verdict)}
                className="uppercase"
              >
                {report.overall_verdict}
              </Badge>
            </div>
            <div className="flex items-center gap-2">
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={() =>
                  downloadFile(
                    `compare-${report.kind}.json`,
                    JSON.stringify(report, null, 2),
                    'application/json',
                  )
                }
              >
                <Download className="size-3.5" />
                Export JSON
              </Button>
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={() =>
                  downloadFile(
                    `compare-${report.kind}.md`,
                    renderReportMarkdown(report),
                    'text/markdown',
                  )
                }
              >
                <Download className="size-3.5" />
                Export Markdown
              </Button>
            </div>
          </div>

          {report.warnings.length > 0 && (
            <Alert variant="warning">
              <AlertTriangle className="size-4" />
              <AlertDescription className="text-xs">
                {report.warnings.join(' ')}
              </AlertDescription>
            </Alert>
          )}

          <Card id="compare-inferences-panel">
            <CardHeader className="pb-3">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <CardTitle className="text-base flex items-center gap-2">
                  <Sparkles className="size-4 text-primary" />
                  AI Summary &amp; Bottleneck Inferences
                </CardTitle>
                <Badge variant="outline" className="text-[11px] font-mono">
                  {report.ai_summary.status}
                  {report.ai_summary.model ? ` · ${report.ai_summary.model}` : ''}
                </Badge>
              </div>
            </CardHeader>
            <CardContent className="space-y-3">
              <p id="compare-ai-narrative" className="text-sm leading-relaxed">
                {report.ai_summary.narrative}
              </p>
              {report.ai_summary.fallback_reason && (
                <Alert variant="warning">
                  <AlertTriangle className="size-4" />
                  <AlertDescription className="text-xs font-mono">
                    LLM fallback active: {report.ai_summary.fallback_reason}
                  </AlertDescription>
                </Alert>
              )}
              <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
                {report.inferences.map((inf, idx) => (
                  <div
                    key={`${inf.category}-${idx}`}
                    className="rounded-md border border-border bg-muted/20 p-3 space-y-1"
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span className="text-xs font-semibold">{inf.title}</span>
                      <Badge
                        variant={
                          inf.severity === 'critical'
                            ? 'destructive'
                            : inf.severity === 'warning'
                              ? 'warning'
                              : inf.severity === 'positive'
                                ? 'success'
                                : 'secondary'
                        }
                        className="text-[10px]"
                      >
                        {inf.severity}
                      </Badge>
                    </div>
                    <p className="text-xs text-muted-foreground">{inf.detail}</p>
                  </div>
                ))}
              </div>
            </CardContent>
          </Card>

          {renderMetricGrid('Throughput & Reliability', report.headline_metrics)}
          {renderMetricGrid('Latency Percentiles', report.latency_metrics)}
          {renderMetricGrid('Host Resource Utilization', report.resource_metrics)}

          {report.config_diffs.length > 0 && (
            <Card>
              <CardHeader>
                <CardTitle className="text-base">Plan &amp; Config Diffs</CardTitle>
              </CardHeader>
              <CardContent className="p-0">
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Field</TableHead>
                      <TableHead>Left</TableHead>
                      <TableHead>Right</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {report.config_diffs.map((d) => (
                      <TableRow key={d.field}>
                        <TableCell className="font-mono text-xs">{d.field}</TableCell>
                        <TableCell className="font-mono text-xs text-muted-foreground">
                          {d.left ?? '—'}
                        </TableCell>
                        <TableCell className="font-mono text-xs">{d.right ?? '—'}</TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              </CardContent>
            </Card>
          )}

          {(report.custom_metrics.length > 0 || report.business_rules.length > 0) && (
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
              {report.custom_metrics.length > 0 && (
                <Card>
                  <CardHeader>
                    <CardTitle className="text-base">Custom Metrics Diff</CardTitle>
                  </CardHeader>
                  <CardContent className="p-0">
                    <Table>
                      <TableHeader>
                        <TableRow>
                          <TableHead>Metric</TableHead>
                          <TableHead>Left</TableHead>
                          <TableHead>Right</TableHead>
                          <TableHead>Status</TableHead>
                        </TableRow>
                      </TableHeader>
                      <TableBody>
                        {report.custom_metrics.map((cm) => (
                          <TableRow key={cm.name}>
                            <TableCell className="font-mono text-xs">{cm.name}</TableCell>
                            <TableCell className="text-xs tabular-nums">
                              {formatMetricVal(cm.left_value, cm.is_boolean ? 'ratio' : null)}
                            </TableCell>
                            <TableCell className="text-xs tabular-nums">
                              {formatMetricVal(cm.right_value, cm.is_boolean ? 'ratio' : null)}
                            </TableCell>
                            <TableCell>
                              <Badge variant={classificationBadgeVariant(cm.classification)}>
                                {cm.classification}
                              </Badge>
                            </TableCell>
                          </TableRow>
                        ))}
                      </TableBody>
                    </Table>
                  </CardContent>
                </Card>
              )}

              {report.business_rules.length > 0 && (
                <Card>
                  <CardHeader>
                    <CardTitle className="text-base">Business Rules Diff</CardTitle>
                  </CardHeader>
                  <CardContent className="p-0">
                    <Table>
                      <TableHeader>
                        <TableRow>
                          <TableHead>Rule</TableHead>
                          <TableHead>Left</TableHead>
                          <TableHead>Right</TableHead>
                          <TableHead>Status</TableHead>
                        </TableRow>
                      </TableHeader>
                      <TableBody>
                        {report.business_rules.map((br) => (
                          <TableRow key={br.name}>
                            <TableCell className="font-mono text-xs">{br.name}</TableCell>
                            <TableCell className="text-xs">
                              {br.left_passed === undefined || br.left_passed === null
                                ? '—'
                                : br.left_passed
                                  ? 'PASS'
                                  : 'FAIL'}
                            </TableCell>
                            <TableCell className="text-xs">
                              {br.right_passed === undefined || br.right_passed === null
                                ? '—'
                                : br.right_passed
                                  ? 'PASS'
                                  : 'FAIL'}
                            </TableCell>
                            <TableCell>
                              <Badge variant={classificationBadgeVariant(br.classification)}>
                                {br.classification}
                              </Badge>
                            </TableCell>
                          </TableRow>
                        ))}
                      </TableBody>
                    </Table>
                  </CardContent>
                </Card>
              )}
            </div>
          )}

          {report.suite_members && report.suite_members.length > 0 && (
            <Card>
              <CardHeader>
                <CardTitle className="text-base">Suite Member Breakdown</CardTitle>
              </CardHeader>
              <CardContent className="p-0">
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Namespace</TableHead>
                      <TableHead>Left State</TableHead>
                      <TableHead>Right State</TableHead>
                      <TableHead>p95 (ms)</TableHead>
                      <TableHead>Status</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {report.suite_members.map((m) => (
                      <TableRow key={m.test_case_id}>
                        <TableCell className="font-mono text-xs">{m.namespace}</TableCell>
                        <TableCell className="text-xs">{m.left_state ?? '—'}</TableCell>
                        <TableCell className="text-xs">{m.right_state ?? '—'}</TableCell>
                        <TableCell className="text-xs tabular-nums">
                          {m.left_p95_ms ?? '—'} -&gt; {m.right_p95_ms ?? '—'}
                        </TableCell>
                        <TableCell>
                          <Badge
                            variant={classificationBadgeVariant(m.status)}
                            className="text-[10px]"
                          >
                            {m.status}
                          </Badge>
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              </CardContent>
            </Card>
          )}
        </div>
      )}
    </div>
  );
}
