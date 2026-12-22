import { TestCaseParametersDialog } from '@/components/TestCaseParametersDialog';
import { collectParameters, requestParameters, type ParameterRow } from '@/lib/requestParameters';
import { isText, oneOf, usePreference } from '@/lib/preferences';
import * as React from 'react';
import {
  AlertTriangle,
  CalendarClock,
  CheckCircle2,
  Clock,
  GitCompare,
  History,
  Layers,
  Pencil,
  Play,
  Plus,
  Search,
  Trash2,
  XCircle,
} from 'lucide-react';
import {
  ApiError,
  createSchedule,
  createSuite,
  createTestCase,
  deleteSchedule,
  deleteSuite,
  deleteTestCase,
  fetchScheduleHistory,
  fetchSchedules,
  fetchSuiteRuns,
  fetchSuites,
  fetchTestCaseVersions,
  fetchTestCases,
  runSuite,
  runTestCase,
  toggleSchedule,
  updateSchedule,
  updateTestCase,
} from '@/api/client';
import type {
  ScheduleExecutionRecord,
  ScheduleRecord,
  SuiteRecord,
  SuiteRunRecord,
  TestCaseRecord,
  TestCaseStatus,
  TestCaseVersion,
} from '@/api/types';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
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
import { Switch } from '@/components/ui/switch';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { formatRelativeTime, formatTimestamp } from '@/lib/format';

interface TestCasesPageProps {
  onInspectRun: (runId: string) => void;
  onOpenCompare?: (preset: {
    kind: 'run' | 'test_case' | 'suite';
    leftId: string;
    rightId: string;
    leftVersion?: number;
    rightVersion?: number;
    autoRun?: boolean;
  }) => void;
  refreshSignal?: number;
}

const DEFAULT_YAML = `test: shop.smoke.health
description: Smoke check
config:
  mock_strategy: required
scenario:
  - name: health_check
    protocol: http
    endpoint: https://api.example.test/health
    mock:
      response:
        status: 200
        body:
          ok: true
    validate:
      - response.status == 200
`;

function parseTagList(raw: string): string[] {
  return raw
    .split(',')
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
}

function tcStatusVariant(
  status: TestCaseStatus,
): 'success' | 'warning' | 'secondary' {
  if (status === 'active') return 'success';
  if (status === 'draft') return 'warning';
  return 'secondary';
}

function runStateVariant(
  state?: string | null,
): 'success' | 'destructive' | 'warning' | 'secondary' {
  if (!state) return 'secondary';
  const s = state.toLowerCase();
  if (s === 'completed' || s === 'passed') return 'success';
  if (s === 'failed') return 'destructive';
  if (s === 'running' || s === 'pending' || s === 'submitted') return 'warning';
  return 'secondary';
}

export function TestCasesPage({ onInspectRun, onOpenCompare, refreshSignal }: TestCasesPageProps) {
  const [subTab, setSubTab] = usePreference('atlasuri-testcases-tab', 'cases', oneOf('cases', 'suites', 'schedules'));
  const [cases, setCases] = React.useState<TestCaseRecord[]>([]);
  const [suites, setSuites] = React.useState<SuiteRecord[]>([]);
  const [suiteRuns, setSuiteRuns] = React.useState<SuiteRunRecord[]>([]);
  const [schedules, setSchedules] = React.useState<ScheduleRecord[]>([]);
  const [error, setError] = React.useState<string | null>(null);
  const [actionMsg, setActionMsg] = React.useState<string | null>(null);

  // Filters
  const [searchFilter, setSearchFilter] = usePreference('atlasuri-testcases-search', '', isText);
  const [tagFilter, setTagFilter] = usePreference('atlasuri-testcases-tag', '', isText);
  const [storyFilter, setStoryFilter] = usePreference('atlasuri-testcases-story', '', isText);
  const [statusFilter, setStatusFilter] = usePreference<string>('atlasuri-testcases-status', 'all', oneOf('all', 'active', 'draft', 'archived'));

  // Test case create/edit dialog
  const [tcDialogOpen, setTcDialogOpen] = React.useState(false);
  const [editingTc, setEditingTc] = React.useState<TestCaseRecord | null>(null);
  const [tcYaml, setTcYaml] = React.useState(DEFAULT_YAML);
  const [tcName, setTcName] = React.useState('');
  const [tcStatus, setTcStatus] = React.useState<TestCaseStatus>('active');
  const [tcTags, setTcTags] = React.useState('');
  const [tcStory, setTcStory] = React.useState('');
  const [tcEnv, setTcEnv] = React.useState('');
  const [tcChangeNote, setTcChangeNote] = React.useState('');
  const [tcSaving, setTcSaving] = React.useState(false);
  const [tcFormError, setTcFormError] = React.useState<string | null>(null);

  // Version history dialog
  const [versionsOpen, setVersionsOpen] = React.useState(false);
  const [versionsTarget, setVersionsTarget] =
    React.useState<TestCaseRecord | null>(null);
  const [versions, setVersions] = React.useState<TestCaseVersion[]>([]);

  // Conflict delete dialog
  const [deleteConfirm, setDeleteConfirm] = React.useState<{
    kind: 'testcase' | 'suite';
    id: string;
    label: string;
    refs: string[];
  } | null>(null);

  // Suite create dialog
  const [suiteDialogOpen, setSuiteDialogOpen] = React.useState(false);
  const [suiteName, setSuiteName] = React.useState('');
  const [suiteTagFilter, setSuiteTagFilter] = React.useState('');
  const [suiteSelectedIds, setSuiteSelectedIds] = React.useState<string[]>([]);
  const [suiteEnv, setSuiteEnv] = React.useState('');
  const [suiteConcurrency, setSuiteConcurrency] = React.useState('4');
  const [suiteFailFast, setSuiteFailFast] = React.useState(false);
  const [suiteFormError, setSuiteFormError] = React.useState<string | null>(
    null,
  );
  const [selectedSuiteRunId, setSelectedSuiteRunId] = React.useState<
    string | null
  >(null);

  // Schedule create / edit dialog
  const [schedDialogOpen, setSchedDialogOpen] = React.useState(false);
  const [editingSched, setEditingSched] = React.useState<ScheduleRecord | null>(
    null,
  );
  const [schedName, setSchedName] = React.useState('');
  const [schedTargetType, setSchedTargetType] = React.useState<
    'test_case' | 'suite'
  >('test_case');
  const [schedTargetId, setSchedTargetId] = React.useState('');
  const [schedKind, setSchedKind] = React.useState<'cron' | 'once'>('cron');
  const [schedCron, setSchedCron] = React.useState('*/15 * * * *');
  const [schedRunAt, setSchedRunAt] = React.useState('');
  const [schedTimezone, setSchedTimezone] = React.useState('UTC');
  const [schedEnv, setSchedEnv] = React.useState('');
  const [schedFormError, setSchedFormError] = React.useState<string | null>(
    null,
  );

  // Schedule history dialog
  const [histOpen, setHistOpen] = React.useState(false);
  const [histTarget, setHistTarget] = React.useState<ScheduleRecord | null>(
    null,
  );
  const [histItems, setHistItems] = React.useState<ScheduleExecutionRecord[]>(
    [],
  );

  const loadAll = React.useCallback(async () => {
    setError(null);
    try {
      const [tcList, suiteList, srList, schedList] = await Promise.all([
        fetchTestCases(),
        fetchSuites(),
        fetchSuiteRuns(),
        fetchSchedules(),
      ]);
      setCases(tcList);
      setSuites(suiteList);
      setSuiteRuns(srList);
      setSchedules(schedList);
    } catch (err) {
      setError(
        err instanceof Error ? err.message : 'Failed to load test cases',
      );
    }
  }, []);

  React.useEffect(() => {
    void loadAll();
  }, [loadAll]);

  React.useEffect(() => {
    if (refreshSignal && refreshSignal > 0) {
      void loadAll();
    }
  }, [refreshSignal, loadAll]);

  const filteredCases = React.useMemo(() => {
    const q = searchFilter.trim().toLowerCase();
    const tag = tagFilter.trim().toLowerCase();
    const story = storyFilter.trim();
    return cases.filter((c) => {
      if (statusFilter !== 'all' && c.status !== statusFilter) return false;
      if (tag && !c.tags.some((t) => t.toLowerCase() === tag)) return false;
      if (story && c.story_ref !== story) return false;
      if (q) {
        const hay =
          `${c.namespace} ${c.name} ${c.description ?? ''} ${c.story_ref ?? ''}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
  }, [cases, searchFilter, tagFilter, storyFilter, statusFilter]);

  const selectedSuiteRun = React.useMemo(
    () =>
      suiteRuns.find((sr) => sr.suite_run_id === selectedSuiteRunId) ??
      suiteRuns[0] ??
      null,
    [suiteRuns, selectedSuiteRunId],
  );

  const openCreateTc = () => {
    setEditingTc(null);
    setTcYaml(DEFAULT_YAML);
    setTcName('');
    setTcStatus('active');
    setTcTags('');
    setTcStory('');
    setTcEnv('');
    setTcChangeNote('');
    setTcFormError(null);
    setTcDialogOpen(true);
  };

  const openEditTc = (tc: TestCaseRecord) => {
    setEditingTc(tc);
    setTcYaml(tc.yaml_content);
    setTcName(tc.name);
    setTcStatus(tc.status);
    setTcTags(tc.tags.join(', '));
    setTcStory(tc.story_ref ?? '');
    setTcEnv(tc.env ?? '');
    setTcChangeNote('');
    setTcFormError(null);
    setTcDialogOpen(true);
  };

  const handleSaveTc = async () => {
    setTcSaving(true);
    setTcFormError(null);
    try {
      const tags = parseTagList(tcTags);
      if (editingTc) {
        await updateTestCase(editingTc.id, {
          yaml_content: tcYaml,
          name: tcName || undefined,
          status: tcStatus,
          tags,
          story_ref: tcStory,
          env: tcEnv,
          change_note: tcChangeNote || undefined,
        });
        setActionMsg(`Updated ${editingTc.namespace} to v${editingTc.version + 1}`);
      } else {
        const created = await createTestCase({
          yaml_content: tcYaml,
          name: tcName || undefined,
          status: tcStatus,
          tags,
          story_ref: tcStory || undefined,
          env: tcEnv || undefined,
          change_note: tcChangeNote || undefined,
        });
        setActionMsg(`Created test case ${created.namespace} (v1)`);
      }
      setTcDialogOpen(false);
      await loadAll();
    } catch (err) {
      setTcFormError(
        err instanceof Error ? err.message : 'Failed to save test case',
      );
    } finally {
      setTcSaving(false);
    }
  };

  const handleOpenVersions = async (tc: TestCaseRecord) => {
    setVersionsTarget(tc);
    setVersions([]);
    setVersionsOpen(true);
    try {
      const list = await fetchTestCaseVersions(tc.id);
      setVersions(list);
    } catch (err) {
      setError(
        err instanceof Error ? err.message : 'Failed to load versions',
      );
    }
  };

  const [prompt, setPrompt] = React.useState<{ tc: TestCaseRecord; version?: number; rows: ParameterRow[] } | null>(null);
  const launchTestCase = async (tc: TestCaseRecord, version?: number, inputs?: ReturnType<typeof requestParameters>) => {
    try {
      const launched = await runTestCase(tc.id, version !== undefined || inputs ? { version, ...inputs } : undefined);
      setActionMsg(
        `Started run ${launched.run_id.substring(0, 8)} for ${launched.namespace} v${launched.test_case_version}`,
      );
      onInspectRun(launched.run_id);
      return true;
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to start test case run');
      return false;
    }
  };

  const handleRunTcNow = async (tc: TestCaseRecord, version?: number, yaml = tc.yaml_content) => {
    try {
      const rows = collectParameters(yaml);
      if (rows.length) {
        setPrompt({ tc, version, rows });
        return;
      }
      await launchTestCase(tc, version);
    } catch {
      setError('Could not read parameters from the test case YAML.');
    }
  };

  const handleDeleteTc = async (tc: TestCaseRecord, force = false) => {
    try {
      await deleteTestCase(tc.id, force);
      setDeleteConfirm(null);
      setActionMsg(`Deleted test case ${tc.namespace}`);
      await loadAll();
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        setDeleteConfirm({
          kind: 'testcase',
          id: tc.id,
          label: tc.namespace,
          refs: err.referencingConnections ?? [err.message],
        });
      } else {
        setError(
          err instanceof Error ? err.message : 'Failed to delete test case',
        );
      }
    }
  };

  const openCreateSuite = () => {
    setSuiteName('');
    setSuiteTagFilter('');
    setSuiteSelectedIds([]);
    setSuiteEnv('');
    setSuiteConcurrency('4');
    setSuiteFailFast(false);
    setSuiteFormError(null);
    setSuiteDialogOpen(true);
  };

  const handleSaveSuite = async () => {
    setSuiteFormError(null);
    try {
      const created = await createSuite({
        name: suiteName,
        test_case_ids: suiteSelectedIds,
        tag_filter: parseTagList(suiteTagFilter),
        env: suiteEnv || undefined,
        concurrency: Math.max(1, Number.parseInt(suiteConcurrency, 10) || 4),
        fail_fast: suiteFailFast,
      });
      setSuiteDialogOpen(false);
      setActionMsg(`Created suite '${created.name}'`);
      await loadAll();
    } catch (err) {
      setSuiteFormError(
        err instanceof Error ? err.message : 'Failed to create suite',
      );
    }
  };

  const handleRunSuite = async (suite: SuiteRecord) => {
    try {
      const sr = await runSuite(suite.id);
      setSelectedSuiteRunId(sr.suite_run_id);
      setActionMsg(`Started suite run ${sr.suite_run_id.substring(0, 8)} for '${suite.name}'`);
      await loadAll();
    } catch (err) {
      setError(
        err instanceof Error ? err.message : 'Failed to run suite',
      );
    }
  };

  const handleDeleteSuite = async (suite: SuiteRecord, force = false) => {
    try {
      await deleteSuite(suite.id, force);
      setDeleteConfirm(null);
      setActionMsg(`Deleted suite '${suite.name}'`);
      await loadAll();
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        setDeleteConfirm({
          kind: 'suite',
          id: suite.id,
          label: suite.name,
          refs: err.referencingConnections ?? [err.message],
        });
      } else {
        setError(
          err instanceof Error ? err.message : 'Failed to delete suite',
        );
      }
    }
  };

  const openCreateSchedule = () => {
    setEditingSched(null);
    setSchedName('');
    setSchedTargetType(cases.length > 0 ? 'test_case' : 'suite');
    setSchedTargetId(cases[0]?.id ?? suites[0]?.id ?? '');
    setSchedKind('cron');
    setSchedCron('*/15 * * * *');
    setSchedRunAt('');
    setSchedTimezone('UTC');
    setSchedEnv('');
    setSchedFormError(null);
    setSchedDialogOpen(true);
  };

  const openEditSchedule = (sched: ScheduleRecord) => {
    setEditingSched(sched);
    setSchedName(sched.name);
    if (sched.target.type === 'test_case') {
      setSchedTargetType('test_case');
      setSchedTargetId(sched.target.test_case_id);
    } else {
      setSchedTargetType('suite');
      setSchedTargetId(sched.target.suite_id);
    }
    if (sched.kind.type === 'cron') {
      setSchedKind('cron');
      setSchedCron(sched.kind.expression);
      setSchedRunAt('');
    } else {
      setSchedKind('once');
      setSchedRunAt(sched.kind.run_at);
      setSchedCron('*/15 * * * *');
    }
    setSchedTimezone(sched.timezone || 'UTC');
    setSchedEnv(sched.env_override ?? '');
    setSchedFormError(null);
    setSchedDialogOpen(true);
  };

  const handleSaveSchedule = async () => {
    setSchedFormError(null);
    try {
      const target =
        schedTargetType === 'test_case'
          ? { type: 'test_case' as const, test_case_id: schedTargetId }
          : { type: 'suite' as const, suite_id: schedTargetId };
      const kind =
        schedKind === 'cron'
          ? { type: 'cron' as const, expression: schedCron }
          : { type: 'once' as const, run_at: schedRunAt };
      if (editingSched) {
        const updated = await updateSchedule(editingSched.id, {
          name: schedName,
          target,
          kind,
          timezone: schedTimezone || 'UTC',
          env_override: schedEnv,
        });
        setSchedDialogOpen(false);
        setActionMsg(`Updated schedule '${updated.name}'`);
      } else {
        const created = await createSchedule({
          name: schedName,
          target,
          kind,
          timezone: schedTimezone || 'UTC',
          env_override: schedEnv || undefined,
          enabled: true,
        });
        setSchedDialogOpen(false);
        setActionMsg(`Created schedule '${created.name}'`);
      }
      await loadAll();
    } catch (err) {
      setSchedFormError(
        err instanceof Error ? err.message : 'Failed to save schedule',
      );
    }
  };

  const handleToggleSchedule = async (sched: ScheduleRecord) => {
    try {
      await toggleSchedule(sched.id, !sched.enabled);
      await loadAll();
    } catch (err) {
      setError(
        err instanceof Error ? err.message : 'Failed to toggle schedule',
      );
    }
  };

  const handleOpenScheduleHistory = async (sched: ScheduleRecord) => {
    setHistTarget(sched);
    setHistItems([]);
    setHistOpen(true);
    try {
      const items = await fetchScheduleHistory(sched.id);
      setHistItems(items);
    } catch (err) {
      setError(
        err instanceof Error ? err.message : 'Failed to load schedule history',
      );
    }
  };

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="text-xs text-[var(--text-secondary)]">
          Manage versioned eDSL test cases, run regression suites, and schedule executions.
        </p>
        <div className="flex items-center gap-2">
          <Button size="sm" onClick={openCreateTc}>
            <Plus className="size-4 mr-1" />
            New Test Case
          </Button>
        </div>
      </div>

      {error && (
        <Alert variant="destructive">
          <AlertTriangle className="size-4" />
          <AlertTitle>Error</AlertTitle>
          <AlertDescription>{error}</AlertDescription>
        </Alert>
      )}

      {actionMsg && (
        <Alert>
          <CheckCircle2 className="size-4 text-emerald-500" />
          <AlertTitle>Done</AlertTitle>
          <AlertDescription>{actionMsg}</AlertDescription>
        </Alert>
      )}

      <Tabs
        value={subTab}
        onValueChange={(v) => setSubTab(v as 'cases' | 'suites' | 'schedules')}
      >
        <TabsList variant="underline">
          <TabsTrigger value="cases">Test Cases ({cases.length})</TabsTrigger>
          <TabsTrigger value="suites">
            <Layers className="size-3.5 mr-1.5" />
            Suites & Runs ({suites.length})
          </TabsTrigger>
          <TabsTrigger value="schedules">
            <CalendarClock className="size-3.5 mr-1.5" />
            Schedules ({schedules.length})
          </TabsTrigger>
        </TabsList>

        <TabsContent value="cases" className="space-y-4 mt-4">
          <Card>
            <CardContent className="pt-4">
              <div className="grid grid-cols-1 md:grid-cols-4 gap-3">
                <div className="relative">
                  <Search className="size-4 absolute left-3 top-2.5 text-muted-foreground" />
                  <Input
                    placeholder="Search namespace or name..."
                    value={searchFilter}
                    onChange={(e) => setSearchFilter(e.target.value)}
                    className="pl-9"
                  />
                </div>
                <Input
                  placeholder="Filter tag (e.g. smoke)"
                  value={tagFilter}
                  onChange={(e) => setTagFilter(e.target.value)}
                />
                <Input
                  placeholder="Filter story_ref (e.g. STORY-42)"
                  value={storyFilter}
                  onChange={(e) => setStoryFilter(e.target.value)}
                />
                <Select value={statusFilter} onValueChange={setStatusFilter}>
                  <SelectTrigger>
                    <SelectValue placeholder="All statuses" />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="all">All statuses</SelectItem>
                    <SelectItem value="active">Active</SelectItem>
                    <SelectItem value="draft">Draft</SelectItem>
                    <SelectItem value="archived">Archived</SelectItem>
                  </SelectContent>
                </Select>
              </div>
            </CardContent>
          </Card>

          <Card>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Test Case</TableHead>
                  <TableHead>Status</TableHead>
                  <TableHead>Tags / Story</TableHead>
                  <TableHead>Version</TableHead>
                  <TableHead>Last Run</TableHead>
                  <TableHead className="text-right">Actions</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {filteredCases.length === 0 ? (
                  <TableRow>
                    <TableCell colSpan={6} className="text-center py-8 text-muted-foreground">
                      No managed test cases match the current filter.
                    </TableCell>
                  </TableRow>
                ) : (
                  filteredCases.map((tc) => (
                    <TableRow key={tc.id}>
                      <TableCell>
                        <div className="font-mono text-xs font-medium">{tc.namespace}</div>
                        <div className="text-xs text-muted-foreground">{tc.name}</div>
                      </TableCell>
                      <TableCell>
                        <Badge variant={tcStatusVariant(tc.status)} className="text-ui-11">
                          {tc.status}
                        </Badge>
                      </TableCell>
                      <TableCell>
                        <div className="flex flex-wrap gap-1">
                          {tc.tags.map((t) => (
                            <Badge key={t} variant="outline" className="text-ui-10">
                              {t}
                            </Badge>
                          ))}
                          {tc.story_ref && (
                            <Badge variant="secondary" className="text-ui-10 font-mono">
                              {tc.story_ref}
                            </Badge>
                          )}
                        </div>
                      </TableCell>
                      <TableCell className="font-mono text-xs">v{tc.version}</TableCell>
                      <TableCell>
                        {tc.last_run_id ? (
                          <div className="flex items-center gap-2">
                            <Badge variant={runStateVariant(tc.last_run_state)} className="text-ui-10">
                              {tc.last_run_state ?? 'Unknown'}
                            </Badge>
                            <Button
                              variant="link"
                              size="sm"
                              className="h-auto p-0 font-mono text-xs"
                              onClick={() => tc.last_run_id && onInspectRun(tc.last_run_id)}
                            >
                              {tc.last_run_id.substring(0, 8)}
                            </Button>
                          </div>
                        ) : (
                          <span className="text-xs text-muted-foreground">Not run</span>
                        )}
                      </TableCell>
                      <TableCell className="text-right">
                        <div className="inline-flex items-center gap-1">
                          <Button
                            size="sm"
                            variant="outline"
                            onClick={() => void handleRunTcNow(tc)}
                            title="Run Now"
                          >
                            <Play className="size-3.5 mr-1" />
                            Run
                          </Button>
                          {onOpenCompare && (
                            <Button
                              size="sm"
                              variant="ghost"
                              onClick={() =>
                                onOpenCompare({
                                  kind: 'test_case',
                                  leftId: tc.id,
                                  rightId: tc.id,
                                  leftVersion: tc.version > 1 ? tc.version - 1 : tc.version,
                                  rightVersion: tc.version,
                                })
                              }
                              title="Compare versions"
                            >
                              <GitCompare className="size-3.5" />
                            </Button>
                          )}
                          <Button
                            size="sm"
                            variant="ghost"
                            onClick={() => void handleOpenVersions(tc)}
                            title="Version history"
                          >
                            <History className="size-3.5" />
                          </Button>
                          <Button
                            size="sm"
                            variant="ghost"
                            onClick={() => openEditTc(tc)}
                            title="Edit"
                          >
                            <Pencil className="size-3.5" />
                          </Button>
                          <Button
                            size="sm"
                            variant="ghost"
                            onClick={() => void handleDeleteTc(tc, false)}
                            title="Delete"
                          >
                            <Trash2 className="size-3.5 text-rose-500" />
                          </Button>
                        </div>
                      </TableCell>
                    </TableRow>
                  ))
                )}
              </TableBody>
            </Table>
          </Card>
        </TabsContent>

        <TabsContent value="suites" className="space-y-4 mt-4">
          <div className="flex justify-end">
            <Button size="sm" onClick={openCreateSuite}>
              <Plus className="size-4 mr-1" />
              New Suite
            </Button>
          </div>

          <Card>
            <CardHeader>
              <CardTitle className="text-base">Configured Suites</CardTitle>
            </CardHeader>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Suite</TableHead>
                  <TableHead>Membership</TableHead>
                  <TableHead>Policy</TableHead>
                  <TableHead>Last Suite Run</TableHead>
                  <TableHead className="text-right">Actions</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {suites.length === 0 ? (
                  <TableRow>
                    <TableCell colSpan={5} className="text-center py-6 text-muted-foreground">
                      No suites configured yet.
                    </TableCell>
                  </TableRow>
                ) : (
                  suites.map((s) => (
                    <TableRow key={s.id}>
                      <TableCell>
                        <div className="font-medium text-sm">{s.name}</div>
                        {s.description && (
                          <div className="text-xs text-muted-foreground">{s.description}</div>
                        )}
                      </TableCell>
                      <TableCell className="text-xs">
                        <div>{s.test_case_ids.length} explicit test cases</div>
                        {s.tag_filter && s.tag_filter.length > 0 && (
                          <div className="flex flex-wrap gap-1 mt-1">
                            {s.tag_filter.map((t) => (
                              <Badge key={t} variant="outline" className="text-ui-10">
                                tag:{t}
                              </Badge>
                            ))}
                          </div>
                        )}
                      </TableCell>
                      <TableCell className="text-xs font-mono">
                        concurrency={s.concurrency} · fail_fast={String(s.fail_fast)}
                      </TableCell>
                      <TableCell>
                        {s.last_suite_run_state ? (
                          <Badge variant={runStateVariant(s.last_suite_run_state)}>
                            {s.last_suite_run_state}
                          </Badge>
                        ) : (
                          <span className="text-xs text-muted-foreground">None</span>
                        )}
                      </TableCell>
                      <TableCell className="text-right">
                        <div className="inline-flex items-center gap-1">
                          <Button size="sm" variant="outline" onClick={() => void handleRunSuite(s)}>
                            <Play className="size-3.5 mr-1" />
                            Run Suite
                          </Button>
                          <Button
                            size="sm"
                            variant="ghost"
                            onClick={() => void handleDeleteSuite(s, false)}
                          >
                            <Trash2 className="size-3.5 text-rose-500" />
                          </Button>
                        </div>
                      </TableCell>
                    </TableRow>
                  ))
                )}
              </TableBody>
            </Table>
          </Card>

          <Card>
            <CardHeader>
              <CardTitle className="text-base">Suite Runs</CardTitle>
            </CardHeader>
            <CardContent className="space-y-4">
              {suiteRuns.length === 0 ? (
                <p className="text-sm text-muted-foreground">No suite runs recorded yet.</p>
              ) : (
                <>
                  <div className="flex flex-wrap gap-2">
                    {suiteRuns.slice(0, 8).map((sr) => (
                      <Button
                        key={sr.suite_run_id}
                        variant={
                          selectedSuiteRun?.suite_run_id === sr.suite_run_id
                            ? 'default'
                            : 'outline'
                        }
                        size="sm"
                        onClick={() => setSelectedSuiteRunId(sr.suite_run_id)}
                      >
                        {sr.suite_name} · {sr.state} ({sr.passed}/{sr.total})
                      </Button>
                    ))}
                  </div>
                  {selectedSuiteRun && (
                    <div className="border rounded-md p-3 space-y-3">
                      <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
                        <div className="flex items-center gap-2">
                          <Badge variant={runStateVariant(selectedSuiteRun.state)}>
                            {selectedSuiteRun.state}
                          </Badge>
                          <span className="font-mono">{selectedSuiteRun.suite_run_id}</span>
                        </div>
                        <div className="flex items-center gap-2 font-mono">
                          <span>
                            Total {selectedSuiteRun.total} · Passed {selectedSuiteRun.passed} · Failed{' '}
                            {selectedSuiteRun.failed} · Skipped {selectedSuiteRun.skipped}
                          </span>
                          {onOpenCompare && suiteRuns.length >= 2 && (
                            <Button
                              size="sm"
                              variant="outline"
                              className="h-7 px-2 text-xs font-sans"
                              onClick={() => {
                                const other =
                                  suiteRuns.find(
                                    (s) => s.suite_run_id !== selectedSuiteRun.suite_run_id,
                                  ) ?? selectedSuiteRun;
                                onOpenCompare({
                                  kind: 'suite',
                                  leftId: other.suite_run_id,
                                  rightId: selectedSuiteRun.suite_run_id,
                                  autoRun: true,
                                });
                              }}
                            >
                              <GitCompare className="size-3.5 mr-1" />
                              Compare Suite Runs
                            </Button>
                          )}
                        </div>
                      </div>
                      <Table>
                        <TableHeader>
                          <TableRow>
                            <TableHead>Namespace</TableHead>
                            <TableHead>Version</TableHead>
                            <TableHead>State</TableHead>
                            <TableHead>Run</TableHead>
                          </TableRow>
                        </TableHeader>
                        <TableBody>
                          {selectedSuiteRun.members.map((m) => (
                            <TableRow key={m.test_case_id}>
                              <TableCell className="font-mono text-xs">{m.namespace}</TableCell>
                              <TableCell className="font-mono text-xs">
                                v{m.test_case_version}
                              </TableCell>
                              <TableCell>
                                <Badge variant={runStateVariant(m.state)} className="text-ui-10">
                                  {m.state}
                                </Badge>
                              </TableCell>
                              <TableCell>
                                {m.run_id ? (
                                  <Button
                                    variant="link"
                                    size="sm"
                                    className="h-auto p-0 font-mono text-xs"
                                    onClick={() => m.run_id && onInspectRun(m.run_id)}
                                  >
                                    {m.run_id.substring(0, 8)}
                                  </Button>
                                ) : (
                                  <span className="text-xs text-muted-foreground">
                                    {m.error ?? '—'}
                                  </span>
                                )}
                              </TableCell>
                            </TableRow>
                          ))}
                        </TableBody>
                      </Table>
                    </div>
                  )}
                </>
              )}
            </CardContent>
          </Card>
        </TabsContent>

        <TabsContent value="schedules" className="space-y-4 mt-4">
          <div className="flex justify-end">
            <Button size="sm" onClick={openCreateSchedule}>
              <Plus className="size-4 mr-1" />
              New Schedule
            </Button>
          </div>
          <Card>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Schedule</TableHead>
                  <TableHead>Cadence & TZ</TableHead>
                  <TableHead>Next Run</TableHead>
                  <TableHead>Last Outcome</TableHead>
                  <TableHead>Enabled</TableHead>
                  <TableHead className="text-right">Actions</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {schedules.length === 0 ? (
                  <TableRow>
                    <TableCell colSpan={6} className="text-center py-8 text-muted-foreground">
                      No execution schedules configured.
                    </TableCell>
                  </TableRow>
                ) : (
                  schedules.map((sc) => (
                    <TableRow key={sc.id}>
                      <TableCell>
                        <div className="font-medium text-sm">{sc.name}</div>
                        <div className="text-xs text-muted-foreground font-mono">
                          {sc.target.type === 'test_case'
                            ? `tc:${sc.target.test_case_id.substring(0, 8)}`
                            : `suite:${sc.target.suite_id.substring(0, 8)}`}
                        </div>
                      </TableCell>
                      <TableCell className="font-mono text-xs">
                        {sc.kind.type === 'cron'
                          ? `cron(${sc.kind.expression})`
                          : `once(${formatTimestamp(sc.kind.run_at)})`}{' '}
                        · {sc.timezone}
                      </TableCell>
                      <TableCell className="text-xs">
                        {sc.next_run_at ? formatRelativeTime(sc.next_run_at) : '—'}
                      </TableCell>
                      <TableCell>
                        {sc.last_outcome ? (
                          <div className="flex items-center gap-2">
                            <Badge variant="outline" className="text-ui-10">
                              {sc.last_outcome}
                            </Badge>
                            {sc.last_run_id && (
                              <Button
                                variant="link"
                                size="sm"
                                className="h-auto p-0 font-mono text-xs"
                                onClick={() => sc.last_run_id && onInspectRun(sc.last_run_id)}
                              >
                                {sc.last_run_id.substring(0, 8)}
                              </Button>
                            )}
                          </div>
                        ) : (
                          <span className="text-xs text-muted-foreground">Never fired</span>
                        )}
                      </TableCell>
                      <TableCell>
                        <Switch
                          checked={sc.enabled}
                          onCheckedChange={() => void handleToggleSchedule(sc)}
                          aria-label={`Toggle ${sc.name}`}
                        />
                      </TableCell>
                      <TableCell className="text-right">
                        <div className="inline-flex items-center gap-1">
                          <Button
                            size="sm"
                            variant="ghost"
                            onClick={() => openEditSchedule(sc)}
                            title="Edit schedule"
                          >
                            <Pencil className="size-3.5" />
                          </Button>
                          <Button
                            size="sm"
                            variant="ghost"
                            onClick={() => void handleOpenScheduleHistory(sc)}
                            title="Trigger history"
                          >
                            <Clock className="size-3.5" />
                          </Button>
                          <Button
                            size="sm"
                            variant="ghost"
                            onClick={() => void deleteSchedule(sc.id).then(loadAll)}
                            title="Delete"
                          >
                            <Trash2 className="size-3.5 text-rose-500" />
                          </Button>
                        </div>
                      </TableCell>
                    </TableRow>
                  ))
                )}
              </TableBody>
            </Table>
          </Card>
        </TabsContent>
      </Tabs>

      {/* Create / Edit Test Case Dialog */}
      {prompt && <TestCaseParametersDialog
        caseId={prompt.tc.id}
        parameters={prompt.rows}
        onClose={() => setPrompt(null)}
        onRun={(inputs) => launchTestCase(prompt.tc, prompt.version, inputs)}
      />}

      <Dialog open={tcDialogOpen} onOpenChange={setTcDialogOpen}>
        <DialogContent className="max-w-2xl">
          <DialogHeader>
            <DialogTitle>
              {editingTc ? `Edit Test Case (${editingTc.namespace})` : 'New Managed Test Case'}
            </DialogTitle>
            <DialogDescription>
              Updates create immutable versions. Draft cases allow missing profile references.
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-3">
            {tcFormError && (
              <Alert variant="destructive">
                <XCircle className="size-4" />
                <AlertDescription>{tcFormError}</AlertDescription>
              </Alert>
            )}
            <div className="grid grid-cols-2 gap-3">
              <Input
                placeholder="Display Name (optional)"
                value={tcName}
                onChange={(e) => setTcName(e.target.value)}
              />
              <Select
                value={tcStatus}
                onValueChange={(v) => setTcStatus(v as TestCaseStatus)}
              >
                <SelectTrigger>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="active">Active</SelectItem>
                  <SelectItem value="draft">Draft</SelectItem>
                  <SelectItem value="archived">Archived</SelectItem>
                </SelectContent>
              </Select>
              <Input
                placeholder="Tags (comma-separated, e.g. smoke, auth)"
                value={tcTags}
                onChange={(e) => setTcTags(e.target.value)}
              />
              <Input
                placeholder="Story Ref (e.g. STORY-42)"
                value={tcStory}
                onChange={(e) => setTcStory(e.target.value)}
              />
              <Input
                placeholder="Default Env (optional, e.g. dev)"
                value={tcEnv}
                onChange={(e) => setTcEnv(e.target.value)}
              />
              <Input
                placeholder="Change note (optional)"
                value={tcChangeNote}
                onChange={(e) => setTcChangeNote(e.target.value)}
              />
            </div>
            <textarea
              className="w-full h-64 rounded-md border bg-background p-3 font-mono text-code-xs"
              value={tcYaml}
              onChange={(e) => setTcYaml(e.target.value)}
            />
          </div>
          <DialogFooter>
            <Button variant="outline" onClick={() => setTcDialogOpen(false)}>
              Cancel
            </Button>
            <Button onClick={() => void handleSaveTc()} disabled={tcSaving}>
              {tcSaving ? 'Saving...' : editingTc ? 'Save New Version' : 'Create Test Case'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Version History Dialog */}
      <Dialog open={versionsOpen} onOpenChange={setVersionsOpen}>
        <DialogContent className="max-w-2xl">
          <DialogHeader>
            <DialogTitle>
              Version History: {versionsTarget?.namespace}
            </DialogTitle>
          </DialogHeader>
          <div className="space-y-2 max-h-96 overflow-y-auto">
            {versions.map((v) => (
              <div key={v.version} className="border rounded-md p-3 space-y-2 text-xs">
                <div className="flex items-center justify-between">
                  <div className="flex items-center gap-2">
                    <Badge variant="outline">v{v.version}</Badge>
                    <Badge variant={tcStatusVariant(v.status)}>{v.status}</Badge>
                    <span className="text-muted-foreground">{formatTimestamp(v.created_at)}</span>
                  </div>
                  <Button
                    size="sm"
                    variant="outline"
                    onClick={() => {
                      if (versionsTarget) {
                        setVersionsOpen(false);
                        void handleRunTcNow(versionsTarget, v.version, v.yaml_content);
                      }
                    }}
                  >
                    <Play className="size-3 mr-1" />
                    Run v{v.version}
                  </Button>
                </div>
                {v.change_note && <p className="text-muted-foreground">Note: {v.change_note}</p>}
              </div>
            ))}
          </div>
        </DialogContent>
      </Dialog>

      {/* Create Suite Dialog */}
      <Dialog open={suiteDialogOpen} onOpenChange={setSuiteDialogOpen}>
        <DialogContent className="max-w-lg">
          <DialogHeader>
            <DialogTitle>New Test Suite</DialogTitle>
          </DialogHeader>
          <div className="space-y-3">
            {suiteFormError && (
              <Alert variant="destructive">
                <AlertDescription>{suiteFormError}</AlertDescription>
              </Alert>
            )}
            <Input
              placeholder="Suite Name (e.g. smoke-gate)"
              value={suiteName}
              onChange={(e) => setSuiteName(e.target.value)}
            />
            <Input
              placeholder="Tag Filter (comma-separated, e.g. smoke)"
              value={suiteTagFilter}
              onChange={(e) => setSuiteTagFilter(e.target.value)}
            />
            <div className="grid grid-cols-2 gap-3">
              <Input
                placeholder="Env override (optional)"
                value={suiteEnv}
                onChange={(e) => setSuiteEnv(e.target.value)}
              />
              <Input
                placeholder="Concurrency (default 4)"
                value={suiteConcurrency}
                onChange={(e) => setSuiteConcurrency(e.target.value)}
              />
            </div>
            <div className="flex items-center justify-between border rounded-md p-2.5 text-xs">
              <span>Fail-fast (skip remaining members on first failure)</span>
              <Switch checked={suiteFailFast} onCheckedChange={setSuiteFailFast} />
            </div>
            <div className="max-h-36 overflow-y-auto border rounded-md p-2 space-y-1 text-xs">
              {cases.map((tc) => (
                <label key={tc.id} className="flex items-center gap-2 cursor-pointer">
                  <input
                    type="checkbox"
                    checked={suiteSelectedIds.includes(tc.id)}
                    onChange={(e) => {
                      setSuiteSelectedIds((prev) =>
                        e.target.checked
                          ? [...prev, tc.id]
                          : prev.filter((id) => id !== tc.id),
                      );
                    }}
                  />
                  <span className="font-mono">{tc.namespace}</span>
                </label>
              ))}
            </div>
          </div>
          <DialogFooter>
            <Button variant="outline" onClick={() => setSuiteDialogOpen(false)}>
              Cancel
            </Button>
            <Button onClick={() => void handleSaveSuite()}>Create Suite</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Create / Edit Schedule Dialog */}
      <Dialog open={schedDialogOpen} onOpenChange={setSchedDialogOpen}>
        <DialogContent className="max-w-lg">
          <DialogHeader>
            <DialogTitle>
              {editingSched ? `Edit Schedule (${editingSched.name})` : 'New Execution Schedule'}
            </DialogTitle>
          </DialogHeader>
          <div className="space-y-3">
            {schedFormError && (
              <Alert variant="destructive">
                <AlertDescription>{schedFormError}</AlertDescription>
              </Alert>
            )}
            <Input
              placeholder="Schedule Name"
              value={schedName}
              onChange={(e) => setSchedName(e.target.value)}
            />
            <div className="grid grid-cols-2 gap-3">
              <Select
                value={schedTargetType}
                onValueChange={(v) => {
                  const nextType = v as 'test_case' | 'suite';
                  setSchedTargetType(nextType);
                  setSchedTargetId(
                    nextType === 'test_case'
                      ? (cases[0]?.id ?? '')
                      : (suites[0]?.id ?? ''),
                  );
                }}
              >
                <SelectTrigger>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="test_case">Test Case</SelectItem>
                  <SelectItem value="suite">Suite</SelectItem>
                </SelectContent>
              </Select>
              <Select value={schedTargetId} onValueChange={setSchedTargetId}>
                <SelectTrigger>
                  <SelectValue placeholder="Select target" />
                </SelectTrigger>
                <SelectContent>
                  {schedTargetType === 'test_case'
                    ? cases.map((c) => (
                        <SelectItem key={c.id} value={c.id}>
                          {c.namespace}
                        </SelectItem>
                      ))
                    : suites.map((s) => (
                        <SelectItem key={s.id} value={s.id}>
                          {s.name}
                        </SelectItem>
                      ))}
                </SelectContent>
              </Select>
            </div>
            <div className="grid grid-cols-2 gap-3">
              <Select
                value={schedKind}
                onValueChange={(v) => setSchedKind(v as 'cron' | 'once')}
              >
                <SelectTrigger>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="cron">Recurring Cron</SelectItem>
                  <SelectItem value="once">One-Time Timestamp</SelectItem>
                </SelectContent>
              </Select>
              <Input
                placeholder="IANA Timezone (default UTC)"
                value={schedTimezone}
                onChange={(e) => setSchedTimezone(e.target.value)}
              />
            </div>
            {schedKind === 'cron' ? (
              <Input
                placeholder="Cron expression (e.g. */15 * * * *)"
                value={schedCron}
                onChange={(e) => setSchedCron(e.target.value)}
              />
            ) : (
              <Input
                placeholder="RFC-3339 Timestamp (e.g. 2026-12-07T06:00:00Z)"
                value={schedRunAt}
                onChange={(e) => setSchedRunAt(e.target.value)}
              />
            )}
            <Input
              placeholder="Env override (optional)"
              value={schedEnv}
              onChange={(e) => setSchedEnv(e.target.value)}
            />
          </div>
          <DialogFooter>
            <Button variant="outline" onClick={() => setSchedDialogOpen(false)}>
              Cancel
            </Button>
            <Button onClick={() => void handleSaveSchedule()}>
              {editingSched ? 'Save Changes' : 'Create Schedule'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Schedule History Dialog */}
      <Dialog open={histOpen} onOpenChange={setHistOpen}>
        <DialogContent className="max-w-2xl">
          <DialogHeader>
            <DialogTitle>Schedule Trigger History: {histTarget?.name}</DialogTitle>
          </DialogHeader>
          <div className="max-h-96 overflow-y-auto space-y-2 text-xs">
            {histItems.length === 0 ? (
              <p className="text-muted-foreground">No triggers recorded yet.</p>
            ) : (
              histItems.map((h) => (
                <div key={h.exec_id} className="border rounded-md p-2.5 flex items-center justify-between gap-2">
                  <div className="space-y-0.5">
                    <div className="flex items-center gap-2">
                      <Badge variant="outline">{h.outcome}</Badge>
                      <span className="text-muted-foreground">{formatTimestamp(h.fired_at)}</span>
                    </div>
                    {h.detail && <div className="text-muted-foreground">{h.detail}</div>}
                  </div>
                  {h.run_id && (
                    <Button
                      variant="link"
                      size="sm"
                      className="h-auto p-0 font-mono text-xs"
                      onClick={() => {
                        setHistOpen(false);
                        h.run_id && onInspectRun(h.run_id);
                      }}
                    >
                      {h.run_id.substring(0, 8)}
                    </Button>
                  )}
                </div>
              ))
            )}
          </div>
        </DialogContent>
      </Dialog>

      {/* 409 Referential Conflict Force Delete Dialog */}
      <Dialog open={deleteConfirm !== null} onOpenChange={() => setDeleteConfirm(null)}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Referential Conflict</DialogTitle>
            <DialogDescription>
              {deleteConfirm?.label} is referenced by active suites or schedules.
            </DialogDescription>
          </DialogHeader>
          <ul className="list-disc pl-5 text-xs font-mono space-y-1">
            {deleteConfirm?.refs.map((r) => (
              <li key={r}>{r}</li>
            ))}
          </ul>
          <DialogFooter>
            <Button variant="outline" onClick={() => setDeleteConfirm(null)}>
              Cancel
            </Button>
            <Button
              variant="destructive"
              onClick={() => {
                if (!deleteConfirm) return;
                if (deleteConfirm.kind === 'testcase') {
                  const tc = cases.find((c) => c.id === deleteConfirm.id);
                  if (tc) void handleDeleteTc(tc, true);
                } else {
                  const s = suites.find((x) => x.id === deleteConfirm.id);
                  if (s) void handleDeleteSuite(s, true);
                }
              }}
            >
              Force Delete
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
