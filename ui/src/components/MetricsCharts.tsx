import * as React from 'react';
import {
  Area,
  AreaChart,
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import type { SystemMetricSnapshot } from '@/api/types';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import {
  computeMetricsChartSeries,
  formatBytesAsGb,
  pickEvenlySpacedTicks,
} from '@/lib/format';

interface MetricsChartsProps {
  fontScale?: number;
  history: SystemMetricSnapshot[];
  theme?: 'dark' | 'light';
}

interface ChartThemeColors {
  grid: string;
  cpu: string;
  memory: string;
  axisMuted: string;
}

function readChartThemeColors(themeProp?: 'dark' | 'light'): ChartThemeColors {
  if (typeof document === 'undefined') {
    return {
      grid: '#1e293b',
      cpu: '#38bdf8',
      memory: '#a78bfa',
      axisMuted: '#64748b',
    };
  }
  const root = document.documentElement;
  const isDark =
    themeProp === 'dark' ||
    root.getAttribute('data-theme') === 'dark' ||
    root.classList.contains('dark');
  const style = getComputedStyle(root);
  const readVar = (name: string, fallback: string) =>
    style.getPropertyValue(name).trim() || fallback;

  return {
    grid: readVar('--chart-grid', isDark ? '#1e293b' : '#e2e8f0'),
    cpu: readVar('--chart-cpu', isDark ? '#38bdf8' : '#2563eb'),
    memory: readVar('--chart-memory', isDark ? '#a78bfa' : '#7c3aed'),
    axisMuted: readVar('--text-muted', '#64748b'),
  };
}

function useChartThemeColors(theme?: 'dark' | 'light'): ChartThemeColors {
  const [colors, setColors] = React.useState<ChartThemeColors>(() =>
    readChartThemeColors(theme),
  );

  React.useEffect(() => {
    setColors(readChartThemeColors(theme));
    if (typeof MutationObserver === 'undefined' || typeof document === 'undefined') {
      return;
    }
    const observer = new MutationObserver(() => {
      setColors(readChartThemeColors(theme));
    });
    observer.observe(document.documentElement, {
      attributes: true,
      attributeFilter: ['class', 'data-theme', 'style'],
    });
    return () => observer.disconnect();
  }, [theme]);

  return colors;
}

function EmptyChartState({ message }: { message: string }) {
  return (
    <div className="h-[220px] flex items-center justify-center rounded-[4px] border border-dashed border-[var(--border-subtle)] text-xs text-muted-foreground">
      {message}
    </div>
  );
}

const tooltipStyle = {
  backgroundColor: 'var(--popover)',
  borderColor: 'var(--border-subtle)',
  borderRadius: '8px',
  color: 'var(--popover-foreground)',
};

export function MetricsCharts({ history, theme, fontScale = 1 }: MetricsChartsProps) {
  const colors = useChartThemeColors(theme);
  const series = computeMetricsChartSeries(history);
  const latest = history.length > 0 ? history[history.length - 1] : null;
  const xTicks = React.useMemo(
    () => pickEvenlySpacedTicks(series.map((point) => point.time), 5),
    [series],
  );
  const totalMemGb = latest ? latest.memory_total / (1024 * 1024 * 1024) : 0;
  const xTickProps = {
    fontSize: 12 * fontScale,
    fill: colors.axisMuted,
    style: { fontVariantNumeric: 'var(--ui-numeric-variant)' },
  };
  const yTickProps = {
    fontSize: 11 * fontScale,
    fill: colors.axisMuted,
    style: { fontVariantNumeric: 'var(--ui-numeric-variant)' },
  };

  return (
    <div
      data-testid="metrics-charts"
      data-chart-grid={colors.grid}
      data-chart-cpu={colors.cpu}
      data-chart-memory={colors.memory}
      className="grid grid-cols-1 lg:grid-cols-2 gap-4 tabular-nums"
    >
      <Card>
        <CardHeader className="flex-row items-center justify-between space-y-0 pb-2">
          <div>
            <CardTitle>CPU Consumption (%)</CardTitle>
            <CardDescription>Host CPU utilization over rolling window</CardDescription>
          </div>
          {latest && (
            <span
              className="text-sm font-semibold tabular-nums"
              style={{ color: colors.cpu }}
            >
              {latest.cpu_usage.toFixed(1)}%
            </span>
          )}
        </CardHeader>
        <CardContent>
          {series.length === 0 ? (
            <EmptyChartState message="Waiting for first 10s system metric sample..." />
          ) : (
            <div className="h-[220px] w-full">
              <ResponsiveContainer width="100%" height="100%">
                <AreaChart data={series}>
                  <defs>
                    <linearGradient id="cpuFill" x1="0" y1="0" x2="0" y2="1">
                      <stop offset="5%" stopColor={colors.cpu} stopOpacity={0.35} />
                      <stop offset="95%" stopColor={colors.cpu} stopOpacity={0.02} />
                    </linearGradient>
                  </defs>
                  <CartesianGrid strokeDasharray="3 3" stroke={colors.grid} vertical={false} />
                  <XAxis
                    dataKey="time"
                    ticks={xTicks}
                    interval={0}
                    tick={xTickProps}
                    tickLine={false}
                    axisLine={false}
                  />
                  <YAxis
                    domain={[0, 'auto']}
                    tick={yTickProps}
                    tickLine={false}
                    axisLine={false}
                    width={Math.ceil(38 * fontScale)}
                  />
                  <Tooltip contentStyle={{ ...tooltipStyle, fontSize: 12 * fontScale }} />
                  <Area
                    type="monotone"
                    dataKey="cpuPct"
                    name="CPU (%)"
                    stroke={colors.cpu}
                    strokeWidth={2}
                    fill="url(#cpuFill)"
                    isAnimationActive={false}
                  />
                </AreaChart>
              </ResponsiveContainer>
            </div>
          )}
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="flex-row items-center justify-between space-y-0 pb-2">
          <div>
            <CardTitle>Memory Consumption (GB)</CardTitle>
            <CardDescription className="tabular-nums">
              {latest
                ? `${formatBytesAsGb(latest.memory_used)} of ${formatBytesAsGb(latest.memory_total)}`
                : 'Host memory usage over rolling window'}
            </CardDescription>
          </div>
          {latest && (
            <span
              data-testid="memory-chart-primary-value"
              className="text-sm font-semibold tabular-nums"
              style={{ color: colors.memory }}
            >
              {formatBytesAsGb(latest.memory_used)}
            </span>
          )}
        </CardHeader>
        <CardContent>
          {series.length === 0 ? (
            <EmptyChartState message="Waiting for first 10s system metric sample..." />
          ) : (
            <div className="h-[220px] w-full">
              <ResponsiveContainer width="100%" height="100%">
                <AreaChart data={series}>
                  <defs>
                    <linearGradient id="memFill" x1="0" y1="0" x2="0" y2="1">
                      <stop offset="5%" stopColor={colors.memory} stopOpacity={0.35} />
                      <stop offset="95%" stopColor={colors.memory} stopOpacity={0.02} />
                    </linearGradient>
                  </defs>
                  <CartesianGrid strokeDasharray="3 3" stroke={colors.grid} vertical={false} />
                  <XAxis
                    dataKey="time"
                    ticks={xTicks}
                    interval={0}
                    tick={xTickProps}
                    tickLine={false}
                    axisLine={false}
                  />
                  <YAxis
                    domain={[
                      0,
                      totalMemGb > 0
                        ? Math.max(0.5, Number(Math.ceil(totalMemGb * 10) / 10))
                        : 'auto',
                    ]}
                    tick={yTickProps}
                    tickFormatter={(value: number) => `${Number(value).toFixed(1)} GB`}
                    tickLine={false}
                    axisLine={false}
                    width={Math.ceil(54 * fontScale)}
                  />
                  <Tooltip
                    contentStyle={{ ...tooltipStyle, fontSize: 12 * fontScale }}
                    formatter={(value: unknown) => [`${Number(value).toFixed(2)} GB`, 'Memory (GB)']}
                  />
                  <Area
                    type="monotone"
                    dataKey="memoryGb"
                    name="Memory (GB)"
                    stroke={colors.memory}
                    strokeWidth={2}
                    fill="url(#memFill)"
                    isAnimationActive={false}
                  />
                </AreaChart>
              </ResponsiveContainer>
            </div>
          )}
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="flex-row items-center justify-between space-y-0 pb-2">
          <div>
            <CardTitle>Network I/O Rate (KB/s)</CardTitle>
            <CardDescription>RX and TX throughput across host interfaces</CardDescription>
          </div>
        </CardHeader>
        <CardContent>
          {series.length === 0 ? (
            <EmptyChartState message="Waiting for first 10s system metric sample..." />
          ) : (
            <div className="h-[220px] w-full">
              <ResponsiveContainer width="100%" height="100%">
                <LineChart data={series}>
                  <CartesianGrid strokeDasharray="3 3" stroke={colors.grid} vertical={false} />
                  <XAxis
                    dataKey="time"
                    ticks={xTicks}
                    interval={0}
                    tick={xTickProps}
                    tickLine={false}
                    axisLine={false}
                  />
                  <YAxis
                    domain={[0, 'auto']}
                    tick={yTickProps}
                    tickLine={false}
                    axisLine={false}
                    width={Math.ceil(46 * fontScale)}
                  />
                  <Tooltip contentStyle={{ ...tooltipStyle, fontSize: 12 * fontScale }} />
                  <Legend wrapperStyle={{ fontSize: 12 * fontScale }} />
                  <Line
                    type="monotone"
                    dataKey="netRxKbps"
                    name="RX (KB/s)"
                    stroke="var(--chart-3)"
                    strokeWidth={2}
                    dot={false}
                    isAnimationActive={false}
                  />
                  <Line
                    type="monotone"
                    dataKey="netTxKbps"
                    name="TX (KB/s)"
                    stroke="var(--chart-5)"
                    strokeWidth={2}
                    dot={false}
                    isAnimationActive={false}
                  />
                </LineChart>
              </ResponsiveContainer>
            </div>
          )}
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="flex-row items-center justify-between space-y-0 pb-2">
          <div>
            <CardTitle>Test Runs Lifecycle</CardTitle>
            <CardDescription>Total created vs terminal test runs in Sled</CardDescription>
          </div>
        </CardHeader>
        <CardContent>
          {series.length === 0 ? (
            <EmptyChartState message="Waiting for first 10s system metric sample..." />
          ) : (
            <div className="h-[220px] w-full">
              <ResponsiveContainer width="100%" height="100%">
                <LineChart data={series}>
                  <CartesianGrid strokeDasharray="3 3" stroke={colors.grid} vertical={false} />
                  <XAxis
                    dataKey="time"
                    ticks={xTicks}
                    interval={0}
                    tick={xTickProps}
                    tickLine={false}
                    axisLine={false}
                  />
                  <YAxis
                    domain={[0, 'auto']}
                    allowDecimals={false}
                    tick={yTickProps}
                    tickLine={false}
                    axisLine={false}
                    width={Math.ceil(36 * fontScale)}
                  />
                  <Tooltip contentStyle={{ ...tooltipStyle, fontSize: 12 * fontScale }} />
                  <Legend wrapperStyle={{ fontSize: 12 * fontScale }} />
                  <Line
                    type="monotone"
                    dataKey="tasksCreated"
                    name="Created"
                    stroke={colors.cpu}
                    strokeWidth={2}
                    dot={false}
                    isAnimationActive={false}
                  />
                  <Line
                    type="monotone"
                    dataKey="tasksCompleted"
                    name="Completed"
                    stroke={colors.memory}
                    strokeWidth={2}
                    dot={false}
                    isAnimationActive={false}
                  />
                </LineChart>
              </ResponsiveContainer>
            </div>
          )}
        </CardContent>
      </Card>
    </div>
  );
}
