import type { RunDetail, RunSummary } from '@/api/types';
import { Badge } from '@/components/ui/badge';
import {
  buildFailedGradientStyle,
  computeStepSuccessPct,
  parseRunState,
} from '@/lib/format';
import { cn } from '@/lib/utils';

interface RunStatusBadgeProps {
  run: RunDetail;
  summary?: RunSummary | null;
  className?: string;
}

export function RunStatusBadge({ run, summary, className }: RunStatusBadgeProps) {
  const stateInfo = parseRunState(run.state);
  const cbTripped = summary?.circuit_breaker?.tripped === true;

  if (stateInfo.isFailed || cbTripped) {
    const progress = computeStepSuccessPct(run, summary);
    if (progress !== null) {
      const isZeroPct = progress.pct <= 0;
      return (
        <span
          data-testid="failed-status-pill"
          title={`${progress.passed}/${progress.total} steps succeeded (${progress.pct}%)`}
          style={{ backgroundImage: buildFailedGradientStyle(progress.pct) }}
          className={cn(
            'inline-flex min-w-[104px] items-center justify-center rounded-[4px] border px-2.5 py-0.5 text-xs font-semibold whitespace-nowrap shrink-0 tabular-nums',
            isZeroPct
              ? 'border-rose-500/30 text-rose-600 dark:text-rose-400'
              : 'border-rose-500/40 text-rose-800 dark:text-rose-100',
            className,
          )}
        >
          {isZeroPct ? 'Failed' : `Failed · ${progress.pct}%`}
        </span>
      );
    }
    if (cbTripped) {
      return (
        <Badge variant="destructive" className={cn('min-w-[104px]', className)}>
          Failed
        </Badge>
      );
    }
  }

  return (
    <Badge variant={stateInfo.variant} className={cn('min-w-[104px]', className)}>
      {stateInfo.isActive && (
        <span className="size-1.5 rounded-full bg-current animate-pulse" aria-hidden="true" />
      )}
      {stateInfo.label}
    </Badge>
  );
}
