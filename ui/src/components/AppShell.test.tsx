import { DEFAULT_SETTINGS } from '@/lib/uiSettings';
import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { AppShell } from '@/components/AppShell';
import { TooltipProvider } from '@/components/ui/tooltip';

describe('Primary navigation', () => {
  it('groups pages and preserves accessible navigation when collapsed', async () => {
    const onSelectTab = vi.fn();
    const user = userEvent.setup();
    render(
      <TooltipProvider>
        <AppShell activeTab="runs" onSelectTab={onSelectTab} settings={DEFAULT_SETTINGS}
          onSettingsChange={vi.fn()} autoRefresh={false} onToggleAutoRefresh={vi.fn()}
          onManualRefresh={vi.fn()} isRefreshing={false} backendReachable
          statusError={null} version="test">
          <div>Content</div>
        </AppShell>
      </TooltipProvider>,
    );
    const nav = screen.getByRole('navigation', { name: 'Primary Navigation' });
    const groups = within(nav).getAllByRole('region');
    expect(groups.map((group) => group.getAttribute('aria-label'))).toEqual(['Test', 'Profile', 'Operations']);
    const names = (group: HTMLElement) => within(group).getAllByRole('button').map((button) => button.getAttribute('aria-label'));
    expect(names(groups[0])).toEqual(['Test Runs', 'Test Cases', 'Compare']);
    expect(names(groups[1])).toEqual(['Data Sources', 'Profiles']);
    expect(names(groups[2])).toEqual(['Cluster', 'Dashboard']);
    expect(within(nav).getByRole('button', { name: 'Test Runs' })).toHaveAttribute('aria-current', 'page');
    await user.click(screen.getByRole('button', { name: 'Collapse sidebar' }));
    await user.click(within(nav).getByRole('button', { name: 'Compare' }));
    expect(onSelectTab).toHaveBeenCalledWith('compare');
    expect(within(nav).getByRole('button', { name: 'Dashboard' })).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Settings' }));
    expect(screen.getByRole('dialog', { name: 'Settings' })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: 'General' })).toHaveAttribute('aria-selected', 'true');
  });
});
