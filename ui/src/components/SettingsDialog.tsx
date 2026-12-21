import { Button } from '@/components/ui/button';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { Switch } from '@/components/ui/switch';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { DEFAULT_SETTINGS, FONT_SCALES, type UiSettings } from '@/lib/uiSettings';

const selectClass = 'h-9 rounded-md border border-input bg-background px-2 text-sm';

export function SettingsDialog({ open, onOpenChange, settings, onChange }: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  settings: UiSettings;
  onChange: (value: UiSettings) => void;
}) {
  function update<K extends keyof UiSettings>(key: K, value: UiSettings[K]) {
    onChange({ ...settings, [key]: value });
  }
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="w-[min(94vw,34rem)] max-w-none max-h-[90dvh] overflow-y-auto">
        <DialogHeader>
          <DialogTitle>Settings</DialogTitle>
          <DialogDescription>Preview display changes on this page. Your browser saves changes as you make them.</DialogDescription>
        </DialogHeader>
        <Tabs defaultValue="general">
          <TabsList><TabsTrigger value="general">General</TabsTrigger></TabsList>
          <TabsContent value="general" className="grid gap-4 pt-2 sm:grid-cols-2">
            <label className="grid gap-1 text-sm">Theme
              <select className={selectClass} value={settings.theme}
                onChange={(event) => update('theme', event.target.value as UiSettings['theme'])}>
                <option value="light">Light</option><option value="dark">Dark</option><option value="system">System</option>
              </select>
            </label>
            <label className="grid gap-1 text-sm">Text size
              <select className={selectClass} value={settings.uiScale} onChange={(event) => update('uiScale', Number(event.target.value))}>
                {FONT_SCALES.map((scale) => <option key={scale} value={scale}>{scale}%</option>)}
              </select>
            </label>
            <label className="grid gap-1 text-sm">Interface font
              <select className={selectClass} value={settings.sans} onChange={(event) => update('sans', event.target.value as UiSettings['sans'])}>
                <option value="system">System UI</option><option value="humanist">Humanist</option><option value="geometric">Geometric</option>
              </select>
            </label>
            <label className="grid gap-1 text-sm">Code font
              <select className={selectClass} value={settings.mono} onChange={(event) => update('mono', event.target.value as UiSettings['mono'])}>
                <option value="system">System monospace</option><option value="terminal">Courier</option>
              </select>
            </label>
            <label className="grid gap-1 text-sm sm:col-span-2">Code and payload size
              <input type="range" min={80} max={140} step={5} value={settings.codeScale}
                aria-valuetext={`${settings.codeScale}%`} onChange={(event) => update('codeScale', Number(event.target.value))} />
              <output>{settings.codeScale}%</output>
            </label>
            <label className="grid gap-1 text-sm">Table density
              <select className={selectClass} value={settings.density} onChange={(event) => update('density', event.target.value as UiSettings['density'])}>
                <option value="comfortable">Comfortable</option><option value="compact">Compact</option>
              </select>
            </label>
            <label className="flex items-center justify-between gap-2 text-sm">
              Align numbers
              <Switch aria-label="Align numbers" checked={settings.tabular} onCheckedChange={(checked) => update('tabular', checked)} />
            </label>
          </TabsContent>
        </Tabs>
        <DialogFooter>
          <Button type="button" variant="outline" onClick={() => onChange(DEFAULT_SETTINGS)}>Reset to Defaults</Button>
          <Button type="button" onClick={() => onOpenChange(false)}>Done</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
