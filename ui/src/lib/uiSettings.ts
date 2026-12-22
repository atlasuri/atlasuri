import * as React from 'react';
import { readPreference, writePreference } from '@/lib/preferences';

export const FONT_SCALES = [90, 100, 108, 115] as const;
export const SANS_FONTS = {
  system: 'system-ui, -apple-system, "Segoe UI", sans-serif',
  humanist: 'Segoe UI, Calibri, "Trebuchet MS", sans-serif',
  geometric: 'Avenir, Futura, "Century Gothic", sans-serif',
} as const;
export const MONO_FONTS = {
  system: 'ui-monospace, SFMono-Regular, Menlo, Consolas, monospace',
  terminal: '"Courier New", Courier, monospace',
} as const;

export interface UiSettings {
  theme: 'light' | 'dark' | 'system';
  uiScale: number;
  codeScale: number;
  sans: keyof typeof SANS_FONTS;
  mono: keyof typeof MONO_FONTS;
  tabular: boolean;
  density: 'compact' | 'comfortable';
}

export const DEFAULT_SETTINGS: UiSettings = {
  theme: 'dark', uiScale: 100, codeScale: 100, sans: 'system', mono: 'system',
  tabular: true, density: 'comfortable',
};

export function normalizeUiSettings(value: unknown): UiSettings {
  const raw = value && typeof value === 'object' && !Array.isArray(value)
    ? value as Record<string, unknown>
    : {};
  return {
    theme: raw.theme === 'light' || raw.theme === 'system' ? raw.theme : 'dark',
    uiScale: FONT_SCALES.find((size) => size === raw.uiScale) ?? 100,
    codeScale: typeof raw.codeScale === 'number' && Number.isFinite(raw.codeScale) &&
      raw.codeScale >= 80 && raw.codeScale <= 140 ? raw.codeScale : 100,
    sans: raw.sans === 'humanist' || raw.sans === 'geometric' ? raw.sans : 'system',
    mono: raw.mono === 'terminal' ? 'terminal' : 'system',
    tabular: typeof raw.tabular === 'boolean' ? raw.tabular : true,
    density: raw.density === 'compact' ? 'compact' : 'comfortable',
  };
}

function loadSettings() {
  const stored = readPreference<unknown>('atlasuri-ui-settings', null, (value): value is object =>
    !!value && typeof value === 'object' && !Array.isArray(value));
  if (stored) return normalizeUiSettings(stored);
  try {
    if (localStorage.getItem('atlasuri-ui-settings') === null && localStorage.getItem('atlasuri-theme') === 'light') {
      return { ...DEFAULT_SETTINGS, theme: 'light' } as UiSettings;
    }
  } catch {
    // Use defaults when storage is unavailable.
  }
  return DEFAULT_SETTINGS;
}

export function useUiSettings() {
  const [settings, setSettings] = React.useState(loadSettings);
  const [prefersDark, setPrefersDark] = React.useState(() =>
    typeof matchMedia === 'function' ? matchMedia('(prefers-color-scheme: dark)').matches : true);
  React.useEffect(() => {
    if (typeof matchMedia !== 'function') return;
    const media = matchMedia('(prefers-color-scheme: dark)');
    const update = () => setPrefersDark(media.matches);
    media.addEventListener('change', update);
    update();
    return () => media.removeEventListener('change', update);
  }, []);
  const theme = settings.theme === 'system' ? prefersDark ? 'dark' : 'light' : settings.theme;
  React.useEffect(() => {
    const root = document.documentElement;
    root.classList.toggle('dark', theme === 'dark');
    root.dataset.theme = theme;
    root.dataset.tableDensity = settings.density;
    root.style.setProperty('--ui-font-scale', String(settings.uiScale / 100));
    root.style.setProperty('--code-font-scale', String(settings.codeScale / 100));
    root.style.setProperty('--ui-font-sans', SANS_FONTS[settings.sans]);
    root.style.setProperty('--ui-font-mono', MONO_FONTS[settings.mono]);
    root.style.setProperty('--ui-numeric-variant', settings.tabular ? 'tabular-nums' : 'normal');
    writePreference('atlasuri-ui-settings', settings);
  }, [settings, theme]);
  return { settings, setSettings, theme };
}
