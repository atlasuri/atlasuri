import * as React from 'react';

export function readPreference<T>(key: string, fallback: T, accepts: (value: unknown) => value is T): T {
  try {
    const stored = localStorage.getItem(key);
    if (stored === null) return fallback;
    const parsed: unknown = JSON.parse(stored);
    return accepts(parsed) ? parsed : fallback;
  } catch {
    return fallback;
  }
}

export function writePreference(key: string, value: unknown) {
  try {
    localStorage.setItem(key, JSON.stringify(value));
  } catch {
    // The UI remains usable when browser storage is unavailable.
  }
}

export const isText = (value: unknown): value is string => typeof value === 'string';
export const isBoolean = (value: unknown): value is boolean => typeof value === 'boolean';

export function oneOf<T extends string>(...options: T[]) {
  return (value: unknown): value is T => options.some((option) => option === value);
}

export function usePreference<T>(key: string, fallback: T, accepts: (value: unknown) => value is T) {
  const [value, setValue] = React.useState(() => readPreference(key, fallback, accepts));
  React.useEffect(() => writePreference(key, value), [key, value]);
  return [value, setValue] as const;
}
