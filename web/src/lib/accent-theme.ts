import { type AccentTheme } from './types';

const STORAGE_KEY = 'diacheirisi.accent';
const VALID_THEMES: readonly AccentTheme[] = ['mono', 'phosphor', 'amber'];

// Reads the persisted accent theme or falls back to monochrome ('mono').
export function readStoredAccentTheme(): AccentTheme {
    try {
        const value = window.localStorage.getItem(STORAGE_KEY);
        if (value === 'mono' || value === 'phosphor' || value === 'amber') {
            return value;
        }
    } catch {
        // Ignore storage restrictions in private or sandboxed environments.
    }
    return 'mono';
}

// Applies the selected accent theme attribute to the document root and stores it locally.
export function applyAccentTheme(theme: AccentTheme): void {
    document.documentElement.dataset.accent = theme;
    try {
        window.localStorage.setItem(STORAGE_KEY, theme);
    } catch {
        // Ignore storage restrictions in private or sandboxed environments.
    }
}

// Returns the next accent theme in rotation (#e6e6e6 -> #33ff88 -> #ffb000).
export function getNextAccentTheme(current: AccentTheme): AccentTheme {
    const currentIndex = VALID_THEMES.indexOf(current);
    const nextIndex = (currentIndex + 1) % VALID_THEMES.length;
    return VALID_THEMES[nextIndex] ?? 'mono';
}
