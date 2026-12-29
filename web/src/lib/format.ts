// Formats integer token counts (stored as decimal strings) with thousands separators.
// Missing values return 'N/A', never '0' (Spec INV-09 & §16.4).
export function formatTokenCount(
    value: string | number | null | undefined,
    footnoteSuffix?: string,
): string {
    if (value === null || value === undefined) {
        return footnoteSuffix ? `N/A ${footnoteSuffix}` : 'N/A';
    }

    const raw = typeof value === 'number' ? String(Math.trunc(value)) : value.trim();
    if (!/^-?\d+$/.test(raw)) {
        return footnoteSuffix ? `N/A ${footnoteSuffix}` : 'N/A';
    }

    const isNegative = raw.startsWith('-');
    const digits = isNegative ? raw.slice(1) : raw;
    const grouped = digits.replace(/\B(?=(\d{3})+(?!\d))/g, ',');
    return isNegative ? `-${grouped}` : grouped;
}

// Formats a fractional or percentage ratio as a one-decimal percentage, or 'N/A' when absent.
export function formatCacheHit(ratio: number | null | undefined): string {
    if (ratio === null || ratio === undefined || !Number.isFinite(ratio)) {
        return 'N/A';
    }
    const percent = ratio <= 1 ? ratio * 100 : ratio;
    return `${percent.toFixed(1)}%`;
}

// Formats a short local clock timestamp in the user's local timezone.
export function formatLocalClock(date: Date): string {
    return date.toLocaleTimeString([], {
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
        hour12: false,
    });
}

// Formats an ISO UTC timestamp as HH:MM:SS for event logs.
export function formatEventTime(isoTimestamp: string): string {
    const parsed = new Date(isoTimestamp);
    if (Number.isNaN(parsed.getTime())) {
        return '--:--:--';
    }
    return formatLocalClock(parsed);
}

// Formats a millisecond duration into compact terminal units (e.g. 41s, 18m, 2h04m), or N/A.
export function formatDurationMs(ms: number | null | undefined): string {
    if (ms === null || ms === undefined || !Number.isFinite(ms) || ms < 0) {
        return 'N/A';
    }
    const totalSeconds = Math.floor(ms / 1000);
    if (totalSeconds < 60) {
        return `${String(totalSeconds)}s`;
    }
    const totalMinutes = Math.floor(totalSeconds / 60);
    if (totalMinutes < 60) {
        return `${String(totalMinutes)}m`;
    }
    const hours = Math.floor(totalMinutes / 60);
    const remMinutes = totalMinutes % 60;
    return `${String(hours)}h${String(remMinutes).padStart(2, '0')}m`;
}

// Renders a 20-character monospace quota progress bar or N/A when quota percent is absent.
export function formatQuotaBar(usedPercent: number | null | undefined): string {
    if (usedPercent === null || usedPercent === undefined || !Number.isFinite(usedPercent)) {
        return '[N/A]';
    }
    const clamped = Math.max(0, Math.min(100, usedPercent));
    const width = 20;
    const filled = Math.round((clamped / 100) * width);
    return `[${'█'.repeat(filled)}${'░'.repeat(width - filled)}]`;
}
