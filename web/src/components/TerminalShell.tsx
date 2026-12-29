import { Link } from '@tanstack/react-router';
import { useQuery } from '@tanstack/react-query';
import { type ReactElement, type ReactNode, useEffect, useState } from 'react';

import { applyAccentTheme, getNextAccentTheme, readStoredAccentTheme } from '../lib/accent-theme';
import {
    fetchAlerts,
    fetchNotificationsState,
    reenableControl,
    triggerEmergencyStop,
} from '../lib/api-client';
import { formatLocalClock, formatTokenCount } from '../lib/format';
import { type AccentTheme, type HealthResponse, type RuntimeStatusResponse } from '../lib/types';
import { ConfirmDialog } from './ConfirmDialog';
import { StateGlyph } from './StateGlyph';

export interface NavContextItem {
    label: string;
    selected?: boolean;
    dim?: boolean;
    to?: string;
    onSelect?: () => void;
}

export interface TerminalShellProps {
    routePath: string;
    activeNav:
        | 'overview'
        | 'runs'
        | 'agents'
        | 'approvals'
        | 'plan'
        | 'review'
        | 'usage'
        | 'analytics'
        | 'setup'
        | 'projects'
        | 'settings';
    health?: HealthResponse | undefined;
    runtime?: RuntimeStatusResponse | undefined;
    pendingApprovalCount?: number | undefined;
    latestSeq?: number | undefined;
    modeLabel: string;
    footerCounters?: string[];
    footerHints?: string;
    contextHeading?: string;
    contextItems?: NavContextItem[];
    headerActions?: ReactNode;
    splitMain?: boolean;
    onEmergencyStopComplete?: () => void;
    children: ReactNode;
}

interface NavDefinition {
    key: TerminalShellProps['activeNav'];
    to: string;
    label: string;
}

const NAV_ITEMS: readonly NavDefinition[] = [
    { key: 'overview', to: '/overview', label: '01 overview' },
    { key: 'runs', to: '/runs', label: '02 runs' },
    { key: 'agents', to: '/agents', label: '03 agents' },
    { key: 'approvals', to: '/approvals', label: '04 approvals' },
    { key: 'plan', to: '/plan', label: '05 plan' },
    { key: 'review', to: '/review', label: '06 review' },
    { key: 'usage', to: '/usage', label: '07 usage' },
    { key: 'analytics', to: '/analytics', label: '08 analytics' },
    { key: 'setup', to: '/setup', label: '09 setup' },
    { key: 'settings', to: '/settings', label: '10 settings' },
];

// Renders the shared monochrome terminal chrome (header, navigation, main body, and status footer).
export function TerminalShell({
    routePath,
    activeNav,
    health,
    runtime,
    pendingApprovalCount = 0,
    latestSeq,
    modeLabel,
    footerCounters = [],
    footerHints,
    contextHeading,
    contextItems = [],
    headerActions,
    splitMain = false,
    onEmergencyStopComplete,
    children,
}: TerminalShellProps): ReactElement {
    const [accentTheme, setAccentTheme] = useState<AccentTheme>(() => readStoredAccentTheme());
    const [clockText, setClockText] = useState<string>(() => formatLocalClock(new Date()));
    const [nowMs, setNowMs] = useState<number>(() => Date.now());
    const [estopConfirmOpen, setEstopConfirmOpen] = useState(false);
    const [estopPending, setEstopPending] = useState(false);
    const [estopError, setEstopError] = useState<string | null>(null);

    const notificationsQuery = useQuery({
        queryKey: ['notifications'],
        queryFn: fetchNotificationsState,
        retry: false,
    });
    const criticalAlertsQuery = useQuery({
        queryKey: ['alerts', 'OPEN', 'CRITICAL'],
        queryFn: () => fetchAlerts({ state: 'OPEN', severity: 'CRITICAL' }),
        retry: false,
    });

    useEffect(() => {
        applyAccentTheme(accentTheme);
    }, [accentTheme]);

    useEffect(() => {
        const timer = window.setInterval(() => {
            setClockText(formatLocalClock(new Date()));
            setNowMs(Date.now());
        }, 1000);
        return () => {
            window.clearInterval(timer);
        };
    }, []);

    // Cycles the terminal accent CSS token (#e6e6e6 -> #33ff88 -> #ffb000).
    function handleCycleAccent(): void {
        setAccentTheme((prev) => getNextAccentTheme(prev));
    }

    // Opens the Emergency Stop confirmation modal.
    function handleOpenEstopDialog(): void {
        setEstopError(null);
        setEstopConfirmOpen(true);
    }

    // Closes the Emergency Stop confirmation modal.
    function handleCancelEstopDialog(): void {
        setEstopConfirmOpen(false);
    }

    // Executes Emergency Stop or re-enable via API and waits for server acknowledgment.
    async function handleConfirmEstop(): Promise<void> {
        setEstopPending(true);
        setEstopError(null);
        try {
            if (health?.emergencyStopActive) {
                await reenableControl('Operator re-enabled admission in web console');
            } else {
                await triggerEmergencyStop('Operator pressed E-STOP in web console');
            }
            setEstopConfirmOpen(false);
            onEmergencyStopComplete?.();
        } catch (err) {
            setEstopConfirmOpen(false);
            setEstopError(err instanceof Error ? err.message : 'Emergency stop request failed.');
        } finally {
            setEstopPending(false);
        }
    }

    const runtimeStatus = health?.status ?? 'disconnected';
    const hostMode = runtime?.hostMode ?? 'stdio-child';
    const quotaPercentLabel =
        runtime?.quotaFiveHourUsedPercent !== null &&
        runtime?.quotaFiveHourUsedPercent !== undefined
            ? `${String(Math.round(runtime.quotaFiveHourUsedPercent))}%`
            : 'N/A';
    const quotaFreshLabel =
        runtime?.quotaFreshnessSeconds !== null && runtime?.quotaFreshnessSeconds !== undefined
            ? `${String(runtime.quotaFreshnessSeconds)}s`
            : 'N/A';
    const openCriticalCount = Math.max(
        notificationsQuery.data?.openCriticalCount ?? 0,
        criticalAlertsQuery.data?.openCriticalCount ?? criticalAlertsQuery.data?.alerts.length ?? 0,
    );
    const snoozedUntil = notificationsQuery.data?.snoozedUntil ?? null;
    const isSnoozed =
        snoozedUntil !== null &&
        !Number.isNaN(Date.parse(snoozedUntil)) &&
        Date.parse(snoozedUntil) > nowMs;

    return (
        <div className="dc-shell">
            <a href="#main-content" className="dc-skip-link">
                skip to main content
            </a>
            <header className="dc-header">
                <div className="dc-header-prompt">
                    <span className="dc-prompt-brand">diacheirisi</span>
                    <span className="dc-dim">@localhost:</span>
                    <span>~{routePath}</span>
                    <span className="dc-dim">$</span>
                    <span className="dc-prompt-cursor" aria-hidden="true">
                        &nbsp;
                    </span>
                </div>

                <div className="dc-header-controls">
                    {openCriticalCount > 0 ? (
                        <Link
                            to="/overview"
                            className="dc-critical-badge"
                            aria-label={`Critical alerts: ${String(openCriticalCount)}`}
                        >
                            [CRITICAL {String(openCriticalCount)}]
                        </Link>
                    ) : null}
                    {isSnoozed ? (
                        <span
                            className="dc-snooze-badge"
                            title={`OS notifications snoozed until ${snoozedUntil}`}
                        >
                            [snoozed]
                        </span>
                    ) : null}
                    <span>
                        <StateGlyph state={runtimeStatus} label={`runtime ${runtimeStatus}`} />{' '}
                        <span className="dc-dim">[{hostMode}]</span>
                    </span>
                    <span className="dc-dim">
                        quota 5h: {quotaPercentLabel} · fresh {quotaFreshLabel}
                    </span>
                    {health?.setupReason ? (
                        <span className="dc-dim">{health.setupReason}</span>
                    ) : null}
                    <button
                        type="button"
                        className="dc-btn-secondary"
                        onClick={handleCycleAccent}
                        aria-label="Switch terminal accent theme"
                    >
                        [ theme: {accentTheme} ]
                    </button>
                    {headerActions}
                    <button
                        type="button"
                        className="dc-btn-primary dc-estop-btn"
                        onClick={handleOpenEstopDialog}
                    >
                        {health?.emergencyStopActive ? '[ RE-ENABLE ]' : '[ E-STOP ]'}
                    </button>
                </div>
            </header>

            {estopError !== null ? (
                <div className="dc-alert-inverse" role="alert">
                    <b>[CONTROL ERROR]</b> {estopError}
                </div>
            ) : null}

            <div className="dc-body">
                <nav aria-label="Main" className="dc-nav">
                    <div className="dc-nav-heading"># navigation</div>
                    {NAV_ITEMS.map((item) => {
                        const isActive = item.key === activeNav;
                        const prefix = isActive ? '> ' : '  ';
                        return (
                            <Link
                                key={item.key}
                                to={item.to}
                                aria-current={isActive ? 'page' : undefined}
                                className={
                                    isActive ? 'dc-nav-link dc-nav-link-active' : 'dc-nav-link'
                                }
                            >
                                {prefix}
                                {item.label}
                                {item.key === 'approvals' && pendingApprovalCount > 0 ? (
                                    <span className={isActive ? undefined : 'dc-accent'}>
                                        {' '}
                                        [{String(pendingApprovalCount)}]
                                    </span>
                                ) : null}
                            </Link>
                        );
                    })}
                    <Link
                        to="/projects"
                        aria-current={activeNav === 'projects' ? 'page' : undefined}
                        className={
                            activeNav === 'projects'
                                ? 'dc-nav-link dc-nav-link-active'
                                : 'dc-nav-link'
                        }
                    >
                        {activeNav === 'projects' ? '> ' : '  '}
                        projects
                    </Link>

                    {contextHeading !== undefined && contextItems.length > 0 ? (
                        <>
                            <div className="dc-nav-heading">{contextHeading}</div>
                            {contextItems.map((ctx) => {
                                const cls = [
                                    'dc-nav-context-item',
                                    ctx.selected ? 'dc-nav-context-selected' : '',
                                    ctx.dim ? 'dc-dim' : '',
                                ]
                                    .filter(Boolean)
                                    .join(' ');
                                if (ctx.to !== undefined) {
                                    return (
                                        <Link key={ctx.label} to={ctx.to} className={cls}>
                                            {ctx.label}
                                        </Link>
                                    );
                                }
                                if (ctx.onSelect !== undefined) {
                                    return (
                                        <button
                                            key={ctx.label}
                                            type="button"
                                            className={`${cls} dc-nav-context-btn`}
                                            onClick={ctx.onSelect}
                                        >
                                            {ctx.label}
                                        </button>
                                    );
                                }
                                return (
                                    <div key={ctx.label} className={cls}>
                                        {ctx.label}
                                    </div>
                                );
                            })}
                        </>
                    ) : null}
                </nav>

                <main
                    id="main-content"
                    tabIndex={-1}
                    className={splitMain ? 'dc-main-split' : 'dc-main'}
                >
                    {children}
                </main>
            </div>

            <footer className="dc-footer">
                <b>{health?.emergencyStopActive ? 'E-STOP ACTIVE' : modeLabel}</b>
                {latestSeq !== undefined ? <span>seq {formatTokenCount(latestSeq)}</span> : null}
                {health !== undefined ? (
                    <span>{health.runtimeConnected ? 'runtime connected' : 'runtime offline'}</span>
                ) : null}
                {footerCounters.map((counter) => (
                    <span key={counter}>{counter}</span>
                ))}
                {footerHints !== undefined ? <span>{footerHints}</span> : null}
                <span className="dc-footer-right">{clockText}</span>
            </footer>

            <ConfirmDialog
                open={estopConfirmOpen}
                title={
                    health?.emergencyStopActive
                        ? 'Re-enable admission after E-STOP?'
                        : 'Trigger global Emergency Stop (E-STOP)?'
                }
                scopeDetail={
                    health?.emergencyStopActive
                        ? 'Restores admission for new turns. Quarantined or interrupted tasks remain unchanged.'
                        : 'Blocks all new admission immediately, interrupts active managed turns, and persists across daemon restarts.'
                }
                confirmLabel={
                    health?.emergencyStopActive ? '[ confirm re-enable ]' : '[ confirm E-STOP ]'
                }
                isPending={estopPending}
                onConfirm={() => {
                    void handleConfirmEstop();
                }}
                onCancel={handleCancelEstopDialog}
            />
        </div>
    );
}
