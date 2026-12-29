import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { type ReactElement, useMemo, useState } from 'react';

import { TerminalShell } from '../components/TerminalShell';
import {
    fetchAnalytics,
    fetchApprovals,
    fetchHealth,
    fetchProjects,
    fetchRuns,
    fetchRuntimeStatus,
} from '../lib/api-client';
import { formatCacheHit, formatDurationMs, formatTokenCount } from '../lib/format';
import { useEventStream } from '../lib/sse-client';
import { type RatioMetricView, type UsageAggregateGroup } from '../lib/types';

type AnalyticsWindow = 'today' | '7d' | '30d';
type BreakdownDimension = 'agent' | 'role' | 'task' | 'run' | 'project';

// Parses a decimal token string to a non-negative finite number for bar scaling.
function parseTokenNumber(raw: string | null | undefined): number {
    if (typeof raw !== 'string' || !/^\d+$/.test(raw)) {
        return 0;
    }
    const val = Number(raw);
    return Number.isFinite(val) ? val : 0;
}

// Formats a RatioMetricView showing its explicit denominator and N/A when denominator is 0.
function formatRatioWithDenom(metric: RatioMetricView, suffix = ''): string {
    const base = `${String(metric.numerator)}/${String(metric.denominator)}`;
    if (metric.denominator === 0 || metric.rate === null || metric.rate === undefined) {
        return suffix ? `${base}${suffix} · N/A` : `${base} · N/A`;
    }
    const pct = `${String(Math.round(metric.rate * 100))}%`;
    return suffix ? `${base}${suffix} · ${pct}` : `${base} · ${pct}`;
}

// Renders Screen 08 Analytics matching Analytics.dc.html and Spec §6.2.
export function AnalyticsPage(): ReactElement {
    const queryClient = useQueryClient();
    useEventStream(true);

    const browserTz = useMemo(() => Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC', []);

    const [windowRange, setWindowRange] = useState<AnalyticsWindow>('today');
    const [scopeValue, setScopeValue] = useState<string>('all');
    const [dimension, setDimension] = useState<BreakdownDimension>('agent');

    const healthQuery = useQuery({ queryKey: ['health'], queryFn: fetchHealth });
    const runtimeQuery = useQuery({ queryKey: ['runtime'], queryFn: fetchRuntimeStatus });
    const approvalsQuery = useQuery({
        queryKey: ['approvals', 'PENDING'],
        queryFn: () => fetchApprovals('PENDING'),
    });
    const projectsQuery = useQuery({ queryKey: ['projects'], queryFn: fetchProjects });
    const runsQuery = useQuery({ queryKey: ['runs'], queryFn: () => fetchRuns() });

    const scopeParams = useMemo(() => {
        if (scopeValue.startsWith('run:')) {
            return { runId: scopeValue.slice(4) };
        }
        if (scopeValue.startsWith('project:')) {
            return { projectId: scopeValue.slice(8) };
        }
        return {};
    }, [scopeValue]);

    const analyticsQuery = useQuery({
        queryKey: ['analytics', windowRange, scopeValue, browserTz],
        queryFn: () =>
            fetchAnalytics({
                window: windowRange,
                tz: browserTz,
                ...scopeParams,
            }),
    });

    const data = analyticsQuery.data;

    const maxBarTotal = useMemo(() => {
        if (!data || data.turnBars.length === 0) {
            return 1;
        }
        return Math.max(1, ...data.turnBars.map((bar) => parseTokenNumber(bar.totalTokens)));
    }, [data]);

    const breakdownGroups: readonly UsageAggregateGroup[] = useMemo(() => {
        if (!data) {
            return [];
        }
        switch (dimension) {
            case 'agent':
                return data.byAgent;
            case 'role':
                return data.byRole;
            case 'task':
                return data.byTask;
            case 'run':
                return data.byRun;
            case 'project':
                return data.byProject;
        }
    }, [data, dimension]);

    const process = data?.processMetrics;
    const approvalLoad = process?.approvalLoad;

    return (
        <TerminalShell
            routePath="/analytics"
            activeNav="analytics"
            health={healthQuery.data}
            runtime={runtimeQuery.data}
            pendingApprovalCount={(approvalsQuery.data ?? []).length}
            modeLabel="ANALYTICS"
            footerCounters={
                data
                    ? [
                          `scope ${data.scopeLabel} · ${data.window}`,
                          `coverage ${String(data.coverage.fullTurns)}/${String(data.coverage.totalTurns)} turns full`,
                      ]
                    : [`window ${windowRange}`]
            }
            headerActions={
                <div className="dc-flex-row dc-gap-8">
                    <div className="dc-toggle-group" role="group" aria-label="Time window">
                        {(['today', '7d', '30d'] as const).map((win) => (
                            <button
                                key={win}
                                type="button"
                                className={
                                    windowRange === win
                                        ? 'dc-toggle-btn dc-toggle-btn-active'
                                        : 'dc-toggle-btn'
                                }
                                onClick={() => {
                                    setWindowRange(win);
                                }}
                            >
                                {win}
                            </button>
                        ))}
                    </div>
                    <label className="dc-flex-row dc-gap-6 dc-dim">
                        <span>scope:</span>
                        <select
                            aria-label="scope"
                            className="dc-select dc-input-sm"
                            value={scopeValue}
                            onChange={(event) => {
                                setScopeValue(event.target.value);
                            }}
                        >
                            <option value="all">all</option>
                            {(runsQuery.data ?? []).map((run) => (
                                <option key={run.id} value={`run:${run.id}`}>
                                    run: {run.id}
                                </option>
                            ))}
                            {(projectsQuery.data ?? []).map((proj) => (
                                <option key={proj.id} value={`project:${proj.id}`}>
                                    project: {proj.name}
                                </option>
                            ))}
                        </select>
                    </label>
                </div>
            }
            onEmergencyStopComplete={() => {
                void queryClient.invalidateQueries({ queryKey: ['health'] });
            }}
        >
            {analyticsQuery.isLoading ? (
                <div className="dc-dim">loading analytics...</div>
            ) : analyticsQuery.isError ? (
                <div className="dc-alert-inverse" role="alert">
                    <b>[ANALYTICS ERROR]</b>{' '}
                    {analyticsQuery.error instanceof Error
                        ? analyticsQuery.error.message
                        : 'Failed to load analytics.'}
                </div>
            ) : data !== undefined && process !== undefined && approvalLoad !== undefined ? (
                <>
                    {approvalLoad.policyReviewSuggested ? (
                        <div className="dc-banner-warn" role="status">
                            <div>
                                <b>[POLICY REVIEW SUGGESTED]</b>{' '}
                                {approvalLoad.policyReviewReason ??
                                    'High approval allow rate (>95%) with fast response (<3s) across >=20 requests.'}
                            </div>
                            <div className="dc-dim dc-text-12">
                                advisory only — no automatic policy change was applied. review rules
                                in{' '}
                                <Link to="/settings" className="dc-underline">
                                    10 settings
                                </Link>
                                .
                            </div>
                        </div>
                    ) : null}

                    <section>
                        <div className="dc-flex-between dc-gap-8">
                            <span className="dc-dim">
                                ── tokens per turn (full coverage only) ──
                            </span>
                            <span className="dc-dim">
                                <span className="dc-legend-cached" /> cached{' '}
                                <span className="dc-legend-uncached" /> uncached{' '}
                                <span className="dc-legend-output" /> output · reasoning ⊂ output,
                                not stacked
                            </span>
                        </div>

                        {data.turnBars.length === 0 ? (
                            <div className="dc-box dc-dim dc-mt-10">
                                no full-coverage turns recorded in this window.
                            </div>
                        ) : (
                            <div className="dc-flex-col dc-gap-8 dc-mt-10">
                                {data.turnBars.map((bar) => {
                                    const cachedVal = parseTokenNumber(bar.cachedInputTokens);
                                    const uncachedVal = parseTokenNumber(bar.uncachedInputTokens);
                                    const outputVal = parseTokenNumber(bar.outputTokens);
                                    const cachedPct = (cachedVal / maxBarTotal) * 100;
                                    const uncachedPct = (uncachedVal / maxBarTotal) * 100;
                                    const outputPct = (outputVal / maxBarTotal) * 100;
                                    return (
                                        <div key={bar.turnId} className="dc-bar-row">
                                            <span>
                                                {bar.label}{' '}
                                                {bar.turnStatus === 'FAILED' ? '✕ ' : ''}
                                                {bar.usageStatus === 'live' ? '· live ' : ''}
                                                {bar.lowCacheHit ? (
                                                    <span className="dc-accent">↓cache</span>
                                                ) : null}
                                            </span>
                                            <div className="dc-bar-track">
                                                <div
                                                    className="dc-bar-cached"
                                                    style={{ width: `${cachedPct.toFixed(2)}%` }}
                                                />
                                                <div
                                                    className="dc-bar-uncached"
                                                    style={{ width: `${uncachedPct.toFixed(2)}%` }}
                                                />
                                                <div
                                                    className="dc-bar-output"
                                                    style={{ width: `${outputPct.toFixed(2)}%` }}
                                                />
                                            </div>
                                            <span className="dc-num">
                                                {formatTokenCount(bar.totalTokens)}
                                            </span>
                                        </div>
                                    );
                                })}
                            </div>
                        )}

                        <div className="dc-dim dc-mt-10">
                            excluded: {String(data.excludedPartialCount)} partial,{' '}
                            {String(data.excludedUnknownCount)} unknown ·{' '}
                            <Link to="/usage" className="dc-underline">
                                see history
                            </Link>
                        </div>
                    </section>

                    <div className="dc-flex-row-start dc-gap-28">
                        <section className="dc-flex-panel-wide">
                            <div className="dc-flex-between dc-gap-8">
                                <span className="dc-dim">── by {dimension} ──</span>
                                <div
                                    className="dc-toggle-group"
                                    role="group"
                                    aria-label="Breakdown dimension"
                                >
                                    {(['agent', 'role', 'task', 'run', 'project'] as const).map(
                                        (dim) => (
                                            <button
                                                key={dim}
                                                type="button"
                                                className={
                                                    dimension === dim
                                                        ? 'dc-toggle-btn dc-toggle-btn-active dc-btn-sm'
                                                        : 'dc-toggle-btn dc-btn-sm'
                                                }
                                                onClick={() => {
                                                    setDimension(dim);
                                                }}
                                            >
                                                {dim}
                                            </button>
                                        ),
                                    )}
                                </div>
                            </div>

                            {breakdownGroups.length === 0 ? (
                                <div className="dc-box dc-dim dc-mt-6">
                                    no grouped usage entries in this window.
                                </div>
                            ) : (
                                <div className="dc-table-wrap dc-mt-6">
                                    <table className="dc-table">
                                        <thead>
                                            <tr>
                                                <th>{dimension.toUpperCase()}</th>
                                                <th className="dc-num">TURNS</th>
                                                <th className="dc-num">TOTAL</th>
                                                <th className="dc-num">CACHE</th>
                                                <th>COVERAGE</th>
                                            </tr>
                                        </thead>
                                        <tbody>
                                            {breakdownGroups.map((group) => (
                                                <tr key={group.groupKey}>
                                                    <td>{group.groupLabel}</td>
                                                    <td className="dc-num">
                                                        {String(group.turnsCount)}
                                                    </td>
                                                    <td
                                                        className={`dc-num${group.totals.totalTokens === null ? ' dc-dim' : ''}`}
                                                    >
                                                        {group.totals.totalTokens === null
                                                            ? 'unknown'
                                                            : formatTokenCount(
                                                                  group.totals.totalTokens,
                                                              )}
                                                    </td>
                                                    <td
                                                        className={`dc-num${group.totals.weightedCacheHitRate === null ? ' dc-dim' : ''}`}
                                                    >
                                                        {group.totals.totalTokens === null
                                                            ? '—'
                                                            : formatCacheHit(
                                                                  group.totals.weightedCacheHitRate,
                                                              )}
                                                    </td>
                                                    <td>{group.coverageLabel}</td>
                                                </tr>
                                            ))}
                                        </tbody>
                                    </table>
                                </div>
                            )}

                            <div className="dc-dim dc-mt-6">
                                token counts are not a ranking of agent quality
                            </div>
                        </section>

                        <section className="dc-flex-panel">
                            <div className="dc-dim">── process ──</div>
                            <div className="dc-kv-process dc-mt-6">
                                <span>queue wait p50 / p95</span>
                                <span>
                                    {formatDurationMs(process.queueWaitP50Ms)} /{' '}
                                    {formatDurationMs(process.queueWaitP95Ms)}
                                </span>
                                <span>approval wait median / max</span>
                                <span>
                                    {formatDurationMs(process.approvalWaitMedianMs)} /{' '}
                                    {formatDurationMs(process.approvalWaitMaxMs)}
                                </span>
                                <span>approval load</span>
                                <span>
                                    {String(approvalLoad.requestsCount)} req · allow{' '}
                                    {formatCacheHit(approvalLoad.allowRate)}
                                </span>
                                <span>retries</span>
                                <span>{String(process.retriesCount)}</span>
                                <span>gate pass rate</span>
                                <span>{formatRatioWithDenom(process.gatePassRate)}</span>
                                <span>integration conflicts</span>
                                <span>
                                    {String(process.integrationConflictRate.numerator)}/
                                    {String(process.integrationConflictRate.denominator)} snapshots
                                </span>
                                <span>accepted ratio</span>
                                <span>
                                    {String(process.acceptedRatio.numerator)}/
                                    {String(process.acceptedRatio.denominator)} terminal required
                                </span>
                                <span>rate limit 5h</span>
                                <span>
                                    {process.rateLimitFiveHourUsedPercent !== null &&
                                    process.rateLimitFiveHourUsedPercent !== undefined
                                        ? `${String(Math.round(process.rateLimitFiveHourUsedPercent))}% used · fresh ${
                                              process.rateLimitFreshnessSeconds !== null &&
                                              process.rateLimitFreshnessSeconds !== undefined
                                                  ? `${String(process.rateLimitFreshnessSeconds)}s`
                                                  : 'N/A'
                                          }`
                                        : 'N/A'}
                                </span>
                            </div>
                            <div className="dc-dim dc-mt-6">
                                every ratio shows its denominator · 0 denominator → N/A
                            </div>
                        </section>
                    </div>
                </>
            ) : null}
        </TerminalShell>
    );
}
