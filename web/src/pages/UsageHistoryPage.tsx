import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { useVirtualizer } from '@tanstack/react-virtual';
import { type ReactElement, useMemo, useRef, useState } from 'react';

import { StateGlyph } from '../components/StateGlyph';
import { TerminalShell } from '../components/TerminalShell';
import {
    exportPromptUsage,
    fetchAgents,
    fetchApprovals,
    fetchHealth,
    fetchProjects,
    fetchPromptUsageHistory,
    fetchRuns,
    fetchRuntimeStatus,
} from '../lib/api-client';
import { formatCacheHit, formatTokenCount } from '../lib/format';
import { useEventStream } from '../lib/sse-client';
import { type PromptUsageHistoryRow } from '../lib/types';

type TimeWindowOption = 'today' | '7d' | '30d' | 'all';
type SortByOption = 'total' | 'submittedAt' | 'input' | 'cached' | 'output' | 'cache';

// Computes UTC epoch-ms range bounds for the selected time window preset.
function computeTimeBounds(windowOpt: TimeWindowOption): { fromMs?: number; toMs?: number } {
    if (windowOpt === 'all') {
        return {};
    }
    const now = Date.now();
    if (windowOpt === 'today') {
        const start = new Date();
        start.setHours(0, 0, 0, 0);
        return { fromMs: start.getTime(), toMs: now };
    }
    const days = windowOpt === '7d' ? 7 : 30;
    return { fromMs: now - days * 86_400_000, toMs: now };
}

// Triggers a browser file download for exported CSV or JSON text.
function downloadTextFile(filename: string, content: string, mimeType: string): void {
    const blob = new Blob([content], { type: mimeType });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement('a');
    anchor.href = url;
    anchor.download = filename;
    document.body.appendChild(anchor);
    anchor.click();
    anchor.remove();
    URL.revokeObjectURL(url);
}

// Renders Screen 07 Prompt Usage History matching UsageHistory.dc.html and Spec §6.1.
export function UsageHistoryPage(): ReactElement {
    const queryClient = useQueryClient();
    useEventStream(true);

    const browserTz = useMemo(() => Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC', []);

    const [projectId, setProjectId] = useState('');
    const [runId, setRunId] = useState('');
    const [agentId, setAgentId] = useState('');
    const [source, setSource] = useState('');
    const [status, setStatus] = useState('');
    const [timeWindow, setTimeWindow] = useState<TimeWindowOption>('today');
    const [timezone, setTimezone] = useState(browserTz);
    const [sortBy, setSortBy] = useState<SortByOption>('total');
    const [sortDir, setSortDir] = useState<'asc' | 'desc'>('desc');
    const [page, setPage] = useState(1);
    const [selectedPromptId, setSelectedPromptId] = useState<string>('');
    const [exportPending, setExportPending] = useState(false);
    const [exportNotice, setExportNotice] = useState<string | null>(null);
    const [exportError, setExportError] = useState<string | null>(null);

    const healthQuery = useQuery({ queryKey: ['health'], queryFn: fetchHealth });
    const runtimeQuery = useQuery({ queryKey: ['runtime'], queryFn: fetchRuntimeStatus });
    const approvalsQuery = useQuery({
        queryKey: ['approvals', 'PENDING'],
        queryFn: () => fetchApprovals('PENDING'),
    });
    const projectsQuery = useQuery({ queryKey: ['projects'], queryFn: fetchProjects });
    const runsQuery = useQuery({ queryKey: ['runs'], queryFn: () => fetchRuns() });
    const agentsQuery = useQuery({ queryKey: ['agents'], queryFn: fetchAgents });

    const timeBounds = useMemo(() => computeTimeBounds(timeWindow), [timeWindow]);

    const filterParams = useMemo(
        () => ({
            ...(projectId ? { projectId } : {}),
            ...(runId ? { runId } : {}),
            ...(agentId ? { agentId } : {}),
            ...(source ? { source } : {}),
            ...(status ? { status } : {}),
            ...(timeBounds.fromMs !== undefined ? { fromMs: timeBounds.fromMs } : {}),
            ...(timeBounds.toMs !== undefined ? { toMs: timeBounds.toMs } : {}),
            tz: timezone,
            sortBy,
            sortDir,
            page,
            pageSize: 50,
        }),
        [projectId, runId, agentId, source, status, timeBounds, timezone, sortBy, sortDir, page],
    );

    const usageQuery = useQuery({
        queryKey: ['usage', 'prompts', filterParams],
        queryFn: () => fetchPromptUsageHistory(filterParams),
    });

    const rows = usageQuery.data?.rows ?? [];
    const selectedRow: PromptUsageHistoryRow | null =
        rows.find((r) => r.promptId === selectedPromptId) ?? rows[0] ?? null;

    const scrollParentRef = useRef<HTMLDivElement | null>(null);
    const rowVirtualizer = useVirtualizer({
        count: rows.length,
        getScrollElement: () => scrollParentRef.current,
        estimateSize: () => 36,
        overscan: 10,
        initialRect: { width: 1100, height: 460 },
    });

    const virtualItems = rowVirtualizer.getVirtualItems();
    const totalHeight = rowVirtualizer.getTotalSize();
    const paddingTop = virtualItems.length > 0 ? (virtualItems[0]?.start ?? 0) : 0;
    const paddingBottom =
        virtualItems.length > 0
            ? Math.max(0, totalHeight - (virtualItems[virtualItems.length - 1]?.end ?? 0))
            : 0;

    // Exports the active filtered prompt usage ledger as formula-safe CSV or structured JSON.
    async function handleExport(format: 'csv' | 'json'): Promise<void> {
        setExportPending(true);
        setExportError(null);
        setExportNotice(null);
        try {
            const payload = await exportPromptUsage(format, filterParams);
            const filename = format === 'csv' ? 'usage-export.csv' : 'usage-export.json';
            const mime = format === 'csv' ? 'text/csv;charset=utf-8' : 'application/json';
            downloadTextFile(filename, payload, mime);
            setExportNotice(`exported ${filename} (${timezone})`);
        } catch (err) {
            setExportError(err instanceof Error ? err.message : 'Usage export failed.');
        } finally {
            setExportPending(false);
        }
    }

    // Updates sort column or reverses direction when clicking the active sort column.
    function handleChangeSort(nextSort: SortByOption): void {
        if (sortBy === nextSort) {
            setSortDir((prev) => (prev === 'desc' ? 'asc' : 'desc'));
        } else {
            setSortBy(nextSort);
            setSortDir('desc');
        }
        setPage(1);
    }

    const subtotal = usageQuery.data?.knownSubtotal;
    const coverage = usageQuery.data?.coverage;
    const totalCount = usageQuery.data?.totalCount ?? 0;
    const totalPages = usageQuery.data?.totalPages ?? 1;
    const activeTz = usageQuery.data?.timezone ?? timezone;
    const lowCacheThreshold = usageQuery.data?.lowCacheHitWarnPercent ?? 30;
    const sortArrow = sortDir === 'desc' ? '▼' : '▲';

    const tzOptions = useMemo(() => {
        const list = [browserTz, 'UTC', 'Asia/Bangkok', 'America/New_York', 'Europe/London'];
        return Array.from(new Set(list));
    }, [browserTz]);

    // Renders a single 12-column usage history table row with shared/partial/unknown/n/a semantics.
    function renderUsageRow(row: PromptUsageHistoryRow): ReactElement {
        const isSelected = selectedRow?.promptId === row.promptId;
        const isShared = row.sharedTurnUsage;
        const isUnknown = row.usageStatus === 'unknown';
        const isNotApplicable = row.usageStatus === 'not_applicable';
        const isPartial = row.usageStatus === 'partial';
        const usageBadgeLabel = isShared ? 'shared' : isNotApplicable ? 'n/a' : row.usageStatus;

        return (
            <tr
                key={row.promptId}
                className={isSelected ? 'dc-row-selected' : undefined}
                onClick={() => {
                    setSelectedPromptId(row.promptId);
                }}
            >
                <td>{String(row.rowNumber)}</td>
                <td>{row.localTimeLabel}</td>
                <td>
                    {row.agentLabel} · {row.source}
                    {row.inputKind === 'steer' ? ' (steer)' : ''}
                </td>
                <td>{row.promptPreview ?? row.promptId}</td>
                <td>
                    {isShared ? (
                        <span className="dc-dim">↑ same turn</span>
                    ) : isNotApplicable ? (
                        <span className="dc-dim">not sent</span>
                    ) : row.turnStatus ? (
                        <StateGlyph state={row.turnStatus} />
                    ) : (
                        <span className="dc-dim">? UNKNOWN</span>
                    )}
                </td>
                <td>{usageBadgeLabel}</td>
                {isShared ? (
                    <td colSpan={6} className="dc-num dc-dim">
                        counted once in #{String(row.sharedWithRowNumber ?? '?')} · not duplicated
                    </td>
                ) : isUnknown ? (
                    <td colSpan={6} className="dc-num dc-dim">
                        {row.coverageReason ?? 'dispatch outcome unknown · reconciling'} ³
                    </td>
                ) : isNotApplicable ? (
                    <td colSpan={6} className="dc-num dc-dim">
                        {row.coverageReason ?? 'rejected at admission'}
                    </td>
                ) : (
                    <>
                        <td className="dc-num">{formatTokenCount(row.breakdown?.inputTokens)}</td>
                        <td
                            className={`dc-num${isPartial && row.breakdown?.cachedInputTokens === null ? ' dc-dim' : ''}`}
                        >
                            {isPartial && row.breakdown?.cachedInputTokens === null
                                ? 'N/A ²'
                                : formatTokenCount(row.breakdown?.cachedInputTokens)}
                        </td>
                        <td
                            className={`dc-num${row.breakdown?.uncachedInputTokens === null ? ' dc-dim' : ''}`}
                        >
                            {formatTokenCount(row.breakdown?.uncachedInputTokens)}
                        </td>
                        <td className="dc-num">{formatTokenCount(row.breakdown?.outputTokens)}</td>
                        <td className="dc-num">{formatTokenCount(row.breakdown?.totalTokens)}</td>
                        <td className="dc-num">
                            {formatCacheHit(row.breakdown?.cacheHitRate)}
                            {row.lowCacheHit ? <span className="dc-accent"> ↓</span> : null}
                        </td>
                    </>
                )}
            </tr>
        );
    }

    const renderedRows =
        virtualItems.length > 0
            ? virtualItems.map((virtualRow) => {
                  const row = rows[virtualRow.index];
                  return row !== undefined ? renderUsageRow(row) : null;
              })
            : rows.map((row) => renderUsageRow(row));

    return (
        <TerminalShell
            routePath="/usage/prompts"
            activeNav="usage"
            health={healthQuery.data}
            runtime={runtimeQuery.data}
            pendingApprovalCount={(approvalsQuery.data ?? []).length}
            modeLabel="USAGE"
            footerCounters={[
                `${formatTokenCount(totalCount)} prompts`,
                `page ${String(page)}/${String(totalPages)}`,
                `times in ${activeTz} · stored UTC`,
            ]}
            headerActions={
                <>
                    <button
                        type="button"
                        className="dc-btn-secondary"
                        disabled={exportPending}
                        onClick={() => {
                            void handleExport('csv');
                        }}
                    >
                        [ export csv ]
                    </button>
                    <button
                        type="button"
                        className="dc-btn-secondary"
                        disabled={exportPending}
                        onClick={() => {
                            void handleExport('json');
                        }}
                    >
                        [ export json ]
                    </button>
                </>
            }
            onEmergencyStopComplete={() => {
                void queryClient.invalidateQueries({ queryKey: ['health'] });
            }}
        >
            {exportNotice !== null ? <div className="dc-box">{exportNotice}</div> : null}
            {exportError !== null ? (
                <div className="dc-alert-inverse" role="alert">
                    <b>[EXPORT ERROR]</b> {exportError}
                </div>
            ) : null}

            <form
                className="dc-filter-bar"
                onSubmit={(event) => {
                    event.preventDefault();
                }}
            >
                <label className="dc-flex-col dc-gap-4 dc-dim">
                    project
                    <select
                        aria-label="project"
                        className="dc-select dc-input-sm"
                        value={projectId}
                        onChange={(event) => {
                            setProjectId(event.target.value);
                            setPage(1);
                        }}
                    >
                        <option value="">all</option>
                        {(projectsQuery.data ?? []).map((proj) => (
                            <option key={proj.id} value={proj.id}>
                                {proj.name}
                            </option>
                        ))}
                    </select>
                </label>

                <label className="dc-flex-col dc-gap-4 dc-dim">
                    run
                    <select
                        aria-label="run"
                        className="dc-select dc-input-sm"
                        value={runId}
                        onChange={(event) => {
                            setRunId(event.target.value);
                            setPage(1);
                        }}
                    >
                        <option value="">all</option>
                        {(runsQuery.data ?? []).map((run) => (
                            <option key={run.id} value={run.id}>
                                {run.id}
                            </option>
                        ))}
                    </select>
                </label>

                <label className="dc-flex-col dc-gap-4 dc-dim">
                    agent
                    <select
                        aria-label="agent"
                        className="dc-select dc-input-sm"
                        value={agentId}
                        onChange={(event) => {
                            setAgentId(event.target.value);
                            setPage(1);
                        }}
                    >
                        <option value="">all</option>
                        {(agentsQuery.data ?? []).map((agt) => (
                            <option key={agt.id} value={agt.id}>
                                {agt.logicalName}
                            </option>
                        ))}
                    </select>
                </label>

                <label className="dc-flex-col dc-gap-4 dc-dim">
                    source
                    <select
                        aria-label="source"
                        className="dc-select dc-input-sm"
                        value={source}
                        onChange={(event) => {
                            setSource(event.target.value);
                            setPage(1);
                        }}
                    >
                        <option value="">all</option>
                        <option value="scheduler">scheduler</option>
                        <option value="user">user</option>
                        <option value="supervisor">supervisor</option>
                        <option value="planner">planner</option>
                        <option value="reviewer">reviewer</option>
                    </select>
                </label>

                <label className="dc-flex-col dc-gap-4 dc-dim">
                    usage status
                    <select
                        aria-label="usage status"
                        className="dc-select dc-input-sm"
                        value={status}
                        onChange={(event) => {
                            setStatus(event.target.value);
                            setPage(1);
                        }}
                    >
                        <option value="">all</option>
                        <option value="final">final</option>
                        <option value="live">live</option>
                        <option value="pending">pending</option>
                        <option value="partial">partial</option>
                        <option value="unknown">unknown</option>
                        <option value="not_applicable">not_applicable</option>
                    </select>
                </label>

                <label className="dc-flex-col dc-gap-4 dc-dim">
                    time
                    <select
                        aria-label="time"
                        className="dc-select dc-input-sm"
                        value={timeWindow}
                        onChange={(event) => {
                            setTimeWindow(event.target.value as TimeWindowOption);
                            setPage(1);
                        }}
                    >
                        <option value="today">today</option>
                        <option value="7d">7d</option>
                        <option value="30d">30d</option>
                        <option value="all">all</option>
                    </select>
                </label>

                <label className="dc-flex-col dc-gap-4 dc-dim">
                    tz
                    <select
                        aria-label="tz"
                        className="dc-select dc-input-sm"
                        value={timezone}
                        onChange={(event) => {
                            setTimezone(event.target.value);
                            setPage(1);
                        }}
                    >
                        {tzOptions.map((tzOpt) => (
                            <option key={tzOpt} value={tzOpt}>
                                {tzOpt}
                            </option>
                        ))}
                    </select>
                </label>

                <label className="dc-flex-col dc-gap-4 dc-dim">
                    sort
                    <select
                        aria-label="sort"
                        className="dc-select dc-input-sm"
                        value={sortBy}
                        onChange={(event) => {
                            handleChangeSort(event.target.value as SortByOption);
                        }}
                    >
                        <option value="total">total {sortArrow}</option>
                        <option value="submittedAt">time {sortArrow}</option>
                        <option value="input">input {sortArrow}</option>
                        <option value="cached">cached {sortArrow}</option>
                        <option value="output">output {sortArrow}</option>
                        <option value="cache">cache {sortArrow}</option>
                    </select>
                </label>
            </form>

            {usageQuery.isLoading ? (
                <div className="dc-dim">loading prompt usage history...</div>
            ) : usageQuery.isError ? (
                <div className="dc-alert-inverse" role="alert">
                    <b>[USAGE ERROR]</b>{' '}
                    {usageQuery.error instanceof Error
                        ? usageQuery.error.message
                        : 'Failed to load prompt usage history.'}
                </div>
            ) : (
                <>
                    <div
                        ref={scrollParentRef}
                        className="dc-virtual-table-scroll"
                        aria-label="Prompt usage history table"
                    >
                        <table className="dc-table dc-table-usage">
                            <thead>
                                <tr>
                                    <th>#</th>
                                    <th>TIME</th>
                                    <th>AGENT · SOURCE</th>
                                    <th>PROMPT</th>
                                    <th>TURN</th>
                                    <th>USAGE</th>
                                    <th className="dc-num">INPUT</th>
                                    <th className="dc-num">CACHED</th>
                                    <th className="dc-num">UNCACHED</th>
                                    <th className="dc-num">OUTPUT</th>
                                    <th className="dc-num">
                                        TOTAL {sortBy === 'total' ? sortArrow : ''}
                                    </th>
                                    <th className="dc-num">CACHE</th>
                                </tr>
                            </thead>
                            <tbody>
                                {rows.length === 0 ? (
                                    <tr>
                                        <td colSpan={12} className="dc-dim">
                                            no prompt usage records match the current filters.
                                        </td>
                                    </tr>
                                ) : (
                                    <>
                                        {paddingTop > 0 ? (
                                            <tr aria-hidden="true">
                                                <td
                                                    colSpan={12}
                                                    style={{ height: paddingTop, padding: 0 }}
                                                />
                                            </tr>
                                        ) : null}
                                        {renderedRows}
                                        {paddingBottom > 0 ? (
                                            <tr aria-hidden="true">
                                                <td
                                                    colSpan={12}
                                                    style={{ height: paddingBottom, padding: 0 }}
                                                />
                                            </tr>
                                        ) : null}
                                    </>
                                )}
                            </tbody>
                        </table>
                    </div>

                    {totalPages > 1 ? (
                        <div className="dc-flex-row dc-gap-8">
                            <button
                                type="button"
                                className="dc-btn-secondary dc-btn-sm"
                                disabled={page <= 1}
                                onClick={() => {
                                    setPage((prev) => Math.max(1, prev - 1));
                                }}
                            >
                                [ prev ]
                            </button>
                            <span className="dc-dim">
                                page {String(page)} / {String(totalPages)}
                            </span>
                            <button
                                type="button"
                                className="dc-btn-secondary dc-btn-sm"
                                disabled={page >= totalPages}
                                onClick={() => {
                                    setPage((prev) => Math.min(totalPages, prev + 1));
                                }}
                            >
                                [ next ]
                            </button>
                        </div>
                    ) : null}

                    {subtotal !== undefined && coverage !== undefined ? (
                        <div className="dc-dashed-divider dc-flex-col dc-gap-4">
                            <div>
                                known subtotal ({String(subtotal.turnCount)} full turns): input{' '}
                                {formatTokenCount(subtotal.inputTokens)} · cached{' '}
                                {formatTokenCount(subtotal.cachedInputTokens)} · uncached{' '}
                                {formatTokenCount(subtotal.uncachedInputTokens)} · output{' '}
                                {formatTokenCount(subtotal.outputTokens)} ·{' '}
                                <b>total {formatTokenCount(subtotal.totalTokens)}</b> · cache{' '}
                                {formatCacheHit(subtotal.weightedCacheHitRate)}
                            </div>
                            <div className="dc-dim">
                                coverage: {String(coverage.totalPrompts)} prompts ·{' '}
                                {String(coverage.totalTurns)} turns · full{' '}
                                {String(coverage.fullTurns)} · partial{' '}
                                {String(coverage.partialTurns)} · unknown{' '}
                                {String(coverage.unknownTurns)} · n/a{' '}
                                {String(coverage.notApplicablePrompts)}
                                {!coverage.isCompleteTotal ? (
                                    <span className="dc-fg"> → this is not a complete total</span>
                                ) : null}
                            </div>
                            <div className="dc-dim dc-text-12">
                                ² cached not reported in this sample · ³ usage appears after
                                reconcile · ↓ cache below {String(lowCacheThreshold)}% alert
                                threshold
                            </div>
                        </div>
                    ) : null}

                    {selectedRow !== null ? (
                        <section
                            className="dc-inspector-panel"
                            aria-label="Usage evidence inspector"
                        >
                            <div className="dc-flex-panel dc-kv-150">
                                <span className="dc-dim">
                                    prompt #{String(selectedRow.rowNumber)}
                                </span>
                                <span>
                                    {selectedRow.promptId} · sha{' '}
                                    {selectedRow.promptHash.slice(0, 12)}
                                </span>
                                <span className="dc-dim">turn</span>
                                <span>
                                    {selectedRow.turnId ?? 'N/A'} · thread{' '}
                                    {selectedRow.threadId ?? 'N/A'} · epoch{' '}
                                    {selectedRow.counterEpoch !== null &&
                                    selectedRow.counterEpoch !== undefined
                                        ? String(selectedRow.counterEpoch)
                                        : 'N/A'}
                                </span>
                                <span className="dc-dim">source</span>
                                <span>{selectedRow.usageSource}</span>
                                <span className="dc-dim">baseline</span>
                                <span>{selectedRow.baselineSampleId ?? 'N/A'}</span>
                                <span className="dc-dim">latest</span>
                                <span>{selectedRow.endSampleId ?? 'N/A'}</span>
                                <span className="dc-dim">revision</span>
                                <span>
                                    usage rev{' '}
                                    {selectedRow.revision !== null &&
                                    selectedRow.revision !== undefined
                                        ? String(selectedRow.revision)
                                        : 'N/A'}{' '}
                                    · {selectedRow.usageStatus}
                                </span>
                            </div>

                            <div className="dc-flex-panel">
                                <div className="dc-dim">preview (redacted)</div>
                                <div className="dc-output">
                                    {selectedRow.promptPreview ?? '(no redacted preview recorded)'}
                                </div>
                                <Link
                                    to="/agents"
                                    className="dc-underline dc-mt-6"
                                    style={{ display: 'inline-block' }}
                                >
                                    open in agent console →
                                </Link>
                            </div>
                        </section>
                    ) : null}
                </>
            )}
        </TerminalShell>
    );
}
