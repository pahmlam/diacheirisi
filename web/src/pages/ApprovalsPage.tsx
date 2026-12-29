import { useQuery, useQueryClient } from '@tanstack/react-query';
import { type ReactElement, useCallback, useEffect, useMemo, useState } from 'react';

import { DisabledControl } from '../components/DisabledControl';
import { TerminalShell } from '../components/TerminalShell';
import {
    decideApproval,
    fetchAnalytics,
    fetchApprovals,
    fetchHealth,
    fetchRuntimeStatus,
} from '../lib/api-client';
import { formatCacheHit, formatDurationMs, formatEventTime } from '../lib/format';
import { useEventStream } from '../lib/sse-client';
import { type ApprovalRecord } from '../lib/types';

// Formats the lifecycle stage highlight for the selected approval request.
function renderLifecycleText(state: ApprovalRecord['state']): string {
    const stages = ['PENDING', 'DECISION_RECORDED', 'SENT', 'RESOLVED'];
    if (state === 'EXPIRED' || state === 'CANCELLED' || state === 'UNKNOWN') {
        return `PENDING → [${state}]`;
    }
    return stages
        .map((stage) => (stage === state ? `[${stage}]` : stage.toLowerCase()))
        .join(' → ');
}

// Renders Screen 04 Approvals matching Approvals.dc.html with keyboard navigation (a/d/j/k).
export function ApprovalsPage(): ReactElement {
    const queryClient = useQueryClient();
    useEventStream(true);

    const healthQuery = useQuery({ queryKey: ['health'], queryFn: fetchHealth });
    const runtimeQuery = useQuery({ queryKey: ['runtime'], queryFn: fetchRuntimeStatus });
    const approvalsQuery = useQuery({
        queryKey: ['approvals'],
        queryFn: () => fetchApprovals(),
    });
    const analyticsQuery = useQuery({
        queryKey: ['analytics', 'today', 'approvals'],
        queryFn: () => fetchAnalytics({ window: 'today' }),
        retry: false,
    });
    const approvalLoad = analyticsQuery.data?.processMetrics.approvalLoad;

    const allApprovals = useMemo(() => approvalsQuery.data ?? [], [approvalsQuery.data]);
    const pending = useMemo(
        () => allApprovals.filter((item) => item.state === 'PENDING'),
        [allApprovals],
    );
    const decided = useMemo(
        () => allApprovals.filter((item) => item.state !== 'PENDING'),
        [allApprovals],
    );

    const [selectedId, setSelectedId] = useState<string>('');
    const [auditReason, setAuditReason] = useState('');
    const [decisionPending, setDecisionPending] = useState(false);
    const [receiptMessage, setReceiptMessage] = useState<string | null>(null);
    const [decisionError, setDecisionError] = useState<string | null>(null);

    const selectedIndex = Math.max(
        0,
        pending.findIndex((item) => item.id === selectedId),
    );
    const activeApproval = pending[selectedIndex] ?? pending[0] ?? null;
    const liveStatusText =
        receiptMessage ??
        (activeApproval !== null
            ? `selected approval ${activeApproval.id}: ${activeApproval.command ?? activeApproval.method}`
            : 'no pending approvals');

    // Submits allow_once or deny for the currently selected pending approval.
    const handleDecision = useCallback(
        async (decision: 'allow_once' | 'deny'): Promise<void> => {
            if (activeApproval === null || decisionPending) {
                return;
            }
            setDecisionPending(true);
            setDecisionError(null);
            setReceiptMessage(null);
            try {
                const updated = await decideApproval(activeApproval.id, {
                    decision,
                    reason: auditReason.trim(),
                });
                setAuditReason('');
                setReceiptMessage(
                    `decision ${decision} recorded for ${updated.id} · state ${updated.state}`,
                );
                await queryClient.invalidateQueries({ queryKey: ['approvals'] });
                await queryClient.invalidateQueries({ queryKey: ['health'] });
                await queryClient.invalidateQueries({ queryKey: ['tasks'] });
            } catch (err) {
                setDecisionError(
                    err instanceof Error ? err.message : 'Failed to submit approval decision.',
                );
            } finally {
                setDecisionPending(false);
            }
        },
        [activeApproval, auditReason, decisionPending, queryClient],
    );

    useEffect(() => {
        // Handles single-key approval shortcuts (j/k move, a allow once, d deny).
        function handleKeyDown(event: KeyboardEvent): void {
            if (event.ctrlKey || event.metaKey || event.altKey) {
                return;
            }
            const target = event.target;
            if (
                target instanceof HTMLInputElement ||
                target instanceof HTMLTextAreaElement ||
                target instanceof HTMLSelectElement ||
                (target instanceof HTMLElement && target.isContentEditable)
            ) {
                return;
            }

            if (pending.length === 0) {
                return;
            }

            if (event.key === 'j' || event.key === 'ArrowDown') {
                event.preventDefault();
                const next = pending[Math.min(pending.length - 1, selectedIndex + 1)];
                if (next) {
                    setSelectedId(next.id);
                }
            } else if (event.key === 'k' || event.key === 'ArrowUp') {
                event.preventDefault();
                const prev = pending[Math.max(0, selectedIndex - 1)];
                if (prev) {
                    setSelectedId(prev.id);
                }
            } else if (event.key === 'a') {
                event.preventDefault();
                void handleDecision('allow_once');
            } else if (event.key === 'd') {
                event.preventDefault();
                void handleDecision('deny');
            }
        }

        window.addEventListener('keydown', handleKeyDown);
        return () => {
            window.removeEventListener('keydown', handleKeyDown);
        };
    }, [handleDecision, pending, selectedIndex]);

    return (
        <TerminalShell
            routePath="/approvals"
            activeNav="approvals"
            health={healthQuery.data}
            runtime={runtimeQuery.data}
            pendingApprovalCount={pending.length}
            modeLabel="APPROVALS"
            splitMain
            footerCounters={[
                `${String(pending.length)} pending`,
                `${String(decided.length)} decided`,
            ]}
            footerHints="keys: a allow · d deny · j/k move"
            onEmergencyStopComplete={() => {
                void queryClient.invalidateQueries({ queryKey: ['approvals'] });
            }}
        >
            {approvalsQuery.isLoading ? (
                <div className="dc-pad-20 dc-dim">loading approvals inbox...</div>
            ) : approvalsQuery.isError ? (
                <div className="dc-pad-20">
                    <div className="dc-alert-inverse" role="alert">
                        <b>[ERROR]</b>{' '}
                        {approvalsQuery.error instanceof Error
                            ? approvalsQuery.error.message
                            : 'Failed to load approvals.'}
                    </div>
                </div>
            ) : (
                <div className="dc-split-pane">
                    <section aria-label="Pending requests" className="dc-pane-list">
                        <div className="dc-dim">── pending ({String(pending.length)}) ──</div>
                        <div className="dc-dim dc-text-12">
                            keys: j/k move · a allow once · d deny
                        </div>
                        {pending.length === 0 ? (
                            <div className="dc-box dc-dim">no pending approvals.</div>
                        ) : (
                            <ul className="dc-approval-list" aria-label="Pending approval requests">
                                {pending.map((item) => {
                                    const isSelected = activeApproval?.id === item.id;
                                    const summaryText = item.command ?? item.method;
                                    return (
                                        <li key={item.id}>
                                            <button
                                                type="button"
                                                aria-pressed={isSelected}
                                                aria-current={isSelected ? 'true' : undefined}
                                                className={
                                                    isSelected
                                                        ? 'dc-approval-item dc-approval-item-selected'
                                                        : 'dc-approval-item'
                                                }
                                                onClick={() => {
                                                    setSelectedId(item.id);
                                                }}
                                            >
                                                <div>
                                                    <b>{isSelected ? '> ' : '  '}</b>
                                                    {summaryText}
                                                </div>
                                                <div className={isSelected ? undefined : 'dc-dim'}>
                                                    {item.threadId} · {item.turnId} ·{' '}
                                                    {formatEventTime(item.createdAt)}
                                                </div>
                                                <div className={isSelected ? undefined : 'dc-dim'}>
                                                    method: {item.method}
                                                </div>
                                            </button>
                                        </li>
                                    );
                                })}
                            </ul>
                        )}

                        <div className="dc-dim dc-mt-14">── decided ──</div>
                        {decided.length === 0 ? (
                            <div className="dc-dim">none yet</div>
                        ) : (
                            decided.slice(0, 10).map((entry) => (
                                <div key={entry.id} className="dc-dim">
                                    {formatEventTime(entry.resolvedAt ?? entry.createdAt)}{' '}
                                    {entry.decision ?? entry.state} {entry.command ?? entry.method}
                                </div>
                            ))
                        )}
                        {approvalLoad !== undefined ? (
                            <div className="dc-dim dc-mt-14">
                                load: {String(approvalLoad.requestsCount)} requests · median{' '}
                                {formatDurationMs(approvalLoad.medianWaitMs)} · allow{' '}
                                {formatCacheHit(approvalLoad.allowRate)}
                            </div>
                        ) : null}
                    </section>

                    <section aria-label="Request detail" className="dc-pane-detail">
                        <div
                            className="dc-sr-only"
                            role="status"
                            aria-live="polite"
                            aria-atomic="true"
                        >
                            {liveStatusText}
                        </div>
                        {approvalLoad?.policyReviewSuggested ? (
                            <div className="dc-banner-warn" role="status">
                                <div>
                                    <b>[POLICY REVIEW SUGGESTED]</b>{' '}
                                    {approvalLoad.policyReviewReason ??
                                        'High approval allow rate (>95%) with fast response (<3s) across >=20 requests.'}
                                </div>
                                <div className="dc-dim dc-text-12">
                                    advisory only — no automatic policy change was applied.
                                </div>
                            </div>
                        ) : null}
                        {receiptMessage !== null ? (
                            <div className="dc-box">{receiptMessage}</div>
                        ) : null}
                        {decisionError !== null ? (
                            <div className="dc-alert-inverse" role="alert">
                                <b>[DECISION ERROR]</b> {decisionError}
                            </div>
                        ) : null}

                        {activeApproval === null ? (
                            <div className="dc-box dc-dim">
                                select a pending approval request to inspect policy details and
                                decide.
                            </div>
                        ) : (
                            <>
                                <div>
                                    <div className="dc-dim">
                                        approval {activeApproval.id} · {activeApproval.method}
                                    </div>
                                    <div className="dc-text-18-bold dc-mt-4">
                                        {activeApproval.command
                                            ? `$ ${activeApproval.command}`
                                            : activeApproval.method}
                                    </div>
                                </div>

                                <div className="dc-kv-150">
                                    <span className="dc-dim">thread / turn</span>
                                    <span>
                                        {activeApproval.threadId} · {activeApproval.turnId}
                                    </span>
                                    <span className="dc-dim">connection</span>
                                    <span>
                                        gen {String(activeApproval.connectionGeneration)} · native{' '}
                                        {activeApproval.nativeRequestId}
                                    </span>
                                    <span className="dc-dim">cwd</span>
                                    <span className="dc-wrap-anywhere">
                                        {activeApproval.cwd ?? 'N/A'}
                                    </span>
                                    <span className="dc-dim">policy ref</span>
                                    <span>{activeApproval.policyDecisionId ?? 'N/A'}</span>
                                </div>

                                <div className="dc-flex-col dc-gap-8">
                                    <div className="dc-dim">
                                        decision (choices supported by runtime)
                                    </div>
                                    <div className="dc-flex-row-start dc-gap-10">
                                        <button
                                            type="button"
                                            className="dc-btn-primary dc-btn-lg"
                                            aria-keyshortcuts="a"
                                            disabled={decisionPending}
                                            onClick={() => {
                                                void handleDecision('allow_once');
                                            }}
                                        >
                                            [a] allow once
                                        </button>
                                        <button
                                            type="button"
                                            className="dc-btn-secondary dc-btn-lg"
                                            aria-keyshortcuts="d"
                                            disabled={decisionPending}
                                            onClick={() => {
                                                void handleDecision('deny');
                                            }}
                                        >
                                            [d] deny
                                        </button>
                                        <DisabledControl
                                            label="allow for session"
                                            reason="session grant disabled: allowPersistentPermissionGrant = false"
                                            large
                                        />
                                    </div>

                                    <label htmlFor="approval-note" className="dc-dim dc-mt-6">
                                        reason (saved to audit)
                                    </label>
                                    <input
                                        id="approval-note"
                                        type="text"
                                        className="dc-input"
                                        placeholder="optional"
                                        value={auditReason}
                                        onChange={(event) => {
                                            setAuditReason(event.target.value);
                                        }}
                                    />
                                </div>

                                <div className="dc-dim">
                                    lifecycle: {renderLifecycleText(activeApproval.state)}
                                </div>

                                <div className="dc-dashed-divider dc-dim dc-text-12">
                                    note: approvals only appear when the runtime asks. Actions
                                    already allowed by the sandbox run without a request;
                                    Diacheirisi sees them through events and git diff.
                                    <br />
                                    timeout never means allow. closing the browser keeps this
                                    request pending.
                                </div>
                            </>
                        )}
                    </section>
                </div>
            )}
        </TerminalShell>
    );
}
