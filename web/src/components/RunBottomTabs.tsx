import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { type ReactElement, useEffect, useRef, useState } from 'react';

import { fetchAttemptDiff, recordManualGateEvidence, sendMessage } from '../lib/api-client';
import { formatEventTime } from '../lib/format';
import {
    type EventEnvelope,
    type GateRunView,
    type MessageView,
    type RunTaskDetail,
} from '../lib/types';
import { DiffViewer } from './DiffViewer';
import { StatusBadge } from './StateGlyph';

export interface RunBottomTabsProps {
    runId: string;
    events: readonly EventEnvelope[];
    selectedTask: RunTaskDetail | null;
    gateRuns: readonly GateRunView[];
    messages?: readonly MessageView[];
    onRerunGate: (gateRunId: string) => void;
}

type BottomTabKey = 'timeline' | 'commands' | 'file changes' | 'gates' | 'messages' | 'audit';

// Formats a message content record into plain-text summary without HTML interpretation.
function formatMessageContent(content: Record<string, unknown>): string {
    for (const key of ['text', 'message', 'summary', 'question', 'reason', 'answer']) {
        const val = content[key];
        if (typeof val === 'string' && val.trim().length > 0) {
            return val;
        }
    }
    return JSON.stringify(content);
}

// Formats a normalized EventEnvelope into a single plain-text timeline line.
function formatRunEventLine(ev: EventEnvelope): string {
    const time = formatEventTime(ev.occurredAt);
    const actor = ev.scope?.taskId ?? ev.scope?.agentId ?? ev.source;
    const summary =
        typeof ev.payload?.['summary'] === 'string'
            ? ev.payload['summary']
            : typeof ev.payload?.['command'] === 'string'
              ? ev.payload['command']
              : typeof ev.payload?.['reason'] === 'string'
                ? ev.payload['reason']
                : JSON.stringify(ev.payload ?? {});
    return `${time}  ${ev.type.padEnd(26, ' ')} ${actor.padEnd(18, ' ')} ${summary}`;
}

// Renders the Run Control Room bottom tabbed log/diff/gate/audit panel per RunControl.dc.html.
export function RunBottomTabs({
    runId,
    events,
    selectedTask,
    gateRuns,
    messages = [],
    onRerunGate,
}: RunBottomTabsProps): ReactElement {
    const queryClient = useQueryClient();
    const [activeTab, setActiveTab] = useState<BottomTabKey>('timeline');
    const [followTail, setFollowTail] = useState(true);
    const [manualTargetGate, setManualTargetGate] = useState<GateRunView | null>(null);
    const [manualResult, setManualResult] = useState<'PASS' | 'FAIL'>('PASS');
    const [manualSummary, setManualSummary] = useState('');
    const [manualLogText, setManualLogText] = useState('');
    const [manualPending, setManualPending] = useState(false);
    const [manualError, setManualError] = useState<string | null>(null);
    const [answerDrafts, setAnswerDrafts] = useState<Record<string, string>>({});
    const [msgPendingId, setMsgPendingId] = useState<string | null>(null);
    const [msgError, setMsgError] = useState<string | null>(null);
    const preRef = useRef<HTMLPreElement | null>(null);

    const activeAttemptId =
        selectedTask?.activeAttemptId ?? selectedTask?.activeAttempt?.id ?? null;
    const diffQuery = useQuery({
        queryKey: ['attempts', 'diff', activeAttemptId ?? 'none'],
        queryFn: () => fetchAttemptDiff(activeAttemptId ?? ''),
        enabled: activeAttemptId !== null && activeTab === 'file changes',
    });

    const runEvents = events.filter(
        (ev) =>
            ev.scope?.runId === runId ||
            (selectedTask !== null && ev.scope?.taskId === selectedTask.id),
    );
    const liveTail = queryClient.getQueryData<EventEnvelope[]>(['events', 'tail']) ?? [];
    const mergedEvents =
        runEvents.length > 0 ? runEvents : liveTail.filter((ev) => ev.scope?.runId === runId);

    const commandEvents = mergedEvents.filter(
        (ev) =>
            ev.type.startsWith('runtime.item.') ||
            ev.type.startsWith('approval.') ||
            ev.type.startsWith('gate.'),
    );
    const auditEvents = mergedEvents.filter(
        (ev) =>
            ev.type.startsWith('run.') ||
            ev.type.startsWith('dependency.') ||
            ev.type.startsWith('control.') ||
            ev.type.startsWith('candidate.') ||
            ev.type.startsWith('gate.waived') ||
            ev.type.startsWith('lease.'),
    );

    useEffect(() => {
        if (followTail && activeTab === 'timeline' && preRef.current !== null) {
            preRef.current.scrollTop = preRef.current.scrollHeight;
        }
    }, [followTail, activeTab, mergedEvents.length]);

    // Submits manual verification evidence for a gate directly from the gates tab.
    async function handleSubmitManualEvidence(): Promise<void> {
        if (manualTargetGate === null || manualSummary.trim().length === 0) {
            return;
        }
        setManualPending(true);
        setManualError(null);
        try {
            await recordManualGateEvidence(manualTargetGate.id, {
                result: manualResult,
                exitCode: manualResult === 'PASS' ? 0 : 1,
                summary: manualSummary.trim(),
                logText: manualLogText,
            });
            setManualTargetGate(null);
            setManualSummary('');
            setManualLogText('');
            await queryClient.invalidateQueries({ queryKey: ['gates', runId] });
            await queryClient.invalidateQueries({ queryKey: ['runs', runId] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setManualError(
                err instanceof Error ? err.message : 'Failed to submit manual gate evidence.',
            );
        } finally {
            setManualPending(false);
        }
    }

    // Answers a QUESTION or BLOCKER message inline via POST /runs/{runId}/messages.
    async function handleAnswerMessage(msg: MessageView): Promise<void> {
        const text = (answerDrafts[msg.id] ?? '').trim();
        if (text.length === 0) {
            return;
        }
        setMsgPendingId(msg.id);
        setMsgError(null);
        try {
            await sendMessage(runId, {
                type: 'ANSWER',
                recipientScope: msg.taskId ? `task:${msg.taskId}` : 'planner',
                recipientTaskId: msg.taskId ?? null,
                taskId: msg.taskId ?? null,
                replyToMessageId: msg.id,
                content: { text },
            });
            setAnswerDrafts((prev) => ({ ...prev, [msg.id]: '' }));
            await queryClient.invalidateQueries({ queryKey: ['messages'] });
            await queryClient.invalidateQueries({ queryKey: ['runs', runId] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setMsgError(err instanceof Error ? err.message : 'Failed to send answer.');
        } finally {
            setMsgPendingId(null);
        }
    }

    const tabs: readonly BottomTabKey[] = [
        'timeline',
        'commands',
        'file changes',
        'gates',
        'messages',
        'audit',
    ];

    return (
        <section aria-label="Run log" className="dc-run-log-pane">
            <div className="dc-tabs">
                {tabs.map((tab) => (
                    <button
                        key={tab}
                        type="button"
                        className={activeTab === tab ? 'dc-tab dc-tab-active' : 'dc-tab'}
                        onClick={() => {
                            setActiveTab(tab);
                        }}
                    >
                        {tab}
                    </button>
                ))}
                <button
                    type="button"
                    className="dc-tab-right"
                    onClick={() => {
                        setFollowTail((prev) => !prev);
                    }}
                >
                    {followTail ? 'follow ▼' : 'follow paused'}
                </button>
            </div>

            {activeTab === 'timeline' ? (
                <pre ref={preRef} className="dc-pre-plain dc-pad-14-18">
                    {mergedEvents.length === 0
                        ? 'waiting for run events...'
                        : mergedEvents.map(formatRunEventLine).join('\n')}
                </pre>
            ) : null}

            {activeTab === 'commands' ? (
                <pre className="dc-pre-plain dc-pad-14-18">
                    {commandEvents.length === 0
                        ? 'no command or approval events recorded for this run.'
                        : commandEvents.map(formatRunEventLine).join('\n')}
                </pre>
            ) : null}

            {activeTab === 'file changes' ? (
                <div className="dc-pad-14-18">
                    {activeAttemptId === null ? (
                        <div className="dc-dim">
                            select a task with an active or completed attempt to inspect worktree
                            file changes.
                        </div>
                    ) : diffQuery.isLoading ? (
                        <div className="dc-dim">loading file changes...</div>
                    ) : diffQuery.isError ? (
                        <div className="dc-alert-inverse" role="alert">
                            <b>[DIFF ERROR]</b>{' '}
                            {diffQuery.error instanceof Error
                                ? diffQuery.error.message
                                : 'Failed to load diff.'}
                        </div>
                    ) : (
                        <DiffViewer files={diffQuery.data?.files ?? []} />
                    )}
                </div>
            ) : null}

            {activeTab === 'gates' ? (
                <div className="dc-pad-14-18 dc-table-wrap dc-flex-col dc-gap-10">
                    <div className="dc-flex-between dc-gap-8">
                        <span className="dc-dim">
                            {String(gateRuns.length)} gate run(s) recorded
                        </span>
                        <Link to="/review" search={{ runId }} className="dc-underline">
                            [ open review &amp; acceptance → ]
                        </Link>
                    </div>
                    {manualError !== null ? (
                        <div className="dc-alert-inverse" role="alert">
                            <b>[GATE ERROR]</b> {manualError}
                        </div>
                    ) : null}
                    {gateRuns.length === 0 ? (
                        <div className="dc-dim">no gate runs recorded yet for this run.</div>
                    ) : (
                        <table className="dc-table">
                            <thead>
                                <tr>
                                    <th>GATE</th>
                                    <th>TARGET</th>
                                    <th>RESULT</th>
                                    <th>EXECUTOR</th>
                                    <th>REASON</th>
                                    <th>ACTIONS</th>
                                </tr>
                            </thead>
                            <tbody>
                                {gateRuns.map((gate) => (
                                    <tr key={gate.id} className={gate.stale ? 'dc-dim' : undefined}>
                                        <td className={gate.stale ? 'dc-stale' : undefined}>
                                            {gate.gateId}
                                        </td>
                                        <td className="dc-dim">
                                            {gate.taskId ?? gate.candidateId ?? 'run'}
                                        </td>
                                        <td>
                                            <StatusBadge
                                                badge={gate.stale ? 'STALE' : gate.result}
                                            />
                                        </td>
                                        <td>
                                            {gate.executor === 'trusted-host' ? (
                                                <span className="dc-badge-accent">
                                                    trusted-host
                                                </span>
                                            ) : (
                                                gate.executor
                                            )}
                                        </td>
                                        <td className="dc-dim">{gate.reason ?? '—'}</td>
                                        <td>
                                            {!gate.stale ? (
                                                <div className="dc-flex-row dc-gap-6">
                                                    <button
                                                        type="button"
                                                        className="dc-btn-secondary dc-btn-sm"
                                                        onClick={() => {
                                                            onRerunGate(gate.id);
                                                        }}
                                                    >
                                                        [ rerun ]
                                                    </button>
                                                    <button
                                                        type="button"
                                                        className="dc-btn-secondary dc-btn-sm"
                                                        onClick={() => {
                                                            setManualTargetGate(gate);
                                                        }}
                                                    >
                                                        [ manual evidence ]
                                                    </button>
                                                </div>
                                            ) : (
                                                <span className="dc-dim">stale</span>
                                            )}
                                        </td>
                                    </tr>
                                ))}
                            </tbody>
                        </table>
                    )}
                    {manualTargetGate !== null ? (
                        <div className="dc-box dc-flex-col dc-gap-8">
                            <div>
                                <b>attach manual evidence for {manualTargetGate.gateId}</b>
                            </div>
                            <div className="dc-col-2">
                                <label className="dc-flex-col dc-gap-4">
                                    <span className="dc-dim">result</span>
                                    <select
                                        className="dc-select dc-input-sm"
                                        value={manualResult}
                                        onChange={(event) => {
                                            const val = event.target.value;
                                            if (val === 'PASS' || val === 'FAIL') {
                                                setManualResult(val);
                                            }
                                        }}
                                    >
                                        <option value="PASS">PASS</option>
                                        <option value="FAIL">FAIL</option>
                                    </select>
                                </label>
                                <label className="dc-flex-col dc-gap-4">
                                    <span className="dc-dim">summary</span>
                                    <input
                                        type="text"
                                        className="dc-input dc-input-sm"
                                        placeholder="e.g. verified locally"
                                        value={manualSummary}
                                        onChange={(event) => {
                                            setManualSummary(event.target.value);
                                        }}
                                    />
                                </label>
                            </div>
                            <label className="dc-flex-col dc-gap-4">
                                <span className="dc-dim">log output</span>
                                <textarea
                                    rows={2}
                                    className="dc-textarea"
                                    value={manualLogText}
                                    onChange={(event) => {
                                        setManualLogText(event.target.value);
                                    }}
                                />
                            </label>
                            <div className="dc-flex-row dc-gap-8">
                                <button
                                    type="button"
                                    className="dc-btn-primary dc-btn-sm"
                                    disabled={manualPending || manualSummary.trim().length === 0}
                                    onClick={() => {
                                        void handleSubmitManualEvidence();
                                    }}
                                >
                                    [ save manual evidence ]
                                </button>
                                <button
                                    type="button"
                                    className="dc-btn-secondary dc-btn-sm"
                                    onClick={() => {
                                        setManualTargetGate(null);
                                    }}
                                >
                                    [ cancel ]
                                </button>
                            </div>
                        </div>
                    ) : null}
                </div>
            ) : null}

            {activeTab === 'messages' ? (
                <div className="dc-pad-14-18 dc-flex-col dc-gap-10">
                    <div className="dc-dim">{String(messages.length)} message(s) in run bus</div>
                    {msgError !== null ? (
                        <div className="dc-alert-inverse" role="alert">
                            <b>[MESSAGE ERROR]</b> {msgError}
                        </div>
                    ) : null}
                    {messages.length === 0 ? (
                        <div className="dc-dim">no messages recorded for this run.</div>
                    ) : (
                        messages.map((msg) => {
                            const draft = answerDrafts[msg.id] ?? '';
                            const canAnswer =
                                (msg.type === 'QUESTION' || msg.type === 'BLOCKER') &&
                                msg.state !== 'ACKNOWLEDGED';
                            return (
                                <div key={msg.id} className="dc-message-card">
                                    <div className="dc-flex-between dc-gap-8">
                                        <div className="dc-flex-row dc-gap-8">
                                            <span className="dc-badge">{msg.type}</span>
                                            <span className="dc-badge-accent">{msg.state}</span>
                                            {msg.trustLevel === 'untrusted_agent' ? (
                                                <span className="dc-badge">untrusted_agent</span>
                                            ) : null}
                                            <span className="dc-dim">
                                                {msg.producerRef} → {msg.recipientScope}
                                            </span>
                                        </div>
                                        <span className="dc-dim dc-text-12">
                                            {formatEventTime(msg.createdAt)}
                                        </span>
                                    </div>
                                    <div className="dc-output">
                                        {formatMessageContent(msg.content)}
                                    </div>
                                    {canAnswer ? (
                                        <div className="dc-flex-row dc-gap-8">
                                            <input
                                                type="text"
                                                className="dc-input dc-input-sm"
                                                aria-label={`Answer message ${msg.id}`}
                                                placeholder="type answer..."
                                                value={draft}
                                                onChange={(event) => {
                                                    const val = event.target.value;
                                                    setAnswerDrafts((prev) => ({
                                                        ...prev,
                                                        [msg.id]: val,
                                                    }));
                                                }}
                                            />
                                            <button
                                                type="button"
                                                className="dc-btn-primary dc-btn-sm"
                                                disabled={
                                                    msgPendingId === msg.id ||
                                                    draft.trim().length === 0
                                                }
                                                onClick={() => {
                                                    void handleAnswerMessage(msg);
                                                }}
                                            >
                                                [ answer ]
                                            </button>
                                        </div>
                                    ) : null}
                                </div>
                            );
                        })
                    )}
                </div>
            ) : null}

            {activeTab === 'audit' ? (
                <pre className="dc-pre-plain dc-pad-14-18">
                    {auditEvents.length === 0
                        ? 'no run audit events recorded yet.'
                        : auditEvents.map(formatRunEventLine).join('\n')}
                </pre>
            ) : null}
        </section>
    );
}
