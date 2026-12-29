import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import {
    type KeyboardEvent,
    type ReactElement,
    type SubmitEvent,
    useId,
    useRef,
    useState,
} from 'react';

import { ConfirmDialog } from '../components/ConfirmDialog';
import { DiffViewer } from '../components/DiffViewer';
import { DisabledControl } from '../components/DisabledControl';
import { StateGlyph } from '../components/StateGlyph';
import { TerminalShell } from '../components/TerminalShell';
import { UsageCard } from '../components/UsageCard';
import {
    ApiClientError,
    approveRecommendation,
    assessAlertWithSupervisor,
    fetchAgents,
    fetchAlerts,
    fetchApprovals,
    fetchArtifact,
    fetchAttemptDiff,
    fetchEvents,
    fetchExternalSessionDetail,
    fetchExternalSessions,
    fetchHealth,
    fetchProjects,
    fetchProjectTasks,
    fetchRecommendations,
    fetchRuntimeStatus,
    fetchSettings,
    fetchTaskAttempts,
    fetchThreadTree,
    fetchTurnUsage,
    followUpAttempt,
    importExternalThreads,
    interruptAttempt,
    listMessages,
    performTaskAction,
    rejectRecommendation,
    sendMessage,
    steerAttempt,
} from '../lib/api-client';
import { formatCacheHit, formatEventTime, formatTokenCount } from '../lib/format';
import { useEventStream } from '../lib/sse-client';
import {
    type AlertView,
    type EventEnvelope,
    type MessageView,
    type RecommendationView,
    type ThreadTreeNodeView,
    type TurnUsageRecord,
} from '../lib/types';

// Extracts plain-text content from a MessageView content object.
function formatMessageText(content: Record<string, unknown>): string {
    for (const key of ['text', 'message', 'summary', 'question', 'reason', 'answer']) {
        const val = content[key];
        if (typeof val === 'string' && val.trim().length > 0) {
            return val;
        }
    }
    return JSON.stringify(content);
}

// Extracts a plain-text summary line for an EventEnvelope inside the turn/output stream.
function formatTurnEventLine(event: EventEnvelope): string {
    const time = formatEventTime(event.occurredAt);
    const payload = event.payload ?? {};
    const detail =
        typeof payload['text'] === 'string'
            ? payload['text']
            : typeof payload['delta'] === 'string'
              ? payload['delta']
              : typeof payload['command'] === 'string'
                ? `$ ${payload['command']}`
                : typeof payload['summary'] === 'string'
                  ? payload['summary']
                  : JSON.stringify(payload);
    return `[${time}] ${event.type}: ${detail}`;
}

// Extracts a non-empty artifactId from an EventEnvelope payload if present.
function getArtifactId(event: EventEnvelope): string | null {
    const raw = event.payload?.['artifactId'];
    return typeof raw === 'string' && raw.length > 0 ? raw : null;
}

// Sums decimal-string token counts safely using BigInt, returning null if all values are absent.
function sumDecimalTokens(values: readonly (string | null | undefined)[]): bigint | null {
    let total = 0n;
    let hasValue = false;
    for (const raw of values) {
        if (typeof raw === 'string' && /^-?\d+$/.test(raw)) {
            total += BigInt(raw);
            hasValue = true;
        }
    }
    return hasValue ? total : null;
}

// Fetches and renders full redacted artifact text in plain text for an oversized item event.
function ArtifactOutputBlock({
    event,
    artifactId,
}: {
    event: EventEnvelope;
    artifactId: string;
}): ReactElement {
    const artifactQuery = useQuery({
        queryKey: ['artifact', artifactId],
        queryFn: () => fetchArtifact(artifactId),
    });

    if (artifactQuery.isLoading) {
        return (
            <div>
                <div>{formatTurnEventLine(event)}</div>
                <div className="dc-dim">loading full artifact {artifactId}...</div>
            </div>
        );
    }

    if (artifactQuery.isError) {
        return (
            <div>
                <div>{formatTurnEventLine(event)}</div>
                <div className="dc-dim">
                    failed to load artifact {artifactId}:{' '}
                    {artifactQuery.error instanceof Error
                        ? artifactQuery.error.message
                        : 'unknown error'}
                </div>
            </div>
        );
    }

    const content = artifactQuery.data?.content;
    if (content === null || content === undefined) {
        return <div>{formatTurnEventLine(event)}</div>;
    }

    return (
        <div>
            <div className="dc-dim">
                [{formatEventTime(event.occurredAt)}] {event.type} · artifact {artifactId}
            </div>
            <pre className="dc-pre-plain">{content}</pre>
        </div>
    );
}

// Renders an inline toggleable full-artifact preview inside the turn timeline.
function TurnArtifactToggle({ artifactId }: { artifactId: string }): ReactElement {
    const [expanded, setExpanded] = useState(false);
    const artifactQuery = useQuery({
        queryKey: ['artifact', artifactId],
        queryFn: () => fetchArtifact(artifactId),
        enabled: expanded,
    });

    return (
        <div className="dc-mt-4">
            <button
                type="button"
                className="dc-btn-secondary"
                onClick={() => {
                    setExpanded((prev) => !prev);
                }}
            >
                {expanded ? '[ hide full artifact ]' : `[ full artifact ${artifactId} ]`}
            </button>
            {expanded ? (
                artifactQuery.isLoading ? (
                    <div className="dc-dim dc-mt-4">loading full artifact...</div>
                ) : artifactQuery.isError ? (
                    <div className="dc-dim dc-mt-4">
                        failed to load artifact:{' '}
                        {artifactQuery.error instanceof Error
                            ? artifactQuery.error.message
                            : 'unknown error'}
                    </div>
                ) : (
                    <pre className="dc-pre-plain dc-mt-4">
                        {artifactQuery.data?.content ?? '(empty artifact)'}
                    </pre>
                )
            ) : null}
        </div>
    );
}

// Renders the cumulative attempt token total and soft limit comparison per AgentConsole.dc.html.
function AttemptTotalSummary({
    usageRecords,
    softLimitRaw,
}: {
    usageRecords: readonly TurnUsageRecord[];
    softLimitRaw: string | null | undefined;
}): ReactElement {
    const totalInput = sumDecimalTokens(usageRecords.map((r) => r.breakdown.inputTokens));
    const totalCached = sumDecimalTokens(usageRecords.map((r) => r.breakdown.cachedInputTokens));
    const totalUncached = sumDecimalTokens(
        usageRecords.map((r) => r.breakdown.uncachedInputTokens),
    );
    const totalOutput = sumDecimalTokens(usageRecords.map((r) => r.breakdown.outputTokens));
    const grandTotal = sumDecimalTokens(usageRecords.map((r) => r.breakdown.totalTokens));
    const cacheHitRatio =
        totalInput !== null && totalInput > 0n && totalCached !== null
            ? Number(totalCached) / Number(totalInput)
            : null;

    const liveCount = usageRecords.filter(
        (r) => r.status === 'live' || r.status === 'pending',
    ).length;
    const hasPartial = usageRecords.some((r) => r.status === 'partial' || r.status === 'unknown');
    const coverageLabel = hasPartial ? 'partial' : 'full';
    const liveSuffix = liveCount > 0 ? ` (${String(liveCount)} live)` : '';

    const hasSoftLimit = typeof softLimitRaw === 'string' && /^\d+$/.test(softLimitRaw);
    const softLimit = hasSoftLimit ? BigInt(softLimitRaw) : 0n;
    const hasComparableTotal = grandTotal !== null && hasSoftLimit && softLimit > 0n;
    const pct = hasComparableTotal ? Math.round((Number(grandTotal) / Number(softLimit)) * 100) : 0;
    const isOverLimit = hasComparableTotal && grandTotal > softLimit;
    const overshoot = isOverLimit ? grandTotal - softLimit : 0n;
    const remaining = hasComparableTotal && !isOverLimit ? softLimit - grandTotal : 0n;

    return (
        <div className="dc-dashed-divider dc-flex-col dc-gap-4" aria-label="Attempt total usage">
            <div className="dc-dim">
                ── attempt total · {String(usageRecords.length)}{' '}
                {usageRecords.length === 1 ? 'turn' : 'turns'} · coverage {coverageLabel}
                {liveSuffix} ──
            </div>
            <div>
                input {formatTokenCount(totalInput?.toString() ?? null)} · cached{' '}
                {formatTokenCount(totalCached?.toString() ?? null)} · uncached{' '}
                {formatTokenCount(totalUncached?.toString() ?? null)} · output{' '}
                {formatTokenCount(totalOutput?.toString() ?? null)} ·{' '}
                <b>total {formatTokenCount(grandTotal?.toString() ?? null)}</b> · cache hit{' '}
                {formatCacheHit(cacheHitRatio)}
            </div>
            <div className="dc-dim">
                {hasComparableTotal ? (
                    isOverLimit ? (
                        <>
                            soft limit {formatTokenCount(softLimitRaw)} →{' '}
                            <span className="dc-accent">
                                overshoot {formatTokenCount(overshoot.toString())} ({String(pct)}%)
                            </span>{' '}
                            · admission stopped for this task
                        </>
                    ) : (
                        <>
                            soft limit {formatTokenCount(softLimitRaw)} →{' '}
                            {formatTokenCount(remaining.toString())} remaining ({String(pct)}%)
                        </>
                    )
                ) : hasSoftLimit ? (
                    `soft limit ${formatTokenCount(softLimitRaw)}`
                ) : (
                    'soft limit N/A (not configured)'
                )}
            </div>
            <div className="dc-dim dc-text-12">
                ¹ reasoning tokens not reported by this runtime version when shown as N/A
            </div>
        </div>
    );
}

// Renders a verified native subagent parent-child tree node recursively.
function SubagentTreeBranch({ node }: { node: ThreadTreeNodeView }): ReactElement {
    return (
        <div className={node.depth > 0 ? 'dc-tree-branch dc-mt-4' : 'dc-mt-4'}>
            <div>
                <span>{node.agentPath ?? node.codexThreadId}</span>{' '}
                <span className="dc-badge">{node.usageScope}</span>{' '}
                <span className="dc-dim">
                    {node.status} · {node.completeness}
                    {node.parentRelationSource ? ` · via ${node.parentRelationSource}` : ''}
                </span>
            </div>
            {node.children.map((child) => (
                <SubagentTreeBranch key={child.threadId} node={child} />
            ))}
        </div>
    );
}

// Renders Screen 03 Agent Console matching AgentConsole.dc.html and live P1 endpoints.
export function AgentConsolePage(): ReactElement {
    const queryClient = useQueryClient();
    const streamStatus = useEventStream(true);

    const healthQuery = useQuery({ queryKey: ['health'], queryFn: fetchHealth });
    const runtimeQuery = useQuery({ queryKey: ['runtime'], queryFn: fetchRuntimeStatus });
    const agentsQuery = useQuery({ queryKey: ['agents'], queryFn: fetchAgents });
    const externalSessionsQuery = useQuery({
        queryKey: ['external-sessions'],
        queryFn: () => fetchExternalSessions(),
        retry: false,
    });
    const projectsQuery = useQuery({ queryKey: ['projects'], queryFn: fetchProjects });
    const settingsQuery = useQuery({ queryKey: ['settings'], queryFn: fetchSettings });
    const approvalsQuery = useQuery({
        queryKey: ['approvals', 'PENDING'],
        queryFn: () => fetchApprovals('PENDING'),
    });

    const agents = agentsQuery.data ?? [];
    const externalSessions = externalSessionsQuery.data ?? [];
    const projects = projectsQuery.data ?? [];
    const [selectedItemKey, setSelectedItemKey] = useState<string>('');
    const selectedExternalSession = selectedItemKey.startsWith('ext:')
        ? externalSessions.find((s) => `ext:${s.id}` === selectedItemKey)
        : agents.length === 0
          ? externalSessions[0]
          : undefined;
    const activeAgent =
        selectedExternalSession === undefined
            ? (agents.find((a) => `agt:${a.id}` === selectedItemKey) ?? agents[0])
            : undefined;

    const externalDetailQuery = useQuery({
        queryKey: ['external-sessions', 'detail', selectedExternalSession?.id ?? 'none'],
        queryFn: () => fetchExternalSessionDetail(selectedExternalSession?.id ?? ''),
        enabled: selectedExternalSession !== undefined,
        retry: false,
    });

    const tasksQuery = useQuery({
        queryKey: ['tasks', 'all', projects.map((p) => p.id).join(',')],
        queryFn: async () => {
            const batches = await Promise.all(projects.map((p) => fetchProjectTasks(p.id)));
            return batches.flat();
        },
        enabled: projects.length > 0,
    });
    const tasks = tasksQuery.data ?? [];

    const attemptsQuery = useQuery({
        queryKey: ['attempts', tasks.map((t) => t.id).join(',')],
        queryFn: async () => {
            const batches = await Promise.all(tasks.map((t) => fetchTaskAttempts(t.id)));
            return batches.flat();
        },
        enabled: tasks.length > 0,
    });
    const allAttempts = attemptsQuery.data ?? [];
    const agentAttempts = activeAgent
        ? allAttempts.filter((att) => att.agentId === activeAgent.id)
        : [];
    const activeAttempt = agentAttempts[agentAttempts.length - 1];
    const activeTask = activeAttempt ? tasks.find((t) => t.id === activeAttempt.taskId) : undefined;

    const usageQuery = useQuery({
        queryKey: ['usage', activeAttempt?.threadId ?? 'none'],
        queryFn: () => fetchTurnUsage(activeAttempt?.threadId ?? undefined),
        enabled: activeAttempt?.threadId !== null && activeAttempt?.threadId !== undefined,
    });

    const messagesQuery = useQuery({
        queryKey: ['messages', activeTask?.runId ?? 'none', activeTask?.id ?? 'none'],
        queryFn: () =>
            listMessages(
                activeTask?.runId ?? '',
                activeTask !== undefined ? { taskId: activeTask.id } : {},
            ),
        enabled: activeTask !== undefined,
        retry: false,
    });

    const threadTreeQuery = useQuery({
        queryKey: ['thread-tree', activeAttempt?.threadId ?? 'none'],
        queryFn: () => fetchThreadTree(activeAttempt?.threadId ?? ''),
        enabled: activeAttempt?.threadId !== null && activeAttempt?.threadId !== undefined,
        retry: false,
    });

    const taskAlertsQuery = useQuery({
        queryKey: ['alerts', 'task', activeTask?.id ?? 'none'],
        queryFn: () => fetchAlerts({ taskId: activeTask?.id ?? '' }),
        enabled: activeTask !== undefined,
        retry: false,
    });

    const taskRecommendationsQuery = useQuery({
        queryKey: ['recommendations', 'run', activeTask?.runId ?? 'none'],
        queryFn: () => fetchRecommendations({ runId: activeTask?.runId ?? '' }),
        enabled: activeTask !== undefined,
        retry: false,
    });

    const [rightTab, setRightTab] = useState<'output' | 'diff' | 'files'>('output');
    const inspectorIdPrefix = useId();
    const tabRefs = useRef<Partial<Record<'output' | 'diff' | 'files', HTMLButtonElement | null>>>(
        {},
    );

    const eventsQuery = useQuery({
        queryKey: ['events', 'console', activeAttempt?.id ?? 'none'],
        queryFn: () =>
            fetchEvents(
                0,
                200,
                activeAttempt !== undefined
                    ? { tail: true, attemptId: activeAttempt.id }
                    : { tail: true },
            ),
        enabled: activeAttempt !== undefined,
    });

    const diffQuery = useQuery({
        queryKey: ['attempts', 'diff', activeAttempt?.id ?? 'none'],
        queryFn: () => fetchAttemptDiff(activeAttempt?.id ?? ''),
        enabled: activeAttempt !== undefined && rightTab === 'diff',
    });
    const [steerInput, setSteerInput] = useState('');
    const [steerPending, setSteerPending] = useState(false);
    const [steerReceipt, setSteerReceipt] = useState<string | null>(null);
    const [steerError, setSteerError] = useState<string | null>(null);
    const [offerFollowUp, setOfferFollowUp] = useState(false);
    const [interruptConfirmOpen, setInterruptConfirmOpen] = useState(false);
    const [interruptPending, setInterruptPending] = useState(false);
    const [localStoppingTurnId, setLocalStoppingTurnId] = useState<string | null>(null);
    const [qaDrafts, setQaDrafts] = useState<Record<string, string>>({});
    const [qaPendingId, setQaPendingId] = useState<string | null>(null);
    const [qaError, setQaError] = useState<string | null>(null);
    const [qaReceipt, setQaReceipt] = useState<string | null>(null);
    const [supervisorBusyId, setSupervisorBusyId] = useState<string | null>(null);
    const [supervisorNotice, setSupervisorNotice] = useState<string | null>(null);
    const [supervisorError, setSupervisorError] = useState<string | null>(null);
    const [importPending, setImportPending] = useState(false);

    const activeTurnId = activeAttempt?.activeTurnId ?? null;
    const activeTurnStatus = activeAttempt?.activeTurnStatus ?? null;
    const isTurnActive =
        activeTurnId !== null &&
        (activeTurnStatus === 'START_REQUESTED' ||
            activeTurnStatus === 'IN_PROGRESS' ||
            activeTurnStatus === 'INTERRUPT_REQUESTED');

    const isStopping =
        activeAttempt?.state === 'STOP_REQUESTED' ||
        activeTurnStatus === 'INTERRUPT_REQUESTED' ||
        (isTurnActive && localStoppingTurnId === activeTurnId);

    const attemptEvents = (eventsQuery.data?.events ?? []).filter(
        (ev) =>
            (activeAttempt !== undefined && ev.scope?.attemptId === activeAttempt.id) ||
            (activeAttempt?.threadId !== null &&
                activeAttempt?.threadId !== undefined &&
                ev.scope?.threadId === activeAttempt.threadId),
    );
    const usageRecords = usageQuery.data ?? [];

    // Submits steer text bound to expectedTurnId, offering follow-up on 409 TURN_NOT_ACTIVE.
    async function submitSteer(): Promise<void> {
        const instruction = steerInput.trim();
        if (activeAttempt === undefined || activeTurnId === null || instruction.length === 0) {
            return;
        }
        setSteerPending(true);
        setSteerError(null);
        setSteerReceipt(null);
        setOfferFollowUp(false);
        try {
            const updated = await steerAttempt(activeAttempt.id, {
                expectedTurnId: activeTurnId,
                prompt: instruction,
            });
            setSteerInput('');
            setSteerReceipt(`steer accepted for turn ${updated.activeTurnId ?? activeTurnId}`);
            await queryClient.invalidateQueries({ queryKey: ['attempts'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            if (err instanceof ApiClientError && err.status === 409) {
                setSteerError(
                    `${err.code}: turn ended before steer arrived. You can send it as a follow-up turn.`,
                );
                setOfferFollowUp(true);
            } else {
                setSteerError(err instanceof Error ? err.message : 'Failed to steer turn.');
            }
        } finally {
            setSteerPending(false);
        }
    }

    // Sends the instruction as a new follow-up turn on an idle bound attempt.
    async function handleSendFollowUp(): Promise<void> {
        const instruction = steerInput.trim();
        if (activeAttempt === undefined || instruction.length === 0) {
            return;
        }
        setSteerPending(true);
        setSteerError(null);
        setSteerReceipt(null);
        try {
            const updated = await followUpAttempt(activeAttempt.id, { prompt: instruction });
            setSteerInput('');
            setOfferFollowUp(false);
            setSteerReceipt(`follow-up started · turn ${updated.activeTurnId ?? 'pending'}`);
            await queryClient.invalidateQueries({ queryKey: ['attempts'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setSteerError(err instanceof Error ? err.message : 'Failed to send follow-up.');
        } finally {
            setSteerPending(false);
        }
    }

    // Requests turn interrupt and holds 'stopping' state until terminal event (AC-17).
    async function handleConfirmInterrupt(): Promise<void> {
        if (activeAttempt === undefined || activeTurnId === null) {
            return;
        }
        setInterruptPending(true);
        setSteerError(null);
        try {
            await interruptAttempt(activeAttempt.id, {
                expectedTurnId: activeTurnId,
                reason: 'Operator interrupted turn in Agent Console',
            });
            setLocalStoppingTurnId(activeTurnId);
            setInterruptConfirmOpen(false);
            setSteerReceipt('interrupt requested — stopping until terminal turn event');
            await queryClient.invalidateQueries({ queryKey: ['attempts'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setInterruptConfirmOpen(false);
            setSteerError(err instanceof Error ? err.message : 'Failed to interrupt turn.');
        } finally {
            setInterruptPending(false);
        }
    }

    // Triggers manual scope gate or acceptance for a completed attempt task.
    async function handleTaskLifecycle(action: 'revalidate' | 'accept'): Promise<void> {
        if (activeTask === undefined) {
            return;
        }
        setSteerError(null);
        try {
            const updated = await performTaskAction(
                activeTask.id,
                { action, reason: `Agent Console: ${action}` },
                activeTask.version,
            );
            setSteerReceipt(`task ${updated.id} → ${updated.status}`);
            await queryClient.invalidateQueries({ queryKey: ['tasks'] });
            await queryClient.invalidateQueries({ queryKey: ['attempts'] });
        } catch (err) {
            setSteerError(err instanceof Error ? err.message : `Task ${action} failed.`);
        }
    }

    // Answers a QUESTION or BLOCKER message scoped to the selected task/run.
    async function handleAnswerMessage(msg: MessageView): Promise<void> {
        if (activeTask === undefined) {
            return;
        }
        const text = (qaDrafts[msg.id] ?? '').trim();
        if (text.length === 0) {
            return;
        }
        setQaPendingId(msg.id);
        setQaError(null);
        setQaReceipt(null);
        try {
            await sendMessage(activeTask.runId, {
                type: 'ANSWER',
                recipientScope: `task:${activeTask.id}`,
                recipientTaskId: activeTask.id,
                taskId: activeTask.id,
                replyToMessageId: msg.id,
                content: { text },
            });
            setQaDrafts((prev) => ({ ...prev, [msg.id]: '' }));
            setQaReceipt(`answered ${msg.type} ${msg.id}`);
            await queryClient.invalidateQueries({ queryKey: ['messages'] });
            await queryClient.invalidateQueries({ queryKey: ['runs', activeTask.runId] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setQaError(err instanceof Error ? err.message : 'Failed to send answer.');
        } finally {
            setQaPendingId(null);
        }
    }

    // Triggers an explicit Codex Supervisor assessment for a task-scoped alert.
    async function handleAskSupervisor(alert: AlertView): Promise<void> {
        setSupervisorBusyId(alert.id);
        setSupervisorError(null);
        setSupervisorNotice(null);
        try {
            const rec = await assessAlertWithSupervisor(alert.id);
            setSupervisorNotice(`supervisor proposed ${rec.recommendationType} (${rec.status})`);
            await queryClient.invalidateQueries({ queryKey: ['recommendations'] });
            await queryClient.invalidateQueries({ queryKey: ['alerts'] });
        } catch (err) {
            setSupervisorError(
                err instanceof Error ? err.message : 'Failed to ask Codex Supervisor.',
            );
        } finally {
            setSupervisorBusyId(null);
        }
    }

    // Approves a task-scoped Supervisor recommendation via normal controls.
    async function handleApproveRec(rec: RecommendationView): Promise<void> {
        setSupervisorBusyId(rec.id);
        setSupervisorError(null);
        setSupervisorNotice(null);
        try {
            const res = await approveRecommendation(rec.id, 'Approved in Agent Console');
            setSupervisorNotice(
                `approved ${rec.recommendationType} (${res.executedAction ?? res.recommendation.status})`,
            );
            await queryClient.invalidateQueries({ queryKey: ['recommendations'] });
            await queryClient.invalidateQueries({ queryKey: ['alerts'] });
            await queryClient.invalidateQueries({ queryKey: ['attempts'] });
            await queryClient.invalidateQueries({ queryKey: ['tasks'] });
        } catch (err) {
            setSupervisorError(
                err instanceof Error ? err.message : 'Failed to approve recommendation.',
            );
        } finally {
            setSupervisorBusyId(null);
        }
    }

    // Rejects a task-scoped Supervisor recommendation with an audited reason.
    async function handleRejectRec(rec: RecommendationView): Promise<void> {
        setSupervisorBusyId(rec.id);
        setSupervisorError(null);
        setSupervisorNotice(null);
        try {
            await rejectRecommendation(rec.id, 'Rejected in Agent Console');
            setSupervisorNotice(`rejected recommendation ${rec.id}`);
            await queryClient.invalidateQueries({ queryKey: ['recommendations'] });
            await queryClient.invalidateQueries({ queryKey: ['alerts'] });
        } catch (err) {
            setSupervisorError(
                err instanceof Error ? err.message : 'Failed to reject recommendation.',
            );
        } finally {
            setSupervisorBusyId(null);
        }
    }

    // Imports read-only Codex threads via thread/list + thread/read into external sessions.
    async function handleImportThreads(): Promise<void> {
        setImportPending(true);
        setSupervisorError(null);
        try {
            const imported = await importExternalThreads();
            setSupervisorNotice(`imported ${String(imported.length)} external session(s)`);
            await queryClient.invalidateQueries({ queryKey: ['external-sessions'] });
        } catch (err) {
            setSupervisorError(
                err instanceof Error ? err.message : 'Failed to import external threads.',
            );
        } finally {
            setImportPending(false);
        }
    }

    // Submits steer on Enter (without Shift) inside the steer textarea.
    function handleSteerKeyDown(event: KeyboardEvent<HTMLTextAreaElement>): void {
        if (event.key === 'Enter' && !event.shiftKey) {
            event.preventDefault();
            void submitSteer();
        }
    }

    // Handles form submission for steer.
    function handleSteerSubmit(event: SubmitEvent<HTMLFormElement>): void {
        event.preventDefault();
        void submitSteer();
    }

    // Switches inspector tabs via ArrowLeft/ArrowRight/Home/End keyboard navigation.
    function handleRightTabKeyDown(
        event: KeyboardEvent<HTMLButtonElement>,
        current: 'output' | 'diff' | 'files',
    ): void {
        const tabs = ['output', 'diff', 'files'] as const;
        const currentIndex = tabs.indexOf(current);
        let nextTab: (typeof tabs)[number] | null = null;
        if (event.key === 'ArrowRight') {
            nextTab = tabs[(currentIndex + 1) % tabs.length] ?? null;
        } else if (event.key === 'ArrowLeft') {
            nextTab = tabs[(currentIndex - 1 + tabs.length) % tabs.length] ?? null;
        } else if (event.key === 'Home') {
            nextTab = tabs[0];
        } else if (event.key === 'End') {
            nextTab = tabs[tabs.length - 1] ?? null;
        }
        if (nextTab !== null) {
            event.preventDefault();
            setRightTab(nextTab);
            tabRefs.current[nextTab]?.focus();
        }
    }

    const qaMessages = (messagesQuery.data ?? []).filter(
        (m) => m.type === 'QUESTION' || m.type === 'BLOCKER',
    );
    const taskAlerts = taskAlertsQuery.data?.alerts ?? [];
    const taskAlertIds = new Set(taskAlerts.map((a) => a.id));
    const taskRecommendations = (taskRecommendationsQuery.data ?? []).filter(
        (rec) => rec.taskId === activeTask?.id || taskAlertIds.has(rec.alertId),
    );

    const agentContextItems = [
        ...agents.map((agent) => ({
            label: `${agent.logicalName} [${agent.managedMode}]`,
            selected: selectedExternalSession === undefined && agent.id === activeAgent?.id,
            dim: agent.managedMode === 'OBSERVED' || agent.managedMode === 'IMPORTED',
            onSelect: () => {
                setSelectedItemKey(`agt:${agent.id}`);
            },
        })),
        ...externalSessions.map((session) => ({
            label: `${session.sourceLabel} [${session.origin}]`,
            selected: selectedExternalSession?.id === session.id,
            dim: true,
            onSelect: () => {
                setSelectedItemKey(`ext:${session.id}`);
            },
        })),
    ];

    return (
        <TerminalShell
            routePath={
                selectedExternalSession
                    ? `/agents/${selectedExternalSession.codexThreadId}`
                    : activeAgent
                      ? `/agents/${activeAgent.logicalName}`
                      : '/agents'
            }
            activeNav="agents"
            health={healthQuery.data}
            runtime={runtimeQuery.data}
            pendingApprovalCount={(approvalsQuery.data ?? []).length}
            latestSeq={Math.max(eventsQuery.data?.asOfSeq ?? 0, streamStatus.lastSeq)}
            modeLabel="AGENT"
            splitMain
            footerCounters={[
                selectedExternalSession
                    ? `${selectedExternalSession.sourceLabel} (${selectedExternalSession.origin})`
                    : activeAgent
                      ? activeAgent.logicalName
                      : 'no agent',
                selectedExternalSession
                    ? `read-only · ${selectedExternalSession.completeness}`
                    : isStopping
                      ? 'stopping'
                      : (activeTurnStatus ?? 'idle'),
            ]}
            contextHeading="# agents"
            contextItems={agentContextItems}
            onEmergencyStopComplete={() => {
                void queryClient.invalidateQueries({ queryKey: ['health'] });
                void queryClient.invalidateQueries({ queryKey: ['attempts'] });
            }}
        >
            {agentsQuery.isLoading ? (
                <div className="dc-pad-20 dc-dim">loading agents...</div>
            ) : agents.length === 0 && externalSessions.length === 0 ? (
                <div className="dc-pad-20">
                    <div className="dc-box dc-dim">
                        no managed or observed agents yet. dispatch a task from{' '}
                        <Link to="/overview" className="dc-underline">
                            01 overview
                        </Link>
                        .
                    </div>
                </div>
            ) : selectedExternalSession !== undefined ? (
                <div className="dc-split-pane">
                    <section aria-label="External session" className="dc-pane-primary">
                        <div className="dc-flex-row dc-gap-8">
                            {agents.map((agent) => (
                                <button
                                    key={agent.id}
                                    type="button"
                                    className="dc-btn-secondary"
                                    onClick={() => {
                                        setSelectedItemKey(`agt:${agent.id}`);
                                    }}
                                >
                                    {agent.logicalName} ({agent.managedMode})
                                </button>
                            ))}
                            {externalSessions.map((ext) => (
                                <button
                                    key={ext.id}
                                    type="button"
                                    className={
                                        ext.id === selectedExternalSession.id
                                            ? 'dc-btn-primary'
                                            : 'dc-btn-secondary'
                                    }
                                    onClick={() => {
                                        setSelectedItemKey(`ext:${ext.id}`);
                                    }}
                                >
                                    {ext.sourceLabel} ({ext.origin})
                                </button>
                            ))}
                        </div>

                        <div className="dc-flex-between dc-gap-8">
                            <span>
                                {selectedExternalSession.sourceLabel}{' '}
                                <span className="dc-badge">{selectedExternalSession.origin}</span>{' '}
                                <span className="dc-dim">
                                    · thread {selectedExternalSession.codexThreadId} · completeness{' '}
                                    {selectedExternalSession.completeness}
                                </span>
                            </span>
                            <span className="dc-dim">
                                freshness {formatEventTime(selectedExternalSession.freshnessAt)}
                            </span>
                        </div>

                        <div className="dc-box-strong">
                            read-only {selectedExternalSession.origin} session — steer, interrupt,
                            dispatch, and follow-up controls are disabled.{' '}
                            {selectedExternalSession.includedInManagedQuota
                                ? ''
                                : 'Not counted in managed task/run quota.'}
                            {selectedExternalSession.completenessReason
                                ? ` (${selectedExternalSession.completenessReason})`
                                : ''}
                        </div>

                        {externalDetailQuery.isLoading ? (
                            <div className="dc-dim">loading external session detail...</div>
                        ) : externalDetailQuery.data ? (
                            <>
                                {externalDetailQuery.data.turns.length === 0 ? (
                                    <div className="dc-box dc-dim">
                                        no turns captured in external session snapshot.
                                    </div>
                                ) : (
                                    externalDetailQuery.data.turns.map((turn, idx) => (
                                        <article
                                            key={turn.turnId}
                                            className="dc-box dc-flex-col dc-gap-4"
                                        >
                                            <div>
                                                <span className="dc-dim">
                                                    turn #{String(idx + 1)} ›{' '}
                                                </span>
                                                <b>{turn.turnId}</b>{' '}
                                                <span className="dc-dim">· {turn.status}</span>
                                            </div>
                                            {turn.summary ? (
                                                <div className="dc-output">{turn.summary}</div>
                                            ) : null}
                                            <div className="dc-dim dc-text-12">
                                                input {formatTokenCount(turn.inputTokens)} · cached{' '}
                                                {formatTokenCount(turn.cachedInputTokens)} · output{' '}
                                                {formatTokenCount(turn.outputTokens)} · total{' '}
                                                {formatTokenCount(turn.totalTokens)}
                                            </div>
                                        </article>
                                    ))
                                )}
                                <div className="dc-dashed-divider dc-dim">
                                    external summary: input{' '}
                                    {formatTokenCount(
                                        externalDetailQuery.data.usageSummary.inputTokens,
                                    )}{' '}
                                    · cached{' '}
                                    {formatTokenCount(
                                        externalDetailQuery.data.usageSummary.cachedInputTokens,
                                    )}{' '}
                                    · output{' '}
                                    {formatTokenCount(
                                        externalDetailQuery.data.usageSummary.outputTokens,
                                    )}{' '}
                                    · total{' '}
                                    {formatTokenCount(
                                        externalDetailQuery.data.usageSummary.totalTokens,
                                    )}
                                </div>
                            </>
                        ) : null}
                    </section>
                </div>
            ) : activeAgent === undefined ? (
                <div className="dc-pad-20 dc-dim">select an agent...</div>
            ) : (
                <div className="dc-split-pane">
                    <section aria-label="Turns" className="dc-pane-primary">
                        {agents.length > 1 || externalSessions.length > 0 ? (
                            <div className="dc-flex-row dc-gap-8">
                                {agents.map((agent) => (
                                    <button
                                        key={agent.id}
                                        type="button"
                                        className={
                                            agent.id === activeAgent.id
                                                ? 'dc-btn-primary'
                                                : 'dc-btn-secondary'
                                        }
                                        onClick={() => {
                                            setSelectedItemKey(`agt:${agent.id}`);
                                        }}
                                    >
                                        {agent.logicalName} ({agent.managedMode})
                                    </button>
                                ))}
                                {externalSessions.map((ext) => (
                                    <button
                                        key={ext.id}
                                        type="button"
                                        className="dc-btn-secondary"
                                        onClick={() => {
                                            setSelectedItemKey(`ext:${ext.id}`);
                                        }}
                                    >
                                        {ext.sourceLabel} ({ext.origin})
                                    </button>
                                ))}
                                <button
                                    type="button"
                                    className="dc-btn-secondary dc-btn-sm"
                                    disabled={importPending}
                                    onClick={() => {
                                        void handleImportThreads();
                                    }}
                                >
                                    {importPending ? '[ importing... ]' : '[ import threads ]'}
                                </button>
                            </div>
                        ) : null}

                        <div className="dc-flex-between dc-gap-8">
                            <span>
                                {activeAgent.logicalName}{' '}
                                <span className="dc-dim">
                                    · {activeTask?.title ?? 'no task'} · attempt{' '}
                                    {activeAttempt ? String(activeAttempt.attemptNo) : 'N/A'} ·
                                    thread {activeAttempt?.threadId ?? 'N/A'}
                                </span>
                            </span>
                            <span className="dc-dim">mode: {activeAgent.managedMode}</span>
                        </div>

                        {usageRecords.length === 0 ? (
                            <div className="dc-box dc-dim">
                                {activeAttempt
                                    ? `attempt ${activeAttempt.id} (${activeAttempt.state}) — waiting for turn usage records.`
                                    : 'no attempts recorded for this agent.'}
                            </div>
                        ) : (
                            usageRecords.map((usageRecord, index) => {
                                const turnEvents = attemptEvents.filter(
                                    (ev) => ev.scope?.turnId === usageRecord.turnId,
                                );
                                return (
                                    <article key={usageRecord.id} className="dc-flex-col dc-gap-6">
                                        <div>
                                            <span className="dc-dim">
                                                turn #{String(index + 1)} ›{' '}
                                            </span>
                                            <span>{usageRecord.turnId}</span>{' '}
                                            <span className="dc-dim">
                                                · {usageRecord.status}
                                                {usageRecord.sharedTurnUsage
                                                    ? ' · shared_turn_usage'
                                                    : ''}
                                            </span>
                                        </div>

                                        {turnEvents.length > 0 ? (
                                            <div className="dc-output dc-indent-16">
                                                {turnEvents.map((ev) => {
                                                    const artifactId = getArtifactId(ev);
                                                    return (
                                                        <div key={ev.eventId}>
                                                            <div>{formatTurnEventLine(ev)}</div>
                                                            {artifactId !== null ? (
                                                                <TurnArtifactToggle
                                                                    artifactId={artifactId}
                                                                />
                                                            ) : null}
                                                        </div>
                                                    );
                                                })}
                                            </div>
                                        ) : null}

                                        <UsageCard usage={usageRecord} />
                                    </article>
                                );
                            })
                        )}

                        <AttemptTotalSummary
                            usageRecords={usageRecords}
                            softLimitRaw={settingsQuery.data?.config.budget?.defaultSoftTokenLimit}
                        />

                        {threadTreeQuery.data &&
                        (threadTreeQuery.data.root.children.length > 0 ||
                            threadTreeQuery.data.unobservedDelegatedWork) ? (
                            <section
                                className="dc-dashed-divider dc-flex-col dc-gap-6"
                                aria-label="Subagent tree"
                            >
                                <div className="dc-dim">
                                    ── native subagent tree · scope{' '}
                                    {threadTreeQuery.data.usageScope} ──
                                </div>
                                {threadTreeQuery.data.unobservedDelegatedWork ? (
                                    <div className="dc-banner-warn">
                                        <b>[UNOBSERVED DELEGATED WORK]</b>{' '}
                                        {threadTreeQuery.data.unobservedReason ??
                                            'Delegated subagent turn attribution has unverified gaps.'}
                                    </div>
                                ) : null}
                                <SubagentTreeBranch node={threadTreeQuery.data.root} />
                            </section>
                        ) : null}

                        {activeTask !== undefined &&
                        (taskAlerts.length > 0 ||
                            taskRecommendations.length > 0 ||
                            supervisorNotice !== null ||
                            supervisorError !== null) ? (
                            <section
                                className="dc-dashed-divider dc-flex-col dc-gap-8"
                                aria-label="Task alerts and supervisor"
                            >
                                <div className="dc-dim">
                                    ── alerts &amp; supervisor ({String(taskAlerts.length)} alerts ·{' '}
                                    {String(taskRecommendations.length)} recommendations) ──
                                </div>
                                {supervisorNotice !== null ? (
                                    <div className="dc-output">{supervisorNotice}</div>
                                ) : null}
                                {supervisorError !== null ? (
                                    <div className="dc-alert-inverse" role="alert">
                                        <b>[SUPERVISOR ERROR]</b> {supervisorError}
                                    </div>
                                ) : null}
                                {taskAlerts.map((alert) => (
                                    <div key={alert.id} className="dc-message-card">
                                        <div className="dc-flex-between dc-gap-8">
                                            <span>
                                                <b>[ALERT {alert.severity}]</b> {alert.title}
                                            </span>
                                            <span className="dc-dim">{alert.state}</span>
                                        </div>
                                        <div className="dc-dim">{alert.summary}</div>
                                        <div>
                                            <button
                                                type="button"
                                                className="dc-btn-secondary dc-btn-sm"
                                                disabled={supervisorBusyId === alert.id}
                                                onClick={() => {
                                                    void handleAskSupervisor(alert);
                                                }}
                                            >
                                                [ ask supervisor ]
                                            </button>
                                        </div>
                                    </div>
                                ))}
                                {taskRecommendations.map((rec) => (
                                    <div key={rec.id} className="dc-message-card">
                                        <div className="dc-flex-between dc-gap-8">
                                            <span className="dc-accent">
                                                [SUPERVISOR {rec.recommendationType}]
                                            </span>
                                            <span className="dc-badge">{rec.status}</span>
                                        </div>
                                        <div className="dc-output">{rec.assessment}</div>
                                        <div className="dc-dim">
                                            reason: {rec.payload.reason} · confidence{' '}
                                            {rec.confidence}
                                        </div>
                                        {rec.status === 'PENDING' ? (
                                            <div className="dc-flex-row dc-gap-8">
                                                <button
                                                    type="button"
                                                    className="dc-btn-primary dc-btn-sm"
                                                    disabled={supervisorBusyId === rec.id}
                                                    onClick={() => {
                                                        void handleApproveRec(rec);
                                                    }}
                                                >
                                                    [ approve ]
                                                </button>
                                                <button
                                                    type="button"
                                                    className="dc-btn-secondary dc-btn-sm"
                                                    disabled={supervisorBusyId === rec.id}
                                                    onClick={() => {
                                                        void handleRejectRec(rec);
                                                    }}
                                                >
                                                    [ reject ]
                                                </button>
                                            </div>
                                        ) : null}
                                    </div>
                                ))}
                            </section>
                        ) : null}

                        {activeTask !== undefined &&
                        (qaMessages.length > 0 || messagesQuery.isSuccess) ? (
                            <section
                                className="dc-dashed-divider dc-flex-col dc-gap-8"
                                aria-label="Task questions and blockers"
                            >
                                <div className="dc-dim">
                                    ── questions &amp; blockers ({String(qaMessages.length)}) ──
                                </div>
                                {qaReceipt !== null ? (
                                    <div className="dc-output">{qaReceipt}</div>
                                ) : null}
                                {qaError !== null ? (
                                    <div className="dc-alert-inverse" role="alert">
                                        <b>[MESSAGE ERROR]</b> {qaError}
                                    </div>
                                ) : null}
                                {qaMessages.length === 0 ? (
                                    <div className="dc-dim">
                                        no open questions or blockers for this task.
                                    </div>
                                ) : (
                                    qaMessages.map((msg) => {
                                        const draft = qaDrafts[msg.id] ?? '';
                                        return (
                                            <div key={msg.id} className="dc-message-card">
                                                <div className="dc-flex-between dc-gap-8">
                                                    <div className="dc-flex-row dc-gap-8">
                                                        <span className="dc-badge">{msg.type}</span>
                                                        <span className="dc-badge-accent">
                                                            {msg.state}
                                                        </span>
                                                        {msg.trustLevel === 'untrusted_agent' ? (
                                                            <span className="dc-badge">
                                                                untrusted_agent
                                                            </span>
                                                        ) : null}
                                                    </div>
                                                    <span className="dc-dim dc-text-12">
                                                        {formatEventTime(msg.createdAt)}
                                                    </span>
                                                </div>
                                                <div className="dc-output">
                                                    {formatMessageText(msg.content)}
                                                </div>
                                                {msg.state !== 'ACKNOWLEDGED' ? (
                                                    <div className="dc-flex-row dc-gap-8">
                                                        <input
                                                            type="text"
                                                            className="dc-input dc-input-sm"
                                                            aria-label={`Answer ${msg.id}`}
                                                            placeholder="type answer..."
                                                            value={draft}
                                                            onChange={(event) => {
                                                                const val = event.target.value;
                                                                setQaDrafts((prev) => ({
                                                                    ...prev,
                                                                    [msg.id]: val,
                                                                }));
                                                            }}
                                                        />
                                                        <button
                                                            type="button"
                                                            className="dc-btn-primary dc-btn-sm"
                                                            disabled={
                                                                qaPendingId === msg.id ||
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
                            </section>
                        ) : null}

                        {activeTask !== undefined &&
                        (activeTask.status === 'VALIDATING' ||
                            activeTask.status === 'REVIEWING' ||
                            activeTask.status === 'AWAITING_ACCEPTANCE') ? (
                            <div className="dc-flex-row dc-gap-8">
                                <button
                                    type="button"
                                    className="dc-btn-secondary"
                                    onClick={() => {
                                        void handleTaskLifecycle('revalidate');
                                    }}
                                >
                                    [ run scope gate ]
                                </button>
                                <button
                                    type="button"
                                    className="dc-btn-primary"
                                    onClick={() => {
                                        void handleTaskLifecycle('accept');
                                    }}
                                >
                                    [ accept task ]
                                </button>
                            </div>
                        ) : null}

                        <form onSubmit={handleSteerSubmit} className="dc-flex-col dc-gap-8 dc-mt-4">
                            <label htmlFor="steer-input" className="dc-dim">
                                {isTurnActive && activeTurnId
                                    ? `steer → ${activeTurnId} (expectedTurnId)`
                                    : 'follow-up → attempt'}
                            </label>
                            <textarea
                                id="steer-input"
                                rows={2}
                                className="dc-textarea"
                                placeholder="type an instruction for the running turn..."
                                value={steerInput}
                                disabled={activeAgent.managedMode !== 'MANAGED'}
                                onKeyDown={handleSteerKeyDown}
                                onChange={(event) => {
                                    setSteerInput(event.target.value);
                                }}
                            />
                            <div className="dc-flex-row-start dc-gap-8">
                                {activeAgent.managedMode !== 'MANAGED' ? (
                                    <DisabledControl
                                        label="send steer ⏎"
                                        reason={`disabled: ${activeAgent.managedMode} sessions are read-only`}
                                    />
                                ) : isTurnActive ? (
                                    <button
                                        type="submit"
                                        className="dc-btn-primary"
                                        disabled={steerPending || steerInput.trim().length === 0}
                                    >
                                        {steerPending ? '[ sending... ]' : 'send steer ⏎'}
                                    </button>
                                ) : (
                                    <button
                                        type="button"
                                        className="dc-btn-primary"
                                        disabled={
                                            steerPending ||
                                            activeAttempt === undefined ||
                                            steerInput.trim().length === 0
                                        }
                                        onClick={() => {
                                            void handleSendFollowUp();
                                        }}
                                    >
                                        send follow-up ⏎
                                    </button>
                                )}

                                {isStopping ? (
                                    <DisabledControl
                                        label="stopping..."
                                        reason="interrupt sent — waiting for terminal turn event (no automatic file rollback)"
                                    />
                                ) : isTurnActive && activeAgent.managedMode === 'MANAGED' ? (
                                    <button
                                        type="button"
                                        className="dc-btn-secondary"
                                        onClick={() => {
                                            setInterruptConfirmOpen(true);
                                        }}
                                    >
                                        interrupt turn
                                    </button>
                                ) : (
                                    <DisabledControl
                                        label="interrupt turn"
                                        reason="disabled: no active managed turn in progress"
                                    />
                                )}
                            </div>

                            {steerReceipt !== null ? (
                                <div className="dc-output" role="status" aria-live="polite">
                                    {steerReceipt}
                                </div>
                            ) : null}
                            {steerError !== null ? (
                                <div className="dc-alert-inverse" role="alert">
                                    <b>[TURN NOTICE]</b> {steerError}{' '}
                                    {offerFollowUp ? (
                                        <button
                                            type="button"
                                            className="dc-btn-secondary"
                                            onClick={() => {
                                                void handleSendFollowUp();
                                            }}
                                        >
                                            [ send as follow-up ]
                                        </button>
                                    ) : null}
                                </div>
                            ) : null}
                        </form>
                    </section>

                    <aside aria-label="Output and diff" className="dc-pane-inspector">
                        <div className="dc-tabs" role="tablist" aria-label="Attempt inspector tabs">
                            {(['output', 'diff', 'files'] as const).map((tab) => {
                                const isSelected = rightTab === tab;
                                return (
                                    <button
                                        key={tab}
                                        ref={(element) => {
                                            tabRefs.current[tab] = element;
                                        }}
                                        id={`${inspectorIdPrefix}-tab-${tab}`}
                                        type="button"
                                        role="tab"
                                        aria-selected={isSelected}
                                        aria-controls={`${inspectorIdPrefix}-panel`}
                                        tabIndex={isSelected ? 0 : -1}
                                        className={isSelected ? 'dc-tab dc-tab-active' : 'dc-tab'}
                                        onClick={() => {
                                            setRightTab(tab);
                                        }}
                                        onKeyDown={(event) => {
                                            handleRightTabKeyDown(event, tab);
                                        }}
                                    >
                                        {tab}
                                    </button>
                                );
                            })}
                        </div>

                        <div
                            id={`${inspectorIdPrefix}-panel`}
                            role="tabpanel"
                            aria-labelledby={`${inspectorIdPrefix}-tab-${rightTab}`}
                            tabIndex={0}
                        >
                            {rightTab === 'output' ? (
                                <div className="dc-pad-14-18 dc-flex-col dc-gap-8">
                                    {/* Plain-text pre output; never dangerouslySetInnerHTML (SEC-02). */}
                                    {attemptEvents.length === 0 ? (
                                        <pre className="dc-pre-plain">
                                            no attempt output events recorded yet.
                                        </pre>
                                    ) : (
                                        attemptEvents.map((ev) => {
                                            const artifactId = getArtifactId(ev);
                                            if (artifactId !== null) {
                                                return (
                                                    <ArtifactOutputBlock
                                                        key={ev.eventId}
                                                        event={ev}
                                                        artifactId={artifactId}
                                                    />
                                                );
                                            }
                                            return (
                                                <pre key={ev.eventId} className="dc-pre-plain">
                                                    {formatTurnEventLine(ev)}
                                                </pre>
                                            );
                                        })
                                    )}
                                </div>
                            ) : null}

                            {rightTab === 'diff' ? (
                                <div className="dc-pad-14-18">
                                    {activeAttempt === undefined ? (
                                        <div className="dc-dim">no attempt selected.</div>
                                    ) : diffQuery.isLoading ? (
                                        <div className="dc-dim">loading attempt diff...</div>
                                    ) : diffQuery.isError ? (
                                        <div className="dc-alert-inverse" role="alert">
                                            <b>[DIFF ERROR]</b>{' '}
                                            {diffQuery.error instanceof Error
                                                ? diffQuery.error.message
                                                : 'Failed to load attempt diff.'}
                                        </div>
                                    ) : (
                                        <>
                                            {diffQuery.data?.baseSha ? (
                                                <div className="dc-dim dc-mb-8">
                                                    baseSha: {diffQuery.data.baseSha}
                                                </div>
                                            ) : null}
                                            <DiffViewer files={diffQuery.data?.files ?? []} />
                                        </>
                                    )}
                                </div>
                            ) : null}

                            {rightTab === 'files' ? (
                                <div className="dc-pad-14-18">
                                    <div className="dc-dim dc-mb-8">── worktree metadata ──</div>
                                    <pre className="dc-pre-plain">
                                        {activeAttempt
                                            ? `workspaceId: ${activeAttempt.workspaceId ?? 'N/A'}\nbaseSha: ${activeAttempt.baseSha ?? 'N/A'}\nstate: ${activeAttempt.state}`
                                            : 'no attempt selected'}
                                    </pre>
                                </div>
                            ) : null}
                        </div>

                        <div
                            className="dc-pad-0-18-14"
                            role="status"
                            aria-live="polite"
                            aria-atomic="true"
                        >
                            <span className="dc-dim">
                                state:{' '}
                                <StateGlyph
                                    state={
                                        isStopping
                                            ? 'INTERRUPT_REQUESTED'
                                            : (activeTurnStatus ?? 'IDLE')
                                    }
                                    label={isStopping ? 'stopping' : (activeTurnStatus ?? 'IDLE')}
                                />
                            </span>
                        </div>
                    </aside>
                </div>
            )}

            <ConfirmDialog
                open={interruptConfirmOpen}
                title={`Interrupt active turn ${activeTurnId ?? ''}?`}
                scopeDetail={`Agent: ${activeAgent?.logicalName ?? ''}, Attempt: ${String(activeAttempt?.attemptNo ?? '')}. Interrupt stops the model turn cleanly without rolling back files already written in the worktree.`}
                confirmLabel="[ confirm interrupt ]"
                isPending={interruptPending}
                onConfirm={() => {
                    void handleConfirmInterrupt();
                }}
                onCancel={() => {
                    setInterruptConfirmOpen(false);
                }}
            />
        </TerminalShell>
    );
}
