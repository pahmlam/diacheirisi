import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { type ReactElement, type SubmitEvent, useState } from 'react';

import { ConfirmDialog } from '../components/ConfirmDialog';
import { DisabledControl } from '../components/DisabledControl';
import { StateGlyph } from '../components/StateGlyph';
import { TerminalShell } from '../components/TerminalShell';
import {
    approveRecommendation,
    createManualTask,
    fetchAgents,
    fetchAlerts,
    fetchApprovals,
    fetchEvents,
    fetchHealth,
    fetchProjects,
    fetchProjectTasks,
    fetchRecommendations,
    fetchRuns,
    fetchRuntimeStatus,
    fetchSettings,
    performAlertAction,
    performRunAction,
    performTaskAction,
    rejectRecommendation,
} from '../lib/api-client';
import { formatDurationMs, formatEventTime, formatQuotaBar, formatTokenCount } from '../lib/format';
import { useEventStream } from '../lib/sse-client';
import {
    type AlertView,
    type EventEnvelope,
    type RecommendationView,
    type TaskResponse,
} from '../lib/types';

// Formats a single event line as plain text for tail -f events.
function formatEventLine(event: EventEnvelope): string {
    const time = formatEventTime(event.occurredAt);
    const actor =
        event.scope?.agentId ?? event.scope?.taskId ?? event.scope?.projectId ?? event.source;
    const summary =
        typeof event.payload?.['summary'] === 'string'
            ? event.payload['summary']
            : typeof event.payload?.['title'] === 'string'
              ? event.payload['title']
              : (event.scope?.turnId ?? '');
    return `${time}  ${event.type.padEnd(26, ' ')} ${actor.padEnd(20, ' ')} ${summary}`;
}

// Renders Screen 01 Overview matching Main.dc.html composed from live P1 & P2 API endpoints.
export function OverviewPage(): ReactElement {
    const queryClient = useQueryClient();
    const streamStatus = useEventStream(true);

    const healthQuery = useQuery({ queryKey: ['health'], queryFn: fetchHealth });
    const runtimeQuery = useQuery({ queryKey: ['runtime'], queryFn: fetchRuntimeStatus });
    const settingsQuery = useQuery({ queryKey: ['settings'], queryFn: fetchSettings });
    const projectsQuery = useQuery({ queryKey: ['projects'], queryFn: fetchProjects });
    const runsQuery = useQuery({ queryKey: ['runs'], queryFn: () => fetchRuns() });
    const approvalsQuery = useQuery({
        queryKey: ['approvals', 'PENDING'],
        queryFn: () => fetchApprovals('PENDING'),
    });
    const agentsQuery = useQuery({ queryKey: ['agents'], queryFn: fetchAgents });
    const alertsQuery = useQuery({
        queryKey: ['alerts', 'OPEN'],
        queryFn: () => fetchAlerts({ state: 'OPEN' }),
        retry: false,
    });
    const recommendationsQuery = useQuery({
        queryKey: ['recommendations', 'PENDING'],
        queryFn: () => fetchRecommendations({ status: 'PENDING' }),
        retry: false,
    });
    const eventsQuery = useQuery({
        queryKey: ['events', 'recent'],
        queryFn: () => fetchEvents(0, 25, { tail: true }),
    });

    const projects = projectsQuery.data ?? [];
    const trustedProjects = projects.filter((project) => project.trustStatus === 'trusted');

    const tasksQuery = useQuery({
        queryKey: ['tasks', 'all', projects.map((p) => p.id).join(',')],
        queryFn: async () => {
            const batches = await Promise.all(projects.map((p) => fetchProjectTasks(p.id)));
            return batches.flat();
        },
        enabled: projects.length > 0,
    });

    const [selectedProjectId, setSelectedProjectId] = useState('');
    const [taskTitle, setTaskTitle] = useState('');
    const [taskObjective, setTaskObjective] = useState('');
    const [writePathsText, setWritePathsText] = useState('src/**');
    const [dispatchPending, setDispatchPending] = useState(false);
    const [taskActionPendingId, setTaskActionPendingId] = useState<string | null>(null);
    const [dispatchReceipt, setDispatchReceipt] = useState<string | null>(null);
    const [dispatchError, setDispatchError] = useState<string | null>(null);
    const [admissionConfirmMode, setAdmissionConfirmMode] = useState<'pause' | 'resume' | null>(
        null,
    );
    const [admissionPending, setAdmissionPending] = useState(false);
    const [admissionError, setAdmissionError] = useState<string | null>(null);
    const [expandedAlertId, setExpandedAlertId] = useState<string | null>(null);
    const [inboxActionPendingId, setInboxActionPendingId] = useState<string | null>(null);
    const [inboxNotice, setInboxNotice] = useState<string | null>(null);
    const [inboxError, setInboxError] = useState<string | null>(null);

    const health = healthQuery.data;
    const runtime = runtimeQuery.data;
    const runs = runsQuery.data ?? [];
    const tasks = tasksQuery.data ?? [];
    const pendingApprovals = approvalsQuery.data ?? [];
    const openAlerts = alertsQuery.data?.alerts ?? [];
    const riskScore = alertsQuery.data?.riskScore;
    const pendingRecommendations = recommendationsQuery.data ?? [];
    const agents = agentsQuery.data ?? [];
    const liveTail = queryClient.getQueryData<EventEnvelope[]>(['events', 'tail']);
    const recentEvents =
        liveTail && liveTail.length > 0
            ? liveTail.slice(0, 20)
            : [...(eventsQuery.data?.events ?? [])].reverse().slice(0, 20);

    const effectiveProjectId = selectedProjectId || trustedProjects[0]?.id || '';
    const runningRuns = runs.filter((r) => r.status === 'RUNNING');
    const pausedRuns = runs.filter((r) => r.status === 'PAUSED');
    const doneRuns = runs.filter((r) => r.status === 'COMPLETED');
    const maxManagedSlots = settingsQuery.data?.config.scheduler?.maxActiveManagedAttempts ?? 3;

    // Pauses or resumes admission across active workflow runs after explicit operator confirmation.
    async function handleConfirmAdmissionToggle(): Promise<void> {
        if (admissionConfirmMode === null) {
            return;
        }
        setAdmissionPending(true);
        setAdmissionError(null);
        try {
            if (admissionConfirmMode === 'pause') {
                await Promise.all(
                    runningRuns.map((run) =>
                        performRunAction(
                            run.id,
                            {
                                action: 'pause_admission',
                                reason: 'Operator paused run admission from overview',
                            },
                            run.version,
                        ),
                    ),
                );
            } else {
                await Promise.all(
                    pausedRuns.map((run) =>
                        performRunAction(
                            run.id,
                            {
                                action: 'resume',
                                reason: 'Operator resumed run admission from overview',
                            },
                            run.version,
                        ),
                    ),
                );
            }
            setAdmissionConfirmMode(null);
            await queryClient.invalidateQueries({ queryKey: ['runs'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setAdmissionConfirmMode(null);
            setAdmissionError(
                err instanceof Error ? err.message : 'Failed to update run admission state.',
            );
        } finally {
            setAdmissionPending(false);
        }
    }

    // Creates and dispatches a manual P1 task in the selected trusted project.
    async function handleDispatchTask(event: SubmitEvent<HTMLFormElement>): Promise<void> {
        event.preventDefault();
        if (effectiveProjectId.length === 0) {
            return;
        }
        setDispatchPending(true);
        setDispatchError(null);
        setDispatchReceipt(null);
        try {
            const writePaths = writePathsText
                .split(',')
                .map((item) => item.trim())
                .filter((item) => item.length > 0);
            const created = await createManualTask(effectiveProjectId, {
                title: taskTitle.trim(),
                objective: taskObjective.trim(),
                scope: {
                    readPaths: ['**'],
                    writePaths,
                    deniedPaths: ['.git/**', '.env*'],
                    workspaceMode: 'isolated-write',
                    enforcement: 'verify-and-gate',
                },
            });
            const dispatched = await performTaskAction(
                created.id,
                { action: 'dispatch', reason: 'Manual dispatch from overview' },
                created.version,
            );
            setDispatchReceipt(`dispatched task ${dispatched.id} · status ${dispatched.status}`);
            setTaskTitle('');
            setTaskObjective('');
            await queryClient.invalidateQueries({ queryKey: ['tasks'] });
            await queryClient.invalidateQueries({ queryKey: ['agents'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setDispatchError(
                err instanceof Error ? err.message : 'Failed to create or dispatch task.',
            );
        } finally {
            setDispatchPending(false);
        }
    }

    // Executes a task lifecycle action (dispatch|revalidate|accept|cancel) with If-Match.
    async function handleTaskAction(
        task: TaskResponse,
        action: 'dispatch' | 'revalidate' | 'accept' | 'cancel',
    ): Promise<void> {
        setTaskActionPendingId(task.id);
        setDispatchError(null);
        setDispatchReceipt(null);
        try {
            const updated = await performTaskAction(
                task.id,
                { action, reason: `Overview action: ${action}` },
                task.version,
            );
            setDispatchReceipt(`task ${updated.id} · ${action} → ${updated.status}`);
            await queryClient.invalidateQueries({ queryKey: ['tasks'] });
            await queryClient.invalidateQueries({ queryKey: ['agents'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setDispatchError(err instanceof Error ? err.message : `Task ${action} failed.`);
        } finally {
            setTaskActionPendingId(null);
        }
    }

    const canDispatchReason = health?.emergencyStopActive
        ? 'disabled: global E-STOP is active'
        : health && !health.runtimeConnected
          ? 'disabled: Codex runtime is not connected (check /setup)'
          : trustedProjects.length === 0
            ? 'disabled: register and trust a project on /projects first'
            : taskTitle.trim().length === 0 || taskObjective.trim().length === 0
              ? 'disabled: enter both task title and objective'
              : null;

    const busyAgentsCount = agents.filter((a) => a.state === 'ACTIVE').length;
    const supervisorBusyCount = agents.filter(
        (a) => a.logicalName === 'supervisor' && a.state === 'ACTIVE',
    ).length;
    const quotaUsed = runtime?.quotaFiveHourUsedPercent;
    const quotaFresh = runtime?.quotaFreshnessSeconds;

    // Acknowledges an open alert from the overview inbox with If-Match concurrency.
    async function handleAcknowledgeAlert(alert: AlertView): Promise<void> {
        setInboxActionPendingId(alert.id);
        setInboxError(null);
        setInboxNotice(null);
        try {
            const updated = await performAlertAction(
                alert.id,
                { action: 'acknowledge', reason: 'Acknowledged from overview inbox' },
                alert.version,
            );
            setInboxNotice(`acknowledged alert ${updated.id}`);
            await queryClient.invalidateQueries({ queryKey: ['alerts'] });
            await queryClient.invalidateQueries({ queryKey: ['notifications'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setInboxError(err instanceof Error ? err.message : 'Failed to acknowledge alert.');
        } finally {
            setInboxActionPendingId(null);
        }
    }

    // Approves a pending Supervisor recommendation via normal backend control services.
    async function handleApproveRecommendation(rec: RecommendationView): Promise<void> {
        setInboxActionPendingId(rec.id);
        setInboxError(null);
        setInboxNotice(null);
        try {
            const outcome = await approveRecommendation(rec.id, 'Approved in overview inbox');
            setInboxNotice(
                `approved ${rec.recommendationType} (${outcome.executedAction ?? outcome.recommendation.status})`,
            );
            await queryClient.invalidateQueries({ queryKey: ['recommendations'] });
            await queryClient.invalidateQueries({ queryKey: ['alerts'] });
            await queryClient.invalidateQueries({ queryKey: ['tasks'] });
            await queryClient.invalidateQueries({ queryKey: ['attempts'] });
            await queryClient.invalidateQueries({ queryKey: ['runs'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setInboxError(err instanceof Error ? err.message : 'Failed to approve recommendation.');
        } finally {
            setInboxActionPendingId(null);
        }
    }

    // Rejects a pending Supervisor recommendation with an audited reason.
    async function handleRejectRecommendation(rec: RecommendationView): Promise<void> {
        setInboxActionPendingId(rec.id);
        setInboxError(null);
        setInboxNotice(null);
        try {
            await rejectRecommendation(rec.id, 'Rejected in overview inbox');
            setInboxNotice(`rejected recommendation ${rec.id}`);
            await queryClient.invalidateQueries({ queryKey: ['recommendations'] });
            await queryClient.invalidateQueries({ queryKey: ['alerts'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setInboxError(err instanceof Error ? err.message : 'Failed to reject recommendation.');
        } finally {
            setInboxActionPendingId(null);
        }
    }

    const projectContext = projects.map((project) => ({
        label: project.trustStatus === 'trusted' ? project.name : `${project.name} [untrusted]`,
        dim: project.trustStatus !== 'trusted',
        to: '/projects',
    }));

    const admissionHeaderControl =
        runningRuns.length > 0 ? (
            <button
                type="button"
                className="dc-btn-secondary"
                onClick={() => {
                    setAdmissionError(null);
                    setAdmissionConfirmMode('pause');
                }}
            >
                [ pause admission ]
            </button>
        ) : pausedRuns.length > 0 ? (
            <button
                type="button"
                className="dc-btn-secondary"
                onClick={() => {
                    setAdmissionError(null);
                    setAdmissionConfirmMode('resume');
                }}
            >
                [ resume admission ]
            </button>
        ) : (
            <button
                type="button"
                className="dc-btn-secondary"
                disabled
                title="No active RUNNING workflow runs to pause"
            >
                [ pause admission ]
            </button>
        );

    return (
        <TerminalShell
            routePath="/overview"
            activeNav="overview"
            health={health}
            runtime={runtime}
            pendingApprovalCount={pendingApprovals.length}
            latestSeq={Math.max(eventsQuery.data?.asOfSeq ?? 0, streamStatus.lastSeq)}
            modeLabel="NORMAL"
            headerActions={admissionHeaderControl}
            footerCounters={[
                `stream ${streamStatus.connectionState}`,
                streamStatus.gapDetected ? 'resyncing' : `cursor ${String(streamStatus.lastSeq)}`,
            ]}
            contextHeading="# projects"
            contextItems={projectContext}
            onEmergencyStopComplete={() => {
                void queryClient.invalidateQueries({ queryKey: ['health'] });
                void queryClient.invalidateQueries({ queryKey: ['runs'] });
                void queryClient.invalidateQueries({ queryKey: ['tasks'] });
            }}
        >
            {admissionError !== null ? (
                <div className="dc-alert-inverse" role="alert">
                    <b>[ADMISSION ERROR]</b> {admissionError}
                </div>
            ) : null}

            {healthQuery.isLoading ? (
                <div className="dc-dim">loading overview status...</div>
            ) : healthQuery.isError ? (
                <div className="dc-alert-inverse" role="alert">
                    <b>[ERROR]</b>{' '}
                    {healthQuery.error instanceof Error
                        ? healthQuery.error.message
                        : 'Unable to load control plane health.'}
                </div>
            ) : (
                <>
                    <section>
                        <div className="dc-dim">$ diacheirisi status</div>
                        <div className="dc-kpi-grid">
                            <div className="dc-kpi-cell">
                                <div className="dc-dim">RUNS</div>
                                <div className="dc-kpi-value">
                                    {formatTokenCount(runningRuns.length)}{' '}
                                    <span className="dc-kpi-sub">running</span>
                                </div>
                                <div className="dc-dim">
                                    {formatTokenCount(pausedRuns.length)} paused ·{' '}
                                    {formatTokenCount(doneRuns.length)} done
                                </div>
                            </div>

                            <div className="dc-kpi-cell">
                                <div className="dc-dim">AGENT SLOTS</div>
                                <div className="dc-kpi-value">
                                    {formatTokenCount(busyAgentsCount)}/
                                    {formatTokenCount(maxManagedSlots)}{' '}
                                    <span className="dc-kpi-sub">busy</span>
                                </div>
                                <div className="dc-dim">
                                    supervisor {String(supervisorBusyCount)}/1 ·{' '}
                                    {formatTokenCount(agents.length)} agents
                                </div>
                            </div>

                            <div className="dc-kpi-cell">
                                <div className="dc-dim">INBOX</div>
                                <div className="dc-kpi-value">
                                    {formatTokenCount(pendingApprovals.length)}{' '}
                                    <span className="dc-kpi-sub">approvals</span>
                                </div>
                                <div className="dc-dim">
                                    {openAlerts.length > 0
                                        ? `${String(openAlerts.length)} alert${openAlerts.length === 1 ? '' : 's'}${
                                              riskScore?.score !== null &&
                                              riskScore?.score !== undefined
                                                  ? ` · risk ${String(riskScore.score)}`
                                                  : ''
                                          }`
                                        : health?.emergencyStopActive
                                          ? 'E-STOP ACTIVE'
                                          : 'normal'}
                                </div>
                            </div>

                            <div className="dc-kpi-cell">
                                <div className="dc-dim">QUOTA · 5h WINDOW</div>
                                <div className="dc-quota-bar">{formatQuotaBar(quotaUsed)}</div>
                                <div className="dc-dim">
                                    {quotaUsed !== null && quotaUsed !== undefined
                                        ? `${String(Math.round(quotaUsed))}% used · fresh ${quotaFresh !== null && quotaFresh !== undefined ? `${String(quotaFresh)}s` : 'N/A'}`
                                        : `N/A · ${runtime?.connected ? 'runtime connected' : 'runtime offline'}`}
                                </div>
                            </div>
                        </div>
                    </section>

                    <section>
                        <div className="dc-flex-between dc-mb-8">
                            <div className="dc-rule-title">── active runs ──</div>
                            <Link to="/runs" className="dc-dim">
                                [ open run control room → ]
                            </Link>
                        </div>
                        {runs.length === 0 ? (
                            <div className="dc-box dc-dim">
                                no workflow runs yet. create and launch a DAG workflow in{' '}
                                <Link to="/runs" className="dc-underline">
                                    02 runs
                                </Link>
                                .
                            </div>
                        ) : (
                            <div className="dc-table-wrap">
                                <table className="dc-table">
                                    <thead>
                                        <tr>
                                            <th>RUN</th>
                                            <th>GOAL</th>
                                            <th>STATE</th>
                                            <th>TASKS</th>
                                            <th>BLOCKED BY</th>
                                            <th className="dc-num">TOKENS</th>
                                            <th className="dc-num">AGE</th>
                                        </tr>
                                    </thead>
                                    <tbody>
                                        {runs.map((run) => {
                                            const overSoftLimit =
                                                run.softTokenLimit !== null &&
                                                run.softTokenLimit !== undefined &&
                                                /^\d+$/.test(run.softTokenLimit) &&
                                                /^\d+$/.test(run.tokensConsumed) &&
                                                BigInt(run.tokensConsumed) >
                                                    BigInt(run.softTokenLimit);
                                            return (
                                                <tr key={run.id}>
                                                    <td>
                                                        <Link
                                                            to="/runs"
                                                            search={{ runId: run.id }}
                                                            className="dc-underline"
                                                        >
                                                            {run.id}
                                                        </Link>
                                                    </td>
                                                    <td>{run.goalRequest}</td>
                                                    <td>
                                                        <StateGlyph state={run.status} />
                                                    </td>
                                                    <td>{run.tasksSummary} ✓</td>
                                                    <td>
                                                        {run.blockingReasons.length > 0 ? (
                                                            <span className="dc-accent">
                                                                {run.blockingReasons.join(' · ')}
                                                            </span>
                                                        ) : (
                                                            <span className="dc-dim">—</span>
                                                        )}
                                                    </td>
                                                    <td className="dc-num">
                                                        {formatTokenCount(run.tokensConsumed)}
                                                        {overSoftLimit ? (
                                                            <span className="dc-accent"> !</span>
                                                        ) : null}
                                                    </td>
                                                    <td className="dc-num">
                                                        {formatDurationMs(run.ageMs)}
                                                    </td>
                                                </tr>
                                            );
                                        })}
                                    </tbody>
                                </table>
                            </div>
                        )}
                    </section>

                    <section>
                        <div className="dc-rule-title">── manual task (P1 dispatch) ──</div>
                        <form
                            onSubmit={(event) => {
                                void handleDispatchTask(event);
                            }}
                            className="dc-box dc-flex-col dc-gap-10"
                        >
                            <div className="dc-col-2">
                                <label className="dc-flex-col dc-gap-4">
                                    <span className="dc-dim">project (trusted only)</span>
                                    <select
                                        className="dc-select dc-input-sm"
                                        value={effectiveProjectId}
                                        onChange={(event) => {
                                            setSelectedProjectId(event.target.value);
                                        }}
                                    >
                                        {trustedProjects.length === 0 ? (
                                            <option value="">no trusted project</option>
                                        ) : null}
                                        {trustedProjects.map((project) => (
                                            <option key={project.id} value={project.id}>
                                                {project.name} ({project.defaultBaseRef})
                                            </option>
                                        ))}
                                    </select>
                                </label>
                                <label className="dc-flex-col dc-gap-4">
                                    <span className="dc-dim">writePaths (comma-separated)</span>
                                    <input
                                        type="text"
                                        className="dc-input dc-input-sm"
                                        value={writePathsText}
                                        onChange={(event) => {
                                            setWritePathsText(event.target.value);
                                        }}
                                    />
                                </label>
                            </div>
                            <label className="dc-flex-col dc-gap-4">
                                <span className="dc-dim">task title</span>
                                <input
                                    type="text"
                                    className="dc-input dc-input-sm"
                                    placeholder="e.g. add health endpoint tests"
                                    value={taskTitle}
                                    onChange={(event) => {
                                        setTaskTitle(event.target.value);
                                    }}
                                />
                            </label>
                            <label className="dc-flex-col dc-gap-4">
                                <span className="dc-dim">task objective</span>
                                <textarea
                                    rows={2}
                                    className="dc-textarea"
                                    placeholder="instruction for the managed agent in isolated worktree..."
                                    value={taskObjective}
                                    onChange={(event) => {
                                        setTaskObjective(event.target.value);
                                    }}
                                />
                            </label>
                            <div>
                                {canDispatchReason !== null ? (
                                    <DisabledControl
                                        label="[ dispatch task ]"
                                        reason={canDispatchReason}
                                    />
                                ) : (
                                    <button
                                        type="submit"
                                        className="dc-btn-primary"
                                        disabled={dispatchPending}
                                    >
                                        {dispatchPending
                                            ? '[ dispatching... ]'
                                            : '[ dispatch task ]'}
                                    </button>
                                )}
                            </div>
                            {dispatchReceipt !== null ? (
                                <div className="dc-output">receipt: {dispatchReceipt}</div>
                            ) : null}
                            {dispatchError !== null ? (
                                <div className="dc-alert-inverse" role="alert">
                                    <b>[DISPATCH ERROR]</b> {dispatchError}
                                </div>
                            ) : null}
                        </form>
                    </section>

                    <section>
                        <div className="dc-rule-title">── tasks ──</div>
                        {tasks.length === 0 ? (
                            <div className="dc-box dc-dim">no tasks created yet.</div>
                        ) : (
                            <div className="dc-table-wrap">
                                <table className="dc-table">
                                    <thead>
                                        <tr>
                                            <th>TASK</th>
                                            <th>TITLE</th>
                                            <th>STATE</th>
                                            <th>BLOCKED BY</th>
                                            <th>ATTEMPT</th>
                                            <th>ACTIONS</th>
                                        </tr>
                                    </thead>
                                    <tbody>
                                        {tasks.map((task) => {
                                            const busy = taskActionPendingId === task.id;
                                            return (
                                                <tr key={task.id}>
                                                    <td>{task.id}</td>
                                                    <td>{task.title}</td>
                                                    <td>
                                                        <StateGlyph state={task.status} />
                                                    </td>
                                                    <td>
                                                        {task.blockingReasons.length > 0 ? (
                                                            <span className="dc-accent">
                                                                {task.blockingReasons.join(' · ')}
                                                            </span>
                                                        ) : (
                                                            <span className="dc-dim">—</span>
                                                        )}
                                                    </td>
                                                    <td className="dc-dim">
                                                        {task.activeAttemptId ?? '—'}
                                                    </td>
                                                    <td>
                                                        <div className="dc-flex-row dc-gap-6">
                                                            {task.status === 'READY' ||
                                                            task.status === 'PENDING' ? (
                                                                <button
                                                                    type="button"
                                                                    className="dc-btn-secondary"
                                                                    disabled={busy}
                                                                    onClick={() => {
                                                                        void handleTaskAction(
                                                                            task,
                                                                            'dispatch',
                                                                        );
                                                                    }}
                                                                >
                                                                    [ dispatch ]
                                                                </button>
                                                            ) : null}
                                                            {task.status === 'VALIDATING' ||
                                                            task.status === 'REVIEWING' ||
                                                            task.status ===
                                                                'AWAITING_ACCEPTANCE' ? (
                                                                <>
                                                                    <button
                                                                        type="button"
                                                                        className="dc-btn-secondary"
                                                                        disabled={busy}
                                                                        onClick={() => {
                                                                            void handleTaskAction(
                                                                                task,
                                                                                'revalidate',
                                                                            );
                                                                        }}
                                                                    >
                                                                        [ scope gate ]
                                                                    </button>
                                                                    <button
                                                                        type="button"
                                                                        className="dc-btn-primary"
                                                                        disabled={busy}
                                                                        onClick={() => {
                                                                            void handleTaskAction(
                                                                                task,
                                                                                'accept',
                                                                            );
                                                                        }}
                                                                    >
                                                                        [ accept ]
                                                                    </button>
                                                                </>
                                                            ) : null}
                                                            {task.status === 'RUNNING' ? (
                                                                <button
                                                                    type="button"
                                                                    className="dc-btn-secondary"
                                                                    disabled={busy}
                                                                    onClick={() => {
                                                                        void handleTaskAction(
                                                                            task,
                                                                            'cancel',
                                                                        );
                                                                    }}
                                                                >
                                                                    [ cancel ]
                                                                </button>
                                                            ) : null}
                                                        </div>
                                                    </td>
                                                </tr>
                                            );
                                        })}
                                    </tbody>
                                </table>
                            </div>
                        )}
                    </section>

                    <div className="dc-flex-row-start dc-gap-28">
                        <section className="dc-flex-panel">
                            <div className="dc-rule-title">── inbox ──</div>
                            {inboxNotice !== null ? (
                                <div className="dc-box dc-mb-8">{inboxNotice}</div>
                            ) : null}
                            {inboxError !== null ? (
                                <div className="dc-alert-inverse dc-mb-8" role="alert">
                                    <b>[INBOX ERROR]</b> {inboxError}
                                </div>
                            ) : null}
                            <div className="dc-box-flush">
                                {health?.emergencyStopActive ? (
                                    <div className="dc-alert-inverse">
                                        <b>[ALERT CRITICAL]</b> global emergency stop is active
                                        <br />
                                        all new admission halted until operator re-enables
                                    </div>
                                ) : null}
                                {openAlerts.map((alert) => {
                                    const isInverse =
                                        alert.severity === 'CRITICAL' || alert.severity === 'HIGH';
                                    const isExpanded = expandedAlertId === alert.id;
                                    const busy = inboxActionPendingId === alert.id;
                                    return (
                                        <div
                                            key={alert.id}
                                            className={
                                                isInverse
                                                    ? 'dc-alert-inverse dc-inbox-row'
                                                    : 'dc-inbox-row'
                                            }
                                        >
                                            <div>
                                                <b>[ALERT {alert.severity}]</b> {alert.title}
                                                {alert.occurrenceCount > 1
                                                    ? ` ×${String(alert.occurrenceCount)}`
                                                    : ''}
                                            </div>
                                            <div>
                                                {alert.summary} · {alert.targetRef}
                                            </div>
                                            <div className="dc-flex-row dc-gap-8 dc-mt-6">
                                                <button
                                                    type="button"
                                                    className="dc-btn-secondary dc-btn-sm"
                                                    onClick={() => {
                                                        setExpandedAlertId(
                                                            isExpanded ? null : alert.id,
                                                        );
                                                    }}
                                                >
                                                    [ view evidence ]
                                                </button>
                                                <button
                                                    type="button"
                                                    className="dc-btn-secondary dc-btn-sm"
                                                    disabled={busy}
                                                    onClick={() => {
                                                        void handleAcknowledgeAlert(alert);
                                                    }}
                                                >
                                                    [ acknowledge ]
                                                </button>
                                            </div>
                                            {isExpanded ? (
                                                <pre className="dc-pre-plain dc-mt-6">
                                                    {`detector: ${alert.detectorKey}@${alert.detectorVersion}\nconfidence: ${alert.confidence}\nevidence: ${alert.evidenceRefs.length > 0 ? alert.evidenceRefs.join(', ') : 'none'}\nmetrics: ${JSON.stringify(alert.metrics)}`}
                                                </pre>
                                            ) : null}
                                        </div>
                                    );
                                })}
                                {pendingRecommendations.map((rec) => {
                                    const busy = inboxActionPendingId === rec.id;
                                    return (
                                        <div key={rec.id} className="dc-inbox-row">
                                            <div>
                                                <span className="dc-accent">
                                                    [SUPERVISOR {rec.recommendationType}]
                                                </span>{' '}
                                                {rec.assessment}
                                            </div>
                                            <div className="dc-dim">
                                                confidence {rec.confidence} · {rec.payload.reason}
                                            </div>
                                            <div className="dc-flex-row dc-gap-8 dc-mt-6">
                                                <button
                                                    type="button"
                                                    className="dc-btn-primary dc-btn-sm"
                                                    disabled={busy}
                                                    onClick={() => {
                                                        void handleApproveRecommendation(rec);
                                                    }}
                                                >
                                                    [ approve rec ]
                                                </button>
                                                <button
                                                    type="button"
                                                    className="dc-btn-secondary dc-btn-sm"
                                                    disabled={busy}
                                                    onClick={() => {
                                                        void handleRejectRecommendation(rec);
                                                    }}
                                                >
                                                    [ reject rec ]
                                                </button>
                                            </div>
                                        </div>
                                    );
                                })}
                                {pendingApprovals.map((apr) => (
                                    <Link key={apr.id} to="/approvals" className="dc-inbox-row">
                                        <span className="dc-accent">[APPROVAL]</span> {apr.method}{' '}
                                        <span className="dc-dim">{apr.command ?? ''}</span>
                                        <br />
                                        <span className="dc-dim">
                                            {apr.threadId} · {apr.turnId}
                                        </span>
                                    </Link>
                                ))}
                                {!health?.emergencyStopActive &&
                                openAlerts.length === 0 &&
                                pendingRecommendations.length === 0 &&
                                pendingApprovals.length === 0 ? (
                                    <div className="dc-dim dc-inbox-row">
                                        inbox clear — no pending approvals.
                                    </div>
                                ) : null}
                            </div>
                        </section>

                        <section className="dc-flex-panel">
                            <div className="dc-rule-title">── agents ──</div>
                            <div className="dc-box dc-flex-col dc-gap-8">
                                {agents.length === 0 ? (
                                    <div className="dc-dim">no agents registered yet.</div>
                                ) : (
                                    agents.map((agent) => (
                                        <div key={agent.id}>
                                            <Link to="/agents">{agent.logicalName}</Link>{' '}
                                            <span className="dc-dim">[{agent.managedMode}]</span>
                                            <br />
                                            <span className="dc-dim">└─</span>{' '}
                                            <span>{agent.state}</span>
                                        </div>
                                    ))
                                )}
                            </div>
                        </section>
                    </div>

                    <section>
                        <div className="dc-rule-title">── tail -f events ──</div>
                        <pre className="dc-pre">
                            {recentEvents.length === 0
                                ? 'waiting for events...'
                                : recentEvents.map(formatEventLine).join('\n')}
                        </pre>
                    </section>
                </>
            )}

            <ConfirmDialog
                open={admissionConfirmMode !== null}
                title={
                    admissionConfirmMode === 'pause'
                        ? `Pause new task admission across ${String(runningRuns.length)} running run(s)?`
                        : `Resume task admission across ${String(pausedRuns.length)} paused run(s)?`
                }
                scopeDetail={
                    admissionConfirmMode === 'pause'
                        ? `Runs: ${runningRuns.map((r) => r.id).join(', ')}. Active turns finish cleanly without rollback; no new tasks are admitted until resumed.`
                        : `Runs: ${pausedRuns.map((r) => r.id).join(', ')}. Scheduler will re-evaluate READY tasks and resume admission.`
                }
                confirmLabel={
                    admissionConfirmMode === 'pause'
                        ? '[ confirm pause admission ]'
                        : '[ confirm resume admission ]'
                }
                isPending={admissionPending}
                onConfirm={() => {
                    void handleConfirmAdmissionToggle();
                }}
                onCancel={() => {
                    setAdmissionConfirmMode(null);
                }}
            />
        </TerminalShell>
    );
}
