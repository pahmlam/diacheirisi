import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link, useRouterState } from '@tanstack/react-router';
import { type ReactElement, useState } from 'react';

import { ConfirmDialog } from '../components/ConfirmDialog';
import { RunBottomTabs } from '../components/RunBottomTabs';
import { RunTaskGraph } from '../components/RunTaskGraph';
import { RunTaskInspector } from '../components/RunTaskInspector';
import { type NavContextItem, TerminalShell } from '../components/TerminalShell';
import { WorkflowEditorPanel } from '../components/WorkflowEditorPanel';
import {
    approveReplan,
    createReplan,
    fetchApprovals,
    fetchEvents,
    fetchGates,
    fetchHealth,
    fetchProjects,
    fetchRunDetail,
    fetchRuns,
    fetchRuntimeStatus,
    fetchWorkflows,
    performRunAction,
    rejectReplan,
    rerunGate,
    resolveStaleTask,
} from '../lib/api-client';
import { formatTokenCount } from '../lib/format';
import { useEventStream } from '../lib/sse-client';
import {
    type GateRunView,
    type ReplanProposalView,
    type ReplanTriggerType,
    type RunTaskDetail,
} from '../lib/types';

// Renders Screen 02 Run Control Room matching RunControl.dc.html and P2_SPEC §6.2.
export function RunControlRoomPage(): ReactElement {
    const queryClient = useQueryClient();
    const streamStatus = useEventStream(true);
    const searchStr = useRouterState({ select: (state) => state.location.searchStr });
    const searchRunId = new URLSearchParams(searchStr).get('runId') ?? undefined;

    const healthQuery = useQuery({ queryKey: ['health'], queryFn: fetchHealth });
    const runtimeQuery = useQuery({ queryKey: ['runtime'], queryFn: fetchRuntimeStatus });
    const projectsQuery = useQuery({ queryKey: ['projects'], queryFn: fetchProjects });
    const workflowsQuery = useQuery({ queryKey: ['workflows'], queryFn: () => fetchWorkflows() });
    const runsQuery = useQuery({ queryKey: ['runs'], queryFn: () => fetchRuns() });
    const approvalsQuery = useQuery({
        queryKey: ['approvals', 'PENDING'],
        queryFn: () => fetchApprovals('PENDING'),
    });
    const eventsQuery = useQuery({
        queryKey: ['events', 'runs'],
        queryFn: () => fetchEvents(0, 200, { tail: true }),
    });

    const [selectedRunIdState, setSelectedRunIdState] = useState<string>('');
    const [selectedTaskIdState, setSelectedTaskIdState] = useState<string | null>(null);
    const [editorOpen, setEditorOpen] = useState(false);
    const [cancelConfirmOpen, setCancelConfirmOpen] = useState(false);
    const [staleRestartTarget, setStaleRestartTarget] = useState<RunTaskDetail | null>(null);
    const [replanOpen, setReplanOpen] = useState(false);
    const [replanTrigger, setReplanTrigger] = useState<ReplanTriggerType>('user_request');
    const [replanReason, setReplanReason] = useState('');
    const [replanInstruction, setReplanInstruction] = useState('');
    const [rejectReasonByProp, setRejectReasonByProp] = useState<Record<string, string>>({});
    const [actionPending, setActionPending] = useState(false);
    const [runMessage, setRunMessage] = useState<string | null>(null);
    const [runError, setRunError] = useState<string | null>(null);

    const projects = projectsQuery.data ?? [];
    const workflows = workflowsQuery.data ?? [];
    const runs = runsQuery.data ?? [];

    const effectiveRunId =
        selectedRunIdState ||
        (searchRunId !== undefined && runs.some((r) => r.id === searchRunId)
            ? searchRunId
            : (runs[0]?.id ?? ''));

    const runDetailQuery = useQuery({
        queryKey: ['runs', effectiveRunId],
        queryFn: () => fetchRunDetail(effectiveRunId),
        enabled: effectiveRunId.length > 0,
    });

    const gatesQuery = useQuery({
        queryKey: ['gates', effectiveRunId],
        queryFn: () => fetchGates({ runId: effectiveRunId, includeStale: true }),
        enabled: effectiveRunId.length > 0,
    });

    const detail = runDetailQuery.data;
    const activeRun = detail?.run ?? runs.find((r) => r.id === effectiveRunId) ?? null;
    const activeProject = activeRun
        ? projects.find((p) => p.id === activeRun.projectId)
        : undefined;

    const tasks = detail?.tasks ?? [];
    const effectiveTaskId =
        selectedTaskIdState !== null && tasks.some((t) => t.id === selectedTaskIdState)
            ? selectedTaskIdState
            : (tasks[0]?.id ?? null);
    const selectedTask = tasks.find((t) => t.id === effectiveTaskId) ?? null;

    const gateRuns: GateRunView[] = gatesQuery.data?.gateRuns ?? [];

    // Executes pause_admission or resume on the active run using If-Match version locking.
    async function handleTogglePause(): Promise<void> {
        if (activeRun === null) {
            return;
        }
        const action = activeRun.status === 'PAUSED' ? 'resume' : 'pause_admission';
        setActionPending(true);
        setRunError(null);
        setRunMessage(null);
        try {
            const updated = await performRunAction(
                activeRun.id,
                { action, reason: `Run Control Room: ${action}` },
                activeRun.version,
            );
            setRunMessage(`run ${updated.run.id} → ${updated.run.status}`);
            await queryClient.invalidateQueries({ queryKey: ['runs'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setRunError(err instanceof Error ? err.message : `Failed to ${action} run.`);
        } finally {
            setActionPending(false);
        }
    }

    // Cancels the active run after explicit operator confirmation, closing modal on error.
    async function handleConfirmCancel(): Promise<void> {
        if (activeRun === null) {
            return;
        }
        setActionPending(true);
        setRunError(null);
        setRunMessage(null);
        try {
            const updated = await performRunAction(
                activeRun.id,
                { action: 'cancel', reason: 'Operator cancelled run in Run Control Room' },
                activeRun.version,
            );
            setCancelConfirmOpen(false);
            setRunMessage(`run ${updated.run.id} → ${updated.run.status}`);
            await queryClient.invalidateQueries({ queryKey: ['runs'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setCancelConfirmOpen(false);
            setRunError(err instanceof Error ? err.message : 'Failed to cancel run.');
        } finally {
            setActionPending(false);
        }
    }

    // Re-runs a gate inside the bottom gates tab.
    async function handleRerunGate(gateRunId: string): Promise<void> {
        setRunError(null);
        try {
            await rerunGate(gateRunId, { reason: 'Re-run from Run Control Room' });
            await queryClient.invalidateQueries({ queryKey: ['gates', effectiveRunId] });
            await queryClient.invalidateQueries({ queryKey: ['runs', effectiveRunId] });
        } catch (err) {
            setRunError(err instanceof Error ? err.message : 'Failed to rerun gate.');
        }
    }

    // Resolves a STALE or upstream-affected task from the run-level STALE banner.
    async function handleResolveStaleFromBanner(
        task: RunTaskDetail,
        action: 'continue' | 'restart',
    ): Promise<void> {
        setActionPending(true);
        setRunError(null);
        setRunMessage(null);
        try {
            const updated = await resolveStaleTask(task.id, {
                action,
                reason: `Run Control Room banner: ${action}`,
            });
            setStaleRestartTarget(null);
            setRunMessage(`stale task ${updated.id} (${action}) → ${updated.status}`);
            await queryClient.invalidateQueries({ queryKey: ['runs', effectiveRunId] });
            await queryClient.invalidateQueries({ queryKey: ['runs'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setStaleRestartTarget(null);
            setRunError(err instanceof Error ? err.message : `Failed to ${action} stale task.`);
        } finally {
            setActionPending(false);
        }
    }

    // Submits a bounded replan proposal request for the active run.
    async function handleRequestReplan(): Promise<void> {
        if (activeRun === null || replanReason.trim().length === 0) {
            return;
        }
        setActionPending(true);
        setRunError(null);
        setRunMessage(null);
        try {
            const proposal = await createReplan(activeRun.id, {
                triggerType: replanTrigger,
                reason: replanReason.trim(),
                ...(replanInstruction.trim().length > 0
                    ? { instruction: replanInstruction.trim() }
                    : {}),
            });
            setReplanOpen(false);
            setReplanReason('');
            setReplanInstruction('');
            setRunMessage(`replan proposal ${proposal.id} → ${proposal.status}`);
            await queryClient.invalidateQueries({ queryKey: ['runs', effectiveRunId] });
            await queryClient.invalidateQueries({ queryKey: ['runs'] });
            await queryClient.invalidateQueries({ queryKey: ['plans'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setRunError(err instanceof Error ? err.message : 'Failed to request replan.');
        } finally {
            setActionPending(false);
        }
    }

    // Approves or rejects a pending replan proposal.
    async function handleDecideReplan(
        proposal: ReplanProposalView,
        decision: 'approve' | 'reject',
    ): Promise<void> {
        if (activeRun === null) {
            return;
        }
        setActionPending(true);
        setRunError(null);
        setRunMessage(null);
        try {
            if (decision === 'approve') {
                await approveReplan(activeRun.id, proposal.id, {
                    reason: 'Approved in Run Control Room',
                });
                setRunMessage(`approved replan ${proposal.id}`);
            } else {
                const reason =
                    (rejectReasonByProp[proposal.id] ?? '').trim() ||
                    'Rejected in Run Control Room';
                await rejectReplan(activeRun.id, proposal.id, { reason });
                setRunMessage(`rejected replan ${proposal.id}`);
            }
            await queryClient.invalidateQueries({ queryKey: ['runs', effectiveRunId] });
            await queryClient.invalidateQueries({ queryKey: ['runs'] });
            await queryClient.invalidateQueries({ queryKey: ['plans'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setRunError(err instanceof Error ? err.message : `Failed to ${decision} replan.`);
        } finally {
            setActionPending(false);
        }
    }

    const staleTasks = tasks.filter(
        (t) =>
            t.status === 'STALE' ||
            (t.affectedAttemptId !== null && t.affectedAttemptId !== undefined),
    );
    const pendingReplans = (detail?.replanProposals ?? []).filter((p) => p.status === 'PENDING');

    const canCancelRun =
        activeRun !== null &&
        activeRun.status !== 'COMPLETED' &&
        activeRun.status !== 'CANCELLED' &&
        activeRun.status !== 'FAILED';
    const canPauseOrResume =
        activeRun !== null && (activeRun.status === 'RUNNING' || activeRun.status === 'PAUSED');
    const showReviewLink =
        activeRun !== null &&
        (activeRun.status === 'AWAITING_ACCEPTANCE' ||
            activeRun.status === 'COMPLETED' ||
            detail?.candidate !== null);

    const contextItems: NavContextItem[] = [
        ...(activeRun !== null
            ? [
                  { label: `state   ${activeRun.status}` },
                  { label: `plan    rev ${String(activeRun.definitionVersion ?? 1)}` },
                  { label: `base    ${activeRun.baseSha.slice(0, 7)}` },
                  { label: `profile ${activeRun.approvalProfile}` },
                  { label: `tasks   ${activeRun.tasksSummary} ✓` },
              ]
            : []),
        {
            label: editorOpen ? '[ close editor ]' : '[ + new workflow / run ]',
            onSelect: () => {
                setEditorOpen((prev) => !prev);
            },
        },
        ...runs.map((run) => ({
            label: `${run.id} [${run.status}]`,
            selected: run.id === activeRun?.id,
            onSelect: () => {
                setSelectedRunIdState(run.id);
                setSelectedTaskIdState(null);
                setEditorOpen(false);
            },
        })),
    ];

    const activeAgentsCount = tasks.filter(
        (t) => t.status === 'RUNNING' || t.status === 'VALIDATING' || t.status === 'REVIEWING',
    ).length;

    const routePrompt =
        activeRun !== null ? `/${activeProject?.name ?? 'project'}/${activeRun.id}` : '/runs';

    return (
        <TerminalShell
            routePath={routePrompt}
            activeNav="runs"
            health={healthQuery.data}
            runtime={runtimeQuery.data}
            pendingApprovalCount={(approvalsQuery.data ?? []).length}
            latestSeq={Math.max(eventsQuery.data?.asOfSeq ?? 0, streamStatus.lastSeq)}
            modeLabel="RUN"
            splitMain
            contextHeading={activeRun ? `# ${activeRun.id}` : '# runs'}
            contextItems={contextItems}
            footerCounters={
                activeRun
                    ? [
                          activeRun.id,
                          `plan rev ${String(activeRun.definitionVersion ?? 1)} · ${String(tasks.length)} tasks`,
                          `${String(activeAgentsCount)} active`,
                          `${formatTokenCount(activeRun.tokensConsumed)} tok`,
                      ]
                    : ['no active run']
            }
            headerActions={
                <>
                    <button
                        type="button"
                        className="dc-btn-secondary"
                        onClick={() => {
                            setEditorOpen((prev) => !prev);
                        }}
                    >
                        [ + new workflow / run ]
                    </button>
                    {canPauseOrResume ? (
                        <button
                            type="button"
                            className="dc-btn-secondary"
                            disabled={actionPending}
                            onClick={() => {
                                void handleTogglePause();
                            }}
                        >
                            {activeRun.status === 'PAUSED' ? '[ resume run ]' : '[ pause run ]'}
                        </button>
                    ) : null}
                    {activeRun !== null &&
                    (activeRun.status === 'RUNNING' || activeRun.status === 'PAUSED') ? (
                        <button
                            type="button"
                            className="dc-btn-secondary"
                            disabled={actionPending}
                            onClick={() => {
                                setReplanOpen((prev) => !prev);
                            }}
                        >
                            [ request replan ]
                        </button>
                    ) : null}
                    {activeRun !== null &&
                    (activeRun.status === 'DRAFT' ||
                        activeRun.status === 'AWAITING_PLAN_APPROVAL') ? (
                        <Link
                            to="/plan"
                            search={{ runId: activeRun.id }}
                            className="dc-btn-secondary dc-flex-row"
                        >
                            [ open plan ]
                        </Link>
                    ) : null}
                    {canCancelRun ? (
                        <button
                            type="button"
                            className="dc-btn-secondary"
                            disabled={actionPending}
                            onClick={() => {
                                setCancelConfirmOpen(true);
                            }}
                        >
                            [ cancel ]
                        </button>
                    ) : null}
                    {showReviewLink ? (
                        <Link
                            to="/review"
                            search={{ runId: activeRun.id }}
                            className="dc-btn-secondary dc-flex-row"
                        >
                            [ review candidate ]
                        </Link>
                    ) : null}
                </>
            }
            onEmergencyStopComplete={() => {
                void queryClient.invalidateQueries({ queryKey: ['runs'] });
                void queryClient.invalidateQueries({ queryKey: ['health'] });
            }}
        >
            <div className="dc-run-split">
                {runMessage !== null ? (
                    <div className="dc-pad-20">
                        <div className="dc-box">{runMessage}</div>
                    </div>
                ) : null}
                {runError !== null ? (
                    <div className="dc-pad-20">
                        <div className="dc-alert-inverse" role="alert">
                            <b>[RUN ERROR]</b> {runError}
                        </div>
                    </div>
                ) : null}

                {editorOpen ? (
                    <div className="dc-pad-20">
                        <WorkflowEditorPanel
                            projects={projects}
                            savedWorkflows={workflows}
                            onRunCreated={(newRunId) => {
                                setSelectedRunIdState(newRunId);
                                setSelectedTaskIdState(null);
                                setEditorOpen(false);
                            }}
                            onClose={() => {
                                setEditorOpen(false);
                            }}
                        />
                    </div>
                ) : null}

                {replanOpen && activeRun !== null ? (
                    <div className="dc-pad-20">
                        <section
                            className="dc-box dc-flex-col dc-gap-8"
                            aria-label="Request replan"
                        >
                            <div className="dc-flex-between dc-gap-8">
                                <span className="dc-dim">── request bounded replan ──</span>
                                <button
                                    type="button"
                                    className="dc-btn-secondary dc-btn-sm"
                                    onClick={() => {
                                        setReplanOpen(false);
                                    }}
                                >
                                    [ close ]
                                </button>
                            </div>
                            <div className="dc-col-2">
                                <label className="dc-flex-col dc-gap-4">
                                    <span className="dc-dim">trigger type</span>
                                    <select
                                        aria-label="Replan trigger type"
                                        className="dc-select dc-input-sm"
                                        value={replanTrigger}
                                        onChange={(event) => {
                                            setReplanTrigger(
                                                event.target.value as ReplanTriggerType,
                                            );
                                        }}
                                    >
                                        <option value="user_request">user_request</option>
                                        <option value="blocker">blocker</option>
                                        <option value="contract_changed">contract_changed</option>
                                        <option value="repeated_gate_failure">
                                            repeated_gate_failure
                                        </option>
                                        <option value="integration_conflict">
                                            integration_conflict
                                        </option>
                                        <option value="goal_revision">goal_revision</option>
                                    </select>
                                </label>
                                <label className="dc-flex-col dc-gap-4">
                                    <span className="dc-dim">reason</span>
                                    <input
                                        type="text"
                                        className="dc-input dc-input-sm"
                                        aria-label="Replan reason"
                                        placeholder="Why does this run need replanning?"
                                        value={replanReason}
                                        onChange={(event) => {
                                            setReplanReason(event.target.value);
                                        }}
                                    />
                                </label>
                            </div>
                            <label className="dc-flex-col dc-gap-4">
                                <span className="dc-dim">instruction (optional)</span>
                                <input
                                    type="text"
                                    className="dc-input dc-input-sm"
                                    aria-label="Replan instruction"
                                    placeholder="Guidance for the read-only planner..."
                                    value={replanInstruction}
                                    onChange={(event) => {
                                        setReplanInstruction(event.target.value);
                                    }}
                                />
                            </label>
                            <div>
                                <button
                                    type="button"
                                    className="dc-btn-primary dc-btn-sm"
                                    disabled={actionPending || replanReason.trim().length === 0}
                                    onClick={() => {
                                        void handleRequestReplan();
                                    }}
                                >
                                    [ submit replan request ]
                                </button>
                            </div>
                        </section>
                    </div>
                ) : null}

                {staleTasks.length > 0 ? (
                    <div className="dc-pad-20">
                        <section className="dc-banner-warn" aria-label="Stale tasks banner">
                            <div>
                                <b>[STALE]</b> {String(staleTasks.length)} task(s) impacted by
                                upstream changes. Old evidence is preserved; choose continue or
                                restart:
                            </div>
                            {staleTasks.map((st) => (
                                <div key={st.id} className="dc-flex-between dc-gap-8">
                                    <span>
                                        {st.logicalKey ?? st.title} ({st.status})
                                        {st.staleReason ? ` · ${st.staleReason}` : ''}
                                        {st.affectedAttemptId
                                            ? ` · affected ${st.affectedAttemptId}`
                                            : ''}
                                    </span>
                                    <div className="dc-flex-row dc-gap-8">
                                        <button
                                            type="button"
                                            className="dc-btn-secondary dc-btn-sm"
                                            disabled={actionPending}
                                            onClick={() => {
                                                void handleResolveStaleFromBanner(st, 'continue');
                                            }}
                                        >
                                            [ continue ]
                                        </button>
                                        <button
                                            type="button"
                                            className="dc-btn-primary dc-btn-sm"
                                            disabled={actionPending}
                                            onClick={() => {
                                                setStaleRestartTarget(st);
                                            }}
                                        >
                                            [ restart ]
                                        </button>
                                    </div>
                                </div>
                            ))}
                        </section>
                    </div>
                ) : null}

                {pendingReplans.length > 0 ? (
                    <div className="dc-pad-20">
                        <section className="dc-banner-warn" aria-label="Pending replan proposals">
                            {pendingReplans.map((prop) => {
                                const rejectReason = rejectReasonByProp[prop.id] ?? '';
                                const diffSummary = prop.diff
                                    ? `+${String(prop.diff.addedTasks.length)} added · ~${String(prop.diff.modifiedTasks.length)} modified · -${String(prop.diff.removedTasks.length)} removed (${prop.diff.changeKind})`
                                    : prop.changeKind;
                                return (
                                    <div key={prop.id} className="dc-flex-col dc-gap-6">
                                        <div>
                                            <b>[REPLAN PROPOSAL {prop.id}]</b> trigger:{' '}
                                            {prop.triggerType} · {prop.reason}
                                        </div>
                                        <div className="dc-dim">diff: {diffSummary}</div>
                                        <div className="dc-flex-row dc-gap-8">
                                            <button
                                                type="button"
                                                className="dc-btn-primary dc-btn-sm"
                                                disabled={actionPending}
                                                onClick={() => {
                                                    void handleDecideReplan(prop, 'approve');
                                                }}
                                            >
                                                [ approve replan ]
                                            </button>
                                            <input
                                                type="text"
                                                className="dc-input dc-input-sm"
                                                aria-label={`Reject reason for ${prop.id}`}
                                                placeholder="reject reason (optional)"
                                                value={rejectReason}
                                                onChange={(event) => {
                                                    const val = event.target.value;
                                                    setRejectReasonByProp((prev) => ({
                                                        ...prev,
                                                        [prop.id]: val,
                                                    }));
                                                }}
                                            />
                                            <button
                                                type="button"
                                                className="dc-btn-secondary dc-btn-sm"
                                                disabled={actionPending}
                                                onClick={() => {
                                                    void handleDecideReplan(prop, 'reject');
                                                }}
                                            >
                                                [ reject replan ]
                                            </button>
                                        </div>
                                    </div>
                                );
                            })}
                        </section>
                    </div>
                ) : null}

                {runsQuery.isLoading ? (
                    <div className="dc-pad-20 dc-dim">loading workflow runs...</div>
                ) : activeRun === null ? (
                    <div className="dc-pad-20">
                        <div className="dc-box dc-flex-col dc-gap-10">
                            <div className="dc-dim">
                                no workflow runs found. create a DAG workflow and start a run.
                            </div>
                            {!editorOpen ? (
                                <div>
                                    <button
                                        type="button"
                                        className="dc-btn-primary"
                                        onClick={() => {
                                            setEditorOpen(true);
                                        }}
                                    >
                                        [ + new workflow / run ]
                                    </button>
                                </div>
                            ) : null}
                        </div>
                    </div>
                ) : runDetailQuery.isLoading ? (
                    <div className="dc-pad-20 dc-dim">loading run {activeRun.id}...</div>
                ) : runDetailQuery.isError ? (
                    <div className="dc-pad-20">
                        <div className="dc-alert-inverse" role="alert">
                            <b>[ERROR]</b>{' '}
                            {runDetailQuery.error instanceof Error
                                ? runDetailQuery.error.message
                                : 'Failed to load run details.'}
                        </div>
                    </div>
                ) : detail !== undefined ? (
                    <>
                        <div className="dc-run-top">
                            <RunTaskGraph
                                tasks={detail.tasks}
                                edges={detail.edges}
                                snapshots={detail.snapshots}
                                selectedTaskId={effectiveTaskId}
                                onSelectTask={(taskId) => {
                                    setSelectedTaskIdState(taskId);
                                }}
                            />
                            <RunTaskInspector
                                runId={detail.run.id}
                                task={selectedTask}
                                runSoftTokenLimit={detail.run.softTokenLimit}
                            />
                        </div>
                        <RunBottomTabs
                            runId={detail.run.id}
                            events={eventsQuery.data?.events ?? []}
                            selectedTask={selectedTask}
                            gateRuns={gateRuns}
                            messages={detail.messages}
                            onRerunGate={(id) => {
                                void handleRerunGate(id);
                            }}
                        />
                    </>
                ) : null}
            </div>

            <ConfirmDialog
                open={staleRestartTarget !== null}
                title={`Restart stale task ${staleRestartTarget?.logicalKey ?? staleRestartTarget?.title ?? ''}?`}
                scopeDetail={`Task: ${staleRestartTarget?.id ?? ''}. Interrupts any active attempt on the stale baseline and re-queues on the latest integration snapshot while preserving prior evidence.`}
                confirmLabel="[ confirm restart ]"
                isPending={actionPending}
                onConfirm={() => {
                    if (staleRestartTarget !== null) {
                        void handleResolveStaleFromBanner(staleRestartTarget, 'restart');
                    }
                }}
                onCancel={() => {
                    setStaleRestartTarget(null);
                }}
            />

            <ConfirmDialog
                open={cancelConfirmOpen}
                title={`Cancel workflow run ${activeRun?.id ?? ''}?`}
                scopeDetail={`Goal: ${activeRun?.goalRequest ?? ''}. Cancelling stops scheduler admission, interrupts active attempts, and preserves isolated worktrees for inspection.`}
                confirmLabel="[ confirm cancel run ]"
                isPending={actionPending}
                onConfirm={() => {
                    void handleConfirmCancel();
                }}
                onCancel={() => {
                    setCancelConfirmOpen(false);
                }}
            />
        </TerminalShell>
    );
}
