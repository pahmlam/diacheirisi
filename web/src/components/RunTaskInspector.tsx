import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { type ReactElement, useEffect, useState } from 'react';

import {
    fetchProfiles,
    handoffTask,
    interruptAttempt,
    performTaskAction,
    resolveStaleTask,
    satisfyManualDependency,
    steerAttempt,
} from '../lib/api-client';
import { formatDurationMs, formatTokenCount } from '../lib/format';
import { type RunTaskDetail } from '../lib/types';
import { ConfirmDialog } from './ConfirmDialog';
import { DisabledControl } from './DisabledControl';
import { StateGlyph, StatusBadge } from './StateGlyph';

export interface RunTaskInspectorProps {
    runId: string;
    task: RunTaskDetail | null;
    runSoftTokenLimit: string | null | undefined;
}

// Renders the right-hand task inspector with lease/path-reservation distinction, gates, and actions.
export function RunTaskInspector({
    runId,
    task,
    runSoftTokenLimit,
}: RunTaskInspectorProps): ReactElement {
    const queryClient = useQueryClient();
    const [steerText, setSteerText] = useState('');
    const [actionPending, setActionPending] = useState(false);
    const [actionMessage, setActionMessage] = useState<string | null>(null);
    const [actionError, setActionError] = useState<string | null>(null);
    const [confirmKind, setConfirmKind] = useState<'interrupt' | 'cancel' | 'stale_restart' | null>(
        null,
    );
    const [handoffOpen, setHandoffOpen] = useState(false);
    const [handoffProfileId, setHandoffProfileId] = useState('');
    const [handoffReason, setHandoffReason] = useState('');
    const [handoffNotes, setHandoffNotes] = useState('');
    const [nowMs, setNowMs] = useState<number>(() => Date.now());

    const profilesQuery = useQuery({
        queryKey: ['profiles'],
        queryFn: fetchProfiles,
        enabled: handoffOpen,
    });

    const attemptIdForTimer = task?.activeAttempt?.id ?? null;
    useEffect(() => {
        if (attemptIdForTimer === null) {
            return;
        }
        const timer = window.setInterval(() => {
            setNowMs(Date.now());
        }, 1000);
        return () => {
            window.clearInterval(timer);
        };
    }, [attemptIdForTimer]);

    if (task === null) {
        return (
            <aside aria-label="Selected task" className="dc-run-inspector-pane">
                <div className="dc-dim">── selected: none ──</div>
                <div className="dc-box dc-dim">
                    select a task node in the graph or list to inspect state, gates, and actions.
                </div>
            </aside>
        );
    }

    const activeAttempt = task.activeAttempt ?? null;
    const activeTurnId = activeAttempt?.activeTurnId ?? null;
    const activeTurnStatus = activeAttempt?.activeTurnStatus ?? null;
    const isTurnActive =
        activeAttempt !== null &&
        activeTurnId !== null &&
        (activeTurnStatus === 'START_REQUESTED' ||
            activeTurnStatus === 'IN_PROGRESS' ||
            activeTurnStatus === 'INTERRUPT_REQUESTED');

    const softLimitVal =
        task.budget?.softTokenLimit !== null && task.budget?.softTokenLimit !== undefined
            ? task.budget.softTokenLimit
            : (runSoftTokenLimit ?? null);
    const isOvershoot =
        softLimitVal !== null &&
        /^\d+$/.test(softLimitVal) &&
        /^\d+$/.test(task.tokensConsumed) &&
        BigInt(task.tokensConsumed) > BigInt(softLimitVal);

    const wallLimitMs = (task.budget?.maxWallTimeSeconds ?? 1800) * 1000;
    const elapsedMs =
        activeAttempt !== null
            ? Math.max(0, nowMs - new Date(activeAttempt.createdAt).getTime())
            : null;

    const unsatisfiedManualDeps = task.dependsOn.filter(
        (dep) => dep.condition === 'manual' && !dep.manualSatisfied,
    );

    const canRetry = task.status === 'RETRY_WAIT' || task.status === 'FAILED';
    const canCancel =
        task.status !== 'COMPLETED' &&
        task.status !== 'CANCELLED' &&
        task.status !== 'FAILED' &&
        task.status !== 'SKIPPED';
    const canAccept =
        task.status === 'AWAITING_ACCEPTANCE' ||
        task.status === 'VALIDATING' ||
        task.status === 'REVIEWING';
    const isStaleOrAffected =
        task.status === 'STALE' ||
        (task.affectedAttemptId !== null && task.affectedAttemptId !== undefined);
    const canHandoff =
        task.attemptsUsed > 0 &&
        (task.status === 'RUNNING' ||
            task.status === 'VALIDATING' ||
            task.status === 'REVIEWING' ||
            task.status === 'AWAITING_ACCEPTANCE' ||
            task.status === 'RETRY_WAIT' ||
            task.status === 'STALE');

    // Invalidates run, task, and event queries after any task mutation.
    async function invalidateAfterAction(): Promise<void> {
        await queryClient.invalidateQueries({ queryKey: ['runs', runId] });
        await queryClient.invalidateQueries({ queryKey: ['runs'] });
        await queryClient.invalidateQueries({ queryKey: ['tasks'] });
        await queryClient.invalidateQueries({ queryKey: ['events'] });
    }

    // Sends a steer prompt bound to the currently active turn ID.
    async function handleSteer(): Promise<void> {
        if (activeAttempt === null || activeTurnId === null || steerText.trim().length === 0) {
            return;
        }
        setActionPending(true);
        setActionError(null);
        setActionMessage(null);
        try {
            await steerAttempt(activeAttempt.id, {
                expectedTurnId: activeTurnId,
                prompt: steerText.trim(),
            });
            setSteerText('');
            setActionMessage(`steered turn ${activeTurnId}`);
            await invalidateAfterAction();
        } catch (err) {
            setActionError(err instanceof Error ? err.message : 'Steer request failed.');
        } finally {
            setActionPending(false);
        }
    }

    // Executes retry or accept lifecycle actions on the selected task.
    async function handleTaskAction(action: 'retry' | 'accept'): Promise<void> {
        if (task === null) {
            return;
        }
        setActionPending(true);
        setActionError(null);
        setActionMessage(null);
        try {
            const updated = await performTaskAction(
                task.id,
                { action, reason: `Run Control Room: ${action}` },
                task.version,
            );
            setActionMessage(`task ${updated.id} → ${updated.status}`);
            await invalidateAfterAction();
        } catch (err) {
            setActionError(err instanceof Error ? err.message : `Task ${action} failed.`);
        } finally {
            setActionPending(false);
        }
    }

    // Confirms interrupt or cancel, closing the modal on failure so errors remain visible.
    async function handleConfirmDestructive(): Promise<void> {
        if (task === null || confirmKind === null) {
            return;
        }
        setActionPending(true);
        setActionError(null);
        setActionMessage(null);
        try {
            if (confirmKind === 'interrupt' && activeAttempt !== null && activeTurnId !== null) {
                await interruptAttempt(activeAttempt.id, {
                    expectedTurnId: activeTurnId,
                    reason: 'Operator interrupted turn in Run Control Room',
                });
                setActionMessage(`interrupt requested on turn ${activeTurnId}`);
            } else if (confirmKind === 'cancel') {
                const updated = await performTaskAction(
                    task.id,
                    { action: 'cancel', reason: 'Operator cancelled task in Run Control Room' },
                    task.version,
                );
                setActionMessage(`task ${updated.id} → ${updated.status}`);
            } else {
                const updated = await resolveStaleTask(task.id, {
                    action: 'restart',
                    reason: 'Operator restarted STALE task in Run Control Room',
                });
                setActionMessage(`restarted stale task ${updated.id} → ${updated.status}`);
            }
            setConfirmKind(null);
            await invalidateAfterAction();
        } catch (err) {
            setConfirmKind(null);
            setActionError(err instanceof Error ? err.message : 'Task control action failed.');
        } finally {
            setActionPending(false);
        }
    }

    // Resolves a STALE or upstream-affected task by continuing on its existing baseline.
    async function handleContinueStale(): Promise<void> {
        if (task === null) {
            return;
        }
        setActionPending(true);
        setActionError(null);
        setActionMessage(null);
        try {
            const updated = await resolveStaleTask(task.id, {
                action: 'continue',
                reason: 'Operator continued task in Run Control Room',
            });
            setActionMessage(`continued task ${updated.id} → ${updated.status}`);
            await invalidateAfterAction();
        } catch (err) {
            setActionError(err instanceof Error ? err.message : 'Failed to continue stale task.');
        } finally {
            setActionPending(false);
        }
    }

    // Submits an immutable handoff bundle request for the selected task.
    async function handleSubmitHandoff(): Promise<void> {
        if (task === null || handoffReason.trim().length === 0) {
            return;
        }
        setActionPending(true);
        setActionError(null);
        setActionMessage(null);
        try {
            const res = await handoffTask(task.id, {
                reason: handoffReason.trim(),
                toProfileId: handoffProfileId.trim().length > 0 ? handoffProfileId.trim() : null,
                handoffNotes: handoffNotes.trim(),
            });
            setHandoffOpen(false);
            setHandoffReason('');
            setHandoffNotes('');
            setActionMessage(
                `handoff ${res.handoff.id} created → task ${res.task.id} (${res.task.status})`,
            );
            await invalidateAfterAction();
        } catch (err) {
            setHandoffOpen(false);
            setActionError(err instanceof Error ? err.message : 'Failed to hand off task.');
        } finally {
            setActionPending(false);
        }
    }

    // Marks a manual dependency edge satisfied so the scheduler can admit the task.
    async function handleSatisfyManualDep(depId: string): Promise<void> {
        if (task === null) {
            return;
        }
        setActionPending(true);
        setActionError(null);
        setActionMessage(null);
        try {
            await satisfyManualDependency(task.id, depId, {
                reason: 'Manual dependency satisfied in Run Control Room',
            });
            setActionMessage(`manual dependency ${depId} satisfied`);
            await invalidateAfterAction();
        } catch (err) {
            setActionError(
                err instanceof Error ? err.message : 'Failed to satisfy manual dependency.',
            );
        } finally {
            setActionPending(false);
        }
    }

    return (
        <aside aria-label="Selected task" className="dc-run-inspector-pane">
            <div className="dc-dim">── selected: {task.logicalKey ?? task.title} ──</div>

            {actionMessage !== null ? <div className="dc-box">{actionMessage}</div> : null}
            {actionError !== null ? (
                <div className="dc-alert-inverse" role="alert">
                    <b>[TASK ERROR]</b> {actionError}
                </div>
            ) : null}

            <div className="dc-kv-120">
                <span className="dc-dim">state</span>
                <span>
                    <StateGlyph state={task.status} />
                </span>
                <span className="dc-dim">blocked by</span>
                <span>
                    {task.blockingReasons.length > 0 ? (
                        <span className="dc-accent">{task.blockingReasons.join(' · ')}</span>
                    ) : (
                        <span className="dc-dim">—</span>
                    )}
                </span>
                <span className="dc-dim">agent</span>
                <span>
                    {activeAttempt ? (
                        <Link to="/agents" className="dc-underline">
                            {activeAttempt.agentId}
                        </Link>
                    ) : (
                        <span className="dc-dim">unassigned</span>
                    )}
                </span>
                <span className="dc-dim">attempt</span>
                <span>
                    {String(task.attemptsUsed)} / {String(task.budget?.maxAttempts ?? 3)}
                </span>
                <span className="dc-dim">turn</span>
                <span>
                    {activeTurnId ?? 'N/A'} · max {String(task.budget?.maxTurnsPerAttempt ?? 5)}
                </span>
                <span className="dc-dim">workspace</span>
                <span className="dc-wrap-anywhere">
                    {activeAttempt?.workspaceId ?? 'none'} ·{' '}
                    <span className="dc-dim">
                        path reservation (scheduler guard — not an OS sandbox) · sandbox:{' '}
                        {task.scope?.workspaceMode ?? 'isolated-write'} (
                        {task.scope?.enforcement ?? 'verify-and-gate'})
                    </span>
                </span>
                <span className="dc-dim">base sha</span>
                <span>{activeAttempt?.baseSha ? activeAttempt.baseSha.slice(0, 7) : 'N/A'}</span>
                <span className="dc-dim">lease</span>
                <span>
                    {task.activeLease
                        ? `gen ${String(task.activeLease.generation)} · ${task.activeLease.state}`
                        : 'none'}
                </span>
                <span className="dc-dim">wall time</span>
                <span>
                    {formatDurationMs(elapsedMs)} / {formatDurationMs(wallLimitMs)}
                </span>
                <span className="dc-dim">tokens</span>
                <span>
                    {formatTokenCount(task.tokensConsumed)} /{' '}
                    {softLimitVal !== null ? `${formatTokenCount(softLimitVal)} soft` : 'N/A'}
                    {isOvershoot ? <span className="dc-accent"> !</span> : null}
                </span>
                {task.staleReason ? (
                    <>
                        <span className="dc-dim">stale reason</span>
                        <span className="dc-accent">{task.staleReason}</span>
                    </>
                ) : null}
                {task.staleSourceRef ? (
                    <>
                        <span className="dc-dim">stale source</span>
                        <span>{task.staleSourceRef}</span>
                    </>
                ) : null}
                {task.affectedAttemptId ? (
                    <>
                        <span className="dc-dim">affected att</span>
                        <span className="dc-accent">{task.affectedAttemptId}</span>
                    </>
                ) : null}
            </div>

            {isStaleOrAffected ? (
                <div className="dc-banner-warn" aria-label="Stale task resolution">
                    <div>
                        <StatusBadge badge="STALE" /> upstream snapshot or artifact changed
                    </div>
                    <div className="dc-flex-row dc-gap-8">
                        <button
                            type="button"
                            className="dc-btn-secondary dc-btn-sm"
                            disabled={actionPending}
                            onClick={() => {
                                void handleContinueStale();
                            }}
                        >
                            [ continue ]
                        </button>
                        <button
                            type="button"
                            className="dc-btn-primary dc-btn-sm"
                            disabled={actionPending}
                            onClick={() => {
                                setConfirmKind('stale_restart');
                            }}
                        >
                            [ restart ]
                        </button>
                    </div>
                </div>
            ) : null}

            <div>
                <div className="dc-dim">gates</div>
                {task.gates.length === 0 && task.gateRuns.length === 0 ? (
                    <div className="dc-dim">none configured</div>
                ) : (
                    (task.gates.length > 0 ? task.gates : task.gateRuns.map((g) => g.gateId)).map(
                        (gateName) => {
                            const matching = task.gateRuns.filter(
                                (g) => g.gateId === gateName || g.gateType === gateName,
                            );
                            const current =
                                matching.find((g) => !g.stale) ?? matching[matching.length - 1];
                            return (
                                <div key={gateName} className="dc-flex-row dc-gap-8">
                                    {current === undefined ? (
                                        <span className="dc-dim">[ — ]</span>
                                    ) : current.stale ? (
                                        <StatusBadge badge="STALE" />
                                    ) : (
                                        <StatusBadge badge={current.result} />
                                    )}
                                    <span className={current?.stale ? 'dc-stale' : undefined}>
                                        {gateName}
                                    </span>
                                    {current !== undefined ? (
                                        <span className="dc-dim">
                                            ({current.executor}
                                            {current.stale ? ' · stale' : ''})
                                        </span>
                                    ) : (
                                        <span className="dc-dim">pending</span>
                                    )}
                                </div>
                            );
                        },
                    )
                )}
            </div>

            {unsatisfiedManualDeps.length > 0 ? (
                <div className="dc-flex-col dc-gap-6">
                    <div className="dc-dim">manual dependencies</div>
                    {unsatisfiedManualDeps.map((dep) => (
                        <button
                            key={dep.id}
                            type="button"
                            className="dc-btn-secondary"
                            disabled={actionPending}
                            onClick={() => {
                                void handleSatisfyManualDep(dep.id);
                            }}
                        >
                            [ satisfy manual dep: {dep.predecessorId} ]
                        </button>
                    ))}
                </div>
            ) : null}

            {isTurnActive ? (
                <div className="dc-flex-col dc-gap-6">
                    <input
                        type="text"
                        className="dc-input dc-input-sm"
                        aria-label="Steer active turn"
                        placeholder={`steer ${activeTurnId}...`}
                        value={steerText}
                        onChange={(event) => {
                            setSteerText(event.target.value);
                        }}
                    />
                </div>
            ) : null}

            <div className="dc-flex-row-start dc-gap-8">
                {isTurnActive ? (
                    <button
                        type="button"
                        className="dc-btn-primary"
                        disabled={actionPending || steerText.trim().length === 0}
                        onClick={() => {
                            void handleSteer();
                        }}
                    >
                        steer
                    </button>
                ) : (
                    <DisabledControl label="steer" reason="steer disabled: no active turn" />
                )}

                {isTurnActive ? (
                    <button
                        type="button"
                        className="dc-btn-secondary"
                        disabled={actionPending}
                        onClick={() => {
                            setConfirmKind('interrupt');
                        }}
                    >
                        interrupt
                    </button>
                ) : (
                    <DisabledControl
                        label="interrupt"
                        reason="interrupt disabled: no active turn"
                    />
                )}

                {canRetry ? (
                    <button
                        type="button"
                        className="dc-btn-secondary"
                        disabled={actionPending}
                        onClick={() => {
                            void handleTaskAction('retry');
                        }}
                    >
                        retry
                    </button>
                ) : (
                    <DisabledControl
                        label="retry"
                        reason={
                            task.status === 'RUNNING'
                                ? 'retry disabled: attempt still active'
                                : `retry disabled: task is ${task.status}`
                        }
                    />
                )}

                {canCancel ? (
                    <button
                        type="button"
                        className="dc-btn-secondary"
                        disabled={actionPending}
                        onClick={() => {
                            setConfirmKind('cancel');
                        }}
                    >
                        cancel
                    </button>
                ) : (
                    <DisabledControl
                        label="cancel"
                        reason={`cancel disabled: task is ${task.status}`}
                    />
                )}

                {canAccept ? (
                    <button
                        type="button"
                        className="dc-btn-primary"
                        disabled={actionPending}
                        onClick={() => {
                            void handleTaskAction('accept');
                        }}
                    >
                        accept
                    </button>
                ) : (
                    <DisabledControl
                        label="accept"
                        reason={`accept disabled: task is ${task.status}`}
                    />
                )}

                {canHandoff ? (
                    <button
                        type="button"
                        className="dc-btn-secondary"
                        disabled={actionPending}
                        onClick={() => {
                            setHandoffOpen(true);
                        }}
                    >
                        [ handoff ]
                    </button>
                ) : (
                    <DisabledControl
                        label="[ handoff ]"
                        reason={
                            task.attemptsUsed === 0
                                ? 'handoff disabled: no attempt recorded yet'
                                : `handoff disabled: task is ${task.status}`
                        }
                    />
                )}
            </div>

            {handoffOpen ? (
                <div className="dc-modal-backdrop" role="presentation">
                    <div
                        className="dc-modal"
                        role="dialog"
                        aria-modal="true"
                        aria-label={`Hand off task ${task.logicalKey ?? task.title}`}
                    >
                        <div>
                            <b>Hand off task {task.logicalKey ?? task.title}</b>
                        </div>
                        <div className="dc-dim dc-text-12">
                            Creates an immutable handoff bundle, expires prior steers, inherits zero
                            approval grants, and dispatches a fresh attempt.
                        </div>
                        <label className="dc-flex-col dc-gap-4">
                            <span className="dc-dim">target profile (optional)</span>
                            <select
                                aria-label="Target handoff profile"
                                className="dc-select dc-input-sm"
                                value={handoffProfileId}
                                onChange={(event) => {
                                    setHandoffProfileId(event.target.value);
                                }}
                            >
                                <option value="">keep current profile</option>
                                {(profilesQuery.data ?? []).map((prof) => (
                                    <option key={prof.id} value={prof.id}>
                                        {prof.name} ({prof.role})
                                    </option>
                                ))}
                            </select>
                        </label>
                        <label className="dc-flex-col dc-gap-4">
                            <span className="dc-dim">reason</span>
                            <input
                                type="text"
                                className="dc-input dc-input-sm"
                                aria-label="Handoff reason"
                                placeholder="e.g. switch to specialist after auth contract landed"
                                value={handoffReason}
                                onChange={(event) => {
                                    setHandoffReason(event.target.value);
                                }}
                            />
                        </label>
                        <label className="dc-flex-col dc-gap-4">
                            <span className="dc-dim">handoff notes</span>
                            <textarea
                                rows={3}
                                className="dc-textarea"
                                aria-label="Handoff notes"
                                placeholder="Context, open blockers, or guidance for the next agent..."
                                value={handoffNotes}
                                onChange={(event) => {
                                    setHandoffNotes(event.target.value);
                                }}
                            />
                        </label>
                        <div className="dc-flex-row dc-gap-8">
                            <button
                                type="button"
                                className="dc-btn-primary"
                                disabled={actionPending || handoffReason.trim().length === 0}
                                onClick={() => {
                                    void handleSubmitHandoff();
                                }}
                            >
                                [ confirm handoff ]
                            </button>
                            <button
                                type="button"
                                className="dc-btn-secondary"
                                disabled={actionPending}
                                onClick={() => {
                                    setHandoffOpen(false);
                                }}
                            >
                                [ cancel ]
                            </button>
                        </div>
                    </div>
                </div>
            ) : null}

            <ConfirmDialog
                open={confirmKind !== null}
                title={
                    confirmKind === 'interrupt'
                        ? `Interrupt active turn ${activeTurnId ?? ''}?`
                        : confirmKind === 'stale_restart'
                          ? `Restart stale task ${task.logicalKey ?? task.title}?`
                          : `Cancel task ${task.logicalKey ?? task.title}?`
                }
                scopeDetail={
                    confirmKind === 'interrupt'
                        ? `Attempt: ${activeAttempt?.id ?? ''}. Interrupts the active turn cleanly without rolling back files already written.`
                        : confirmKind === 'stale_restart'
                          ? `Task: ${task.id}. Interrupts any active attempt on the stale baseline and re-queues on the latest integration snapshot while preserving prior evidence.`
                          : `Task: ${task.id}. Releases active leases/reservations and cancels pending execution while preserving worktrees.`
                }
                confirmLabel={
                    confirmKind === 'interrupt'
                        ? '[ confirm interrupt ]'
                        : confirmKind === 'stale_restart'
                          ? '[ confirm restart ]'
                          : '[ confirm cancel ]'
                }
                isPending={actionPending}
                onConfirm={() => {
                    void handleConfirmDestructive();
                }}
                onCancel={() => {
                    setConfirmKind(null);
                }}
            />
        </aside>
    );
}
