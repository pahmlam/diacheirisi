import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link, useRouterState } from '@tanstack/react-router';
import { type ReactElement, useState } from 'react';

import { ConfirmDialog } from '../components/ConfirmDialog';
import { DisabledControl } from '../components/DisabledControl';
import { ReviewEvidenceDrawer } from '../components/ReviewEvidenceDrawer';
import { StateGlyph, StatusBadge } from '../components/StateGlyph';
import { type NavContextItem, TerminalShell } from '../components/TerminalShell';
import {
    acceptRunCandidate,
    applyRunCandidate,
    buildRunCandidate,
    exportRunCandidatePatch,
    fetchApprovals,
    fetchHealth,
    fetchProjects,
    fetchRunCandidate,
    fetchRunDetail,
    fetchRuns,
    fetchRuntimeStatus,
    recordManualGateEvidence,
    rerunGate,
    waiveGate,
} from '../lib/api-client';
import { formatDurationMs, formatTokenCount } from '../lib/format';
import { useEventStream } from '../lib/sse-client';
import { type GateRunView } from '../lib/types';

// Renders Screen 06 Review & Acceptance matching Review.dc.html and P2_SPEC §6.3.
export function ReviewPage(): ReactElement {
    const queryClient = useQueryClient();
    const streamStatus = useEventStream(true);
    const searchStr = useRouterState({ select: (state) => state.location.searchStr });
    const searchRunId = new URLSearchParams(searchStr).get('runId') ?? undefined;

    const healthQuery = useQuery({ queryKey: ['health'], queryFn: fetchHealth });
    const runtimeQuery = useQuery({ queryKey: ['runtime'], queryFn: fetchRuntimeStatus });
    const projectsQuery = useQuery({ queryKey: ['projects'], queryFn: fetchProjects });
    const runsQuery = useQuery({ queryKey: ['runs'], queryFn: () => fetchRuns() });
    const approvalsQuery = useQuery({
        queryKey: ['approvals', 'PENDING'],
        queryFn: () => fetchApprovals('PENDING'),
    });

    const runs = runsQuery.data ?? [];
    const projects = projectsQuery.data ?? [];
    const [selectedRunIdState, setSelectedRunIdState] = useState<string>('');

    const defaultRun = runs.find((r) => r.status === 'AWAITING_ACCEPTANCE') ?? runs[0] ?? null;
    const effectiveRunId =
        selectedRunIdState ||
        (searchRunId !== undefined && runs.some((r) => r.id === searchRunId)
            ? searchRunId
            : (defaultRun?.id ?? ''));

    const runDetailQuery = useQuery({
        queryKey: ['runs', effectiveRunId],
        queryFn: () => fetchRunDetail(effectiveRunId),
        enabled: effectiveRunId.length > 0,
    });
    const candidateQuery = useQuery({
        queryKey: ['candidate', effectiveRunId],
        queryFn: () => fetchRunCandidate(effectiveRunId),
        enabled: effectiveRunId.length > 0,
        retry: false,
    });

    const [evidenceGate, setEvidenceGate] = useState<GateRunView | null>(null);
    const [manualTargetGate, setManualTargetGate] = useState<GateRunView | null>(null);
    const [manualResult, setManualResult] = useState<'PASS' | 'FAIL'>('PASS');
    const [manualExitCode, setManualExitCode] = useState('0');
    const [manualSummary, setManualSummary] = useState('');
    const [manualLogText, setManualLogText] = useState('');

    const [waiveTargetGate, setWaiveTargetGate] = useState<GateRunView | null>(null);
    const [waiveReason, setWaiveReason] = useState('');
    const [applyConfirmOpen, setApplyConfirmOpen] = useState(false);
    const [exportedPatch, setExportedPatch] = useState<string | null>(null);
    const [actionPending, setActionPending] = useState(false);
    const [actionMessage, setActionMessage] = useState<string | null>(null);
    const [actionError, setActionError] = useState<string | null>(null);

    const activeRun = runDetailQuery.data?.run ?? runs.find((r) => r.id === effectiveRunId) ?? null;
    const activeProject = activeRun
        ? projects.find((p) => p.id === activeRun.projectId)
        : undefined;
    const candidateDetail = candidateQuery.data;
    const candidate = candidateDetail?.candidate ?? null;
    const gateRuns = candidateDetail?.gateRuns ?? [];
    const findings = candidateDetail?.findings ?? [];

    // Refreshes candidate, run, and gate caches after any review action.
    async function invalidateReview(): Promise<void> {
        await queryClient.invalidateQueries({ queryKey: ['candidate', effectiveRunId] });
        await queryClient.invalidateQueries({ queryKey: ['runs', effectiveRunId] });
        await queryClient.invalidateQueries({ queryKey: ['runs'] });
        await queryClient.invalidateQueries({ queryKey: ['gates'] });
        await queryClient.invalidateQueries({ queryKey: ['events'] });
    }

    // Builds or rebuilds the run integration candidate.
    async function handleBuildCandidate(): Promise<void> {
        if (effectiveRunId.length === 0) {
            return;
        }
        setActionPending(true);
        setActionError(null);
        setActionMessage(null);
        try {
            const res = await buildRunCandidate(effectiveRunId);
            setActionMessage(
                `built candidate ${(res.candidate.candidateSha ?? res.candidate.baseSha).slice(0, 7)} · status ${res.candidate.status}`,
            );
            await invalidateReview();
        } catch (err) {
            setActionError(err instanceof Error ? err.message : 'Failed to build candidate.');
        } finally {
            setActionPending(false);
        }
    }

    // Explicitly accepts the verified candidate without pushing to any remote (AC-45).
    async function handleAcceptCandidate(): Promise<void> {
        if (candidate === null || !candidate.candidateSha) {
            return;
        }
        setActionPending(true);
        setActionError(null);
        setActionMessage(null);
        try {
            const res = await acceptRunCandidate(
                effectiveRunId,
                {
                    expectedCandidateSha: candidate.candidateSha,
                    reason: 'Explicitly accepted in Review UI',
                },
                candidate.version,
            );
            setActionMessage(`accepted candidate ${res.candidate.candidateSha?.slice(0, 7) ?? ''}`);
            await invalidateReview();
        } catch (err) {
            setActionError(err instanceof Error ? err.message : 'Failed to accept candidate.');
        } finally {
            setActionPending(false);
        }
    }

    // Applies an ACCEPTED candidate to the local target branch after explicit confirmation.
    async function handleConfirmApply(): Promise<void> {
        if (candidate === null || candidateDetail === undefined) {
            return;
        }
        const expectedTargetSha =
            candidateDetail.targetCurrentSha ?? candidate.targetHeadShaAtBuild;
        setActionPending(true);
        setActionError(null);
        setActionMessage(null);
        try {
            const res = await applyRunCandidate(
                effectiveRunId,
                {
                    expectedTargetSha,
                    reason: 'Explicitly applied to local target branch in Review UI',
                },
                candidate.version,
            );
            setApplyConfirmOpen(false);
            setActionMessage(
                `applied to ${res.candidate.targetRef} @ ${res.candidate.appliedTargetSha?.slice(0, 7) ?? ''}`,
            );
            await invalidateReview();
        } catch (err) {
            setApplyConfirmOpen(false);
            setActionError(err instanceof Error ? err.message : 'Failed to apply candidate.');
        } finally {
            setActionPending(false);
        }
    }

    // Exports unified diff patch text for the integration candidate.
    async function handleExportPatch(): Promise<void> {
        if (effectiveRunId.length === 0) {
            return;
        }
        setActionPending(true);
        setActionError(null);
        try {
            const res = await exportRunCandidatePatch(effectiveRunId, {
                reason: 'Exported patch from Review UI',
            });
            setExportedPatch(res.patchText);
            setActionMessage(
                `exported patch for ${res.candidateSha.slice(0, 7)}${res.artifactId ? ` (${res.artifactId})` : ''}`,
            );
        } catch (err) {
            setActionError(err instanceof Error ? err.message : 'Failed to export patch.');
        } finally {
            setActionPending(false);
        }
    }

    // Re-runs an individual gate against the current candidate SHA.
    async function handleRerunGate(gateId: string): Promise<void> {
        setActionPending(true);
        setActionError(null);
        setActionMessage(null);
        try {
            const updated = await rerunGate(gateId, { reason: 'Re-run from Review UI' });
            setActionMessage(`gate ${updated.gateId} → ${updated.result}`);
            await invalidateReview();
        } catch (err) {
            setActionError(err instanceof Error ? err.message : 'Gate rerun failed.');
        } finally {
            setActionPending(false);
        }
    }

    // Submits manual evidence for a gate when sandbox execution was unavailable (AC-43).
    async function handleSubmitManualEvidence(): Promise<void> {
        if (manualTargetGate === null || manualSummary.trim().length === 0) {
            return;
        }
        setActionPending(true);
        setActionError(null);
        try {
            const parsedExit = manualExitCode.trim().length > 0 ? Number(manualExitCode) : null;
            const updated = await recordManualGateEvidence(manualTargetGate.id, {
                result: manualResult,
                exitCode: parsedExit !== null && Number.isFinite(parsedExit) ? parsedExit : null,
                summary: manualSummary.trim(),
                logText: manualLogText,
            });
            setManualTargetGate(null);
            setManualSummary('');
            setManualLogText('');
            setActionMessage(`recorded manual evidence for ${updated.gateId} → ${updated.result}`);
            await invalidateReview();
        } catch (err) {
            setManualTargetGate(null);
            setActionError(
                err instanceof Error ? err.message : 'Failed to submit manual gate evidence.',
            );
        } finally {
            setActionPending(false);
        }
    }

    // Waives an eligible non-invariant gate with an audited operator reason.
    async function handleSubmitWaive(): Promise<void> {
        if (waiveTargetGate === null || waiveReason.trim().length === 0) {
            return;
        }
        setActionPending(true);
        setActionError(null);
        try {
            const updated = await waiveGate(waiveTargetGate.id, { reason: waiveReason.trim() });
            setWaiveTargetGate(null);
            setWaiveReason('');
            setActionMessage(`waived gate ${updated.gateId}`);
            await invalidateReview();
        } catch (err) {
            setWaiveTargetGate(null);
            setActionError(err instanceof Error ? err.message : 'Failed to waive gate.');
        } finally {
            setActionPending(false);
        }
    }

    const activeGates = gateRuns.filter((g) => !g.stale);
    const passingActiveCount = activeGates.filter(
        (g) => g.result === 'PASS' || g.result === 'WAIVED',
    ).length;
    const hasNonPassingActiveGate = activeGates.some(
        (g) => g.result !== 'PASS' && g.result !== 'WAIVED',
    );
    // AC-26: every stale gate must have a current non-stale PASS/WAIVED replacement on this SHA.
    const hasUnsupersededStaleGate = gateRuns.some(
        (g) =>
            g.stale &&
            !activeGates.some(
                (active) =>
                    active.gateId === g.gateId &&
                    (active.result === 'PASS' || active.result === 'WAIVED'),
            ),
    );
    const sha7 = candidate?.candidateSha ? candidate.candidateSha.slice(0, 7) : 'none';

    const acceptDisabledReason =
        candidate === null
            ? 'build candidate first'
            : candidate.status === 'ACCEPTED' || candidate.status === 'APPLIED'
              ? `already ${candidate.status}`
              : candidate.status === 'CONFLICT'
                ? 'disabled: resolve INTEGRATION_CONFLICT and rebuild candidate'
                : candidate.status !== 'READY'
                  ? `disabled: candidate status is ${candidate.status}`
                  : activeGates.length === 0
                    ? 'disabled: no verified gate runs on current candidate'
                    : hasNonPassingActiveGate
                      ? 'disabled: one or more gates have not passed'
                      : hasUnsupersededStaleGate
                        ? 'disabled: stale gate has not been re-verified on current candidate'
                        : null;

    const applyDisabledReason =
        candidate === null
            ? 'apply unlocks after accept · never pushes'
            : candidate.status === 'APPLIED'
              ? 'already applied to local target branch'
              : candidate.status !== 'ACCEPTED'
                ? 'apply unlocks after accept · never pushes'
                : candidateDetail?.targetDiverged
                  ? 'disabled: target branch diverged — rebuild candidate first'
                  : candidateDetail && !candidateDetail.targetClean
                    ? 'disabled: target working tree has uncommitted changes'
                    : null;

    const contextItems: NavContextItem[] = runs.map((run) => ({
        label: `${run.id} [${run.status}]`,
        selected: run.id === activeRun?.id,
        onSelect: () => {
            setSelectedRunIdState(run.id);
            setExportedPatch(null);
            setActionError(null);
            setActionMessage(null);
        },
    }));

    const routePrompt = activeRun
        ? `/${activeProject?.name ?? 'project'}/${activeRun.id}/candidate`
        : '/review';

    return (
        <TerminalShell
            routePath={routePrompt}
            activeNav="review"
            health={healthQuery.data}
            runtime={runtimeQuery.data}
            pendingApprovalCount={(approvalsQuery.data ?? []).length}
            latestSeq={streamStatus.lastSeq}
            modeLabel="REVIEW"
            contextHeading="# runs"
            contextItems={contextItems}
            headerActions={activeRun ? <StateGlyph state={activeRun.status} /> : undefined}
            footerCounters={[
                `candidate ${sha7}`,
                `${String(passingActiveCount)}/${String(activeGates.length)} gates pass`,
                `${String(findings.length)} findings`,
            ]}
            onEmergencyStopComplete={() => {
                void queryClient.invalidateQueries({ queryKey: ['health'] });
            }}
        >
            {actionMessage !== null ? <div className="dc-box">{actionMessage}</div> : null}
            {actionError !== null ? (
                <div className="dc-alert-inverse" role="alert">
                    <b>[REVIEW ERROR]</b> {actionError}
                </div>
            ) : null}

            {runsQuery.isLoading ? (
                <div className="dc-dim">loading runs for review...</div>
            ) : activeRun === null ? (
                <div className="dc-box dc-dim">
                    no runs available for review yet. launch a workflow in{' '}
                    <Link to="/runs" className="dc-underline">
                        02 runs
                    </Link>
                    .
                </div>
            ) : (
                <>
                    <section className="dc-candidate-banner">
                        {candidate === null || candidateDetail === undefined ? (
                            <>
                                <div className="dc-flex-col dc-gap-6">
                                    <div>
                                        <b>run {activeRun.id}</b> ·{' '}
                                        <StateGlyph state={activeRun.status} />
                                    </div>
                                    <div className="dc-dim">
                                        no integration candidate built yet for base{' '}
                                        {activeRun.baseSha.slice(0, 7)}.
                                    </div>
                                </div>
                                <div className="dc-candidate-actions">
                                    <button
                                        type="button"
                                        className="dc-btn-primary dc-btn-lg"
                                        disabled={actionPending}
                                        onClick={() => {
                                            void handleBuildCandidate();
                                        }}
                                    >
                                        [ build candidate ]
                                    </button>
                                </div>
                            </>
                        ) : (
                            <>
                                <div className="dc-kv-130">
                                    <span className="dc-dim">candidate</span>
                                    <span className="dc-text-18-bold">
                                        {sha7} <span className="dc-dim">[{candidate.status}]</span>
                                    </span>
                                    <span className="dc-dim">base</span>
                                    <span>{candidate.baseSha.slice(0, 7)} (approved)</span>
                                    <span className="dc-dim">branch</span>
                                    <span>{candidate.branchRef}</span>
                                    <span className="dc-dim">target</span>
                                    <span>
                                        {candidate.targetRef} @{' '}
                                        {(
                                            candidateDetail.targetCurrentSha ??
                                            candidate.targetHeadShaAtBuild
                                        ).slice(0, 7)}{' '}
                                        · {candidateDetail.targetClean ? 'clean' : 'DIRTY'} ·{' '}
                                        <span
                                            className={
                                                candidateDetail.targetDiverged
                                                    ? 'dc-accent-badge'
                                                    : 'dc-accent'
                                            }
                                        >
                                            {candidateDetail.targetDiverged
                                                ? 'DIVERGED'
                                                : 'no divergence'}
                                        </span>
                                    </span>
                                    <span className="dc-dim">diff</span>
                                    <span>
                                        {candidate.diffSummary !== undefined
                                            ? `${String(candidate.diffSummary.filesChanged)} files · +${String(candidate.diffSummary.insertions)} −${String(candidate.diffSummary.deletions)} · ${String(candidate.diffSummary.binaryCount)} binary`
                                            : 'N/A'}
                                    </span>
                                </div>

                                <div className="dc-candidate-actions">
                                    {acceptDisabledReason === null ? (
                                        <button
                                            type="button"
                                            className="dc-btn-primary dc-btn-lg"
                                            disabled={actionPending}
                                            onClick={() => {
                                                void handleAcceptCandidate();
                                            }}
                                        >
                                            [ accept {sha7} ]
                                        </button>
                                    ) : (
                                        <DisabledControl
                                            label={`[ accept ${sha7} ]`}
                                            reason={acceptDisabledReason}
                                            large
                                        />
                                    )}

                                    <div className="dc-flex-row-start dc-gap-8">
                                        <button
                                            type="button"
                                            className="dc-btn-secondary"
                                            disabled={actionPending}
                                            onClick={() => {
                                                void handleBuildCandidate();
                                            }}
                                        >
                                            [ build candidate ]
                                        </button>
                                        <button
                                            type="button"
                                            className="dc-btn-secondary"
                                            disabled={actionPending}
                                            onClick={() => {
                                                void handleExportPatch();
                                            }}
                                        >
                                            export patch
                                        </button>
                                        {applyDisabledReason === null ? (
                                            <button
                                                type="button"
                                                className="dc-btn-primary"
                                                disabled={actionPending}
                                                onClick={() => {
                                                    setApplyConfirmOpen(true);
                                                }}
                                            >
                                                apply to {candidate.targetRef}
                                            </button>
                                        ) : (
                                            <DisabledControl
                                                label={`apply to ${candidate.targetRef}`}
                                                reason={applyDisabledReason}
                                            />
                                        )}
                                    </div>
                                </div>
                            </>
                        )}
                    </section>

                    {candidate !== null &&
                    (candidate.status === 'CONFLICT' || candidate.conflictDetails.length > 0) ? (
                        <section className="dc-alert-inverse" role="alert">
                            <b>[INTEGRATION_CONFLICT]</b> cherry-pick/merge conflicted while
                            building integration candidate. Resolve conflicts and rebuild:
                            <ul>
                                {candidate.conflictDetails.map((conflict) => (
                                    <li key={`${conflict.path}-${conflict.taskId ?? ''}`}>
                                        {conflict.path} · task {conflict.taskId ?? 'N/A'} · base{' '}
                                        {conflict.baseSha?.slice(0, 7) ?? 'N/A'} · candidate{' '}
                                        {conflict.candidateSha?.slice(0, 7) ?? 'N/A'}
                                    </li>
                                ))}
                            </ul>
                        </section>
                    ) : null}

                    {exportedPatch !== null ? (
                        <section className="dc-flex-col dc-gap-6">
                            <div className="dc-flex-between">
                                <span className="dc-dim">── exported unified patch ──</span>
                                <a
                                    className="dc-underline"
                                    href={`data:text/plain;charset=utf-8,${encodeURIComponent(exportedPatch)}`}
                                    download={`candidate-${sha7}.patch`}
                                >
                                    [ download candidate-{sha7}.patch ]
                                </a>
                            </div>
                            <pre className="dc-pre">
                                {exportedPatch.length > 0
                                    ? exportedPatch
                                    : '(empty diff — 0 bytes)'}
                            </pre>
                        </section>
                    ) : null}

                    <div className="dc-flex-row-start dc-gap-28">
                        <section className="dc-flex-panel-wide">
                            <div className="dc-rule-title">── gates on {sha7} ──</div>
                            {gateRuns.length === 0 ? (
                                <div className="dc-box dc-dim">no gate runs recorded yet.</div>
                            ) : (
                                <div className="dc-table-wrap">
                                    <table className="dc-table">
                                        <thead>
                                            <tr>
                                                <th>GATE</th>
                                                <th>RESULT</th>
                                                <th>EXECUTOR</th>
                                                <th>EVIDENCE</th>
                                                <th>ACTIONS</th>
                                            </tr>
                                        </thead>
                                        <tbody>
                                            {gateRuns.map((gate) => (
                                                <tr
                                                    key={gate.id}
                                                    className={gate.stale ? 'dc-muted' : undefined}
                                                >
                                                    <td>
                                                        {gate.stale ? (
                                                            <s>{gate.gateId}</s>
                                                        ) : (
                                                            gate.gateId
                                                        )}
                                                    </td>
                                                    <td>
                                                        <StatusBadge
                                                            badge={
                                                                gate.stale ? 'STALE' : gate.result
                                                            }
                                                        />
                                                    </td>
                                                    <td>
                                                        {gate.stale ? (
                                                            <span>
                                                                on{' '}
                                                                {gate.candidateSha?.slice(0, 7) ??
                                                                    'N/A'}
                                                            </span>
                                                        ) : gate.executor === 'trusted-host' ? (
                                                            <span className="dc-badge-accent">
                                                                trusted-host
                                                            </span>
                                                        ) : (
                                                            <span className="dc-dim">
                                                                {gate.executor}
                                                            </span>
                                                        )}
                                                    </td>
                                                    <td>
                                                        {gate.stale ? (
                                                            <span>
                                                                {gate.staleReason ??
                                                                    `superseded by ${sha7}`}
                                                            </span>
                                                        ) : gate.evidenceArtifactId ? (
                                                            <button
                                                                type="button"
                                                                className="dc-nav-context-btn dc-underline"
                                                                onClick={() => {
                                                                    setEvidenceGate(gate);
                                                                }}
                                                            >
                                                                view evidence (
                                                                {formatDurationMs(gate.durationMs)})
                                                            </button>
                                                        ) : (
                                                            <span className="dc-dim">
                                                                {gate.reason ?? '—'}
                                                            </span>
                                                        )}
                                                    </td>
                                                    <td>
                                                        {!gate.stale ? (
                                                            <div className="dc-flex-row dc-gap-6">
                                                                <button
                                                                    type="button"
                                                                    className="dc-btn-secondary dc-btn-sm"
                                                                    disabled={actionPending}
                                                                    onClick={() => {
                                                                        void handleRerunGate(
                                                                            gate.id,
                                                                        );
                                                                    }}
                                                                >
                                                                    [ rerun ]
                                                                </button>
                                                                <button
                                                                    type="button"
                                                                    className="dc-btn-secondary dc-btn-sm"
                                                                    disabled={actionPending}
                                                                    onClick={() => {
                                                                        setManualTargetGate(gate);
                                                                    }}
                                                                >
                                                                    [ manual evidence ]
                                                                </button>
                                                                {gate.result !== 'PASS' &&
                                                                gate.result !== 'WAIVED' ? (
                                                                    <button
                                                                        type="button"
                                                                        className="dc-btn-secondary dc-btn-sm"
                                                                        disabled={actionPending}
                                                                        onClick={() => {
                                                                            setWaiveTargetGate(
                                                                                gate,
                                                                            );
                                                                        }}
                                                                    >
                                                                        [ waive ]
                                                                    </button>
                                                                ) : null}
                                                            </div>
                                                        ) : null}
                                                    </td>
                                                </tr>
                                            ))}
                                        </tbody>
                                    </table>
                                </div>
                            )}

                            {manualTargetGate !== null ? (
                                <div className="dc-box dc-flex-col dc-gap-8 dc-mt-10">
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
                                            <span className="dc-dim">exit code</span>
                                            <input
                                                type="number"
                                                className="dc-input dc-input-sm"
                                                value={manualExitCode}
                                                onChange={(event) => {
                                                    setManualExitCode(event.target.value);
                                                }}
                                            />
                                        </label>
                                    </div>
                                    <label className="dc-flex-col dc-gap-4">
                                        <span className="dc-dim">summary</span>
                                        <input
                                            type="text"
                                            className="dc-input dc-input-sm"
                                            placeholder="e.g. pytest passed locally (42/42)"
                                            value={manualSummary}
                                            onChange={(event) => {
                                                setManualSummary(event.target.value);
                                            }}
                                        />
                                    </label>
                                    <label className="dc-flex-col dc-gap-4">
                                        <span className="dc-dim">log output</span>
                                        <textarea
                                            rows={3}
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
                                            className="dc-btn-primary"
                                            disabled={
                                                actionPending || manualSummary.trim().length === 0
                                            }
                                            onClick={() => {
                                                void handleSubmitManualEvidence();
                                            }}
                                        >
                                            [ save manual evidence ]
                                        </button>
                                        <button
                                            type="button"
                                            className="dc-btn-secondary"
                                            onClick={() => {
                                                setManualTargetGate(null);
                                            }}
                                        >
                                            [ cancel ]
                                        </button>
                                    </div>
                                </div>
                            ) : null}

                            {waiveTargetGate !== null ? (
                                <div className="dc-box dc-flex-col dc-gap-8 dc-mt-10">
                                    <div>
                                        <b>waive gate {waiveTargetGate.gateId}</b>
                                    </div>
                                    <input
                                        type="text"
                                        className="dc-input dc-input-sm"
                                        placeholder="audited waive reason..."
                                        value={waiveReason}
                                        onChange={(event) => {
                                            setWaiveReason(event.target.value);
                                        }}
                                    />
                                    <div className="dc-flex-row dc-gap-8">
                                        <button
                                            type="button"
                                            className="dc-btn-primary"
                                            disabled={
                                                actionPending || waiveReason.trim().length === 0
                                            }
                                            onClick={() => {
                                                void handleSubmitWaive();
                                            }}
                                        >
                                            [ confirm waive ]
                                        </button>
                                        <button
                                            type="button"
                                            className="dc-btn-secondary"
                                            onClick={() => {
                                                setWaiveTargetGate(null);
                                            }}
                                        >
                                            [ cancel ]
                                        </button>
                                    </div>
                                </div>
                            ) : null}
                        </section>

                        <section className="dc-flex-panel dc-flex-col dc-gap-18">
                            <div>
                                <div className="dc-rule-title">── findings ──</div>
                                {findings.length === 0 ? (
                                    <div className="dc-box-subtle dc-dim">
                                        no reviewer findings.
                                    </div>
                                ) : (
                                    <div className="dc-flex-col dc-gap-8">
                                        {findings.map((finding) => (
                                            <div key={finding.id} className="dc-box-subtle">
                                                <div>
                                                    <b>[{finding.severity}]</b> {finding.id}{' '}
                                                    {finding.file
                                                        ? `${finding.file}${finding.line ? `:${String(finding.line)}` : ''}`
                                                        : ''}
                                                </div>
                                                <div className="dc-output">
                                                    {finding.description}
                                                </div>
                                                {finding.recommendation ? (
                                                    <div className="dc-dim">
                                                        {finding.recommendation}
                                                    </div>
                                                ) : null}
                                            </div>
                                        ))}
                                    </div>
                                )}
                            </div>

                            <div>
                                <div className="dc-rule-title">── run summary ──</div>
                                <div className="dc-kv-120">
                                    <span className="dc-dim">tasks</span>
                                    <span>{activeRun.tasksSummary} ✓</span>
                                    <span className="dc-dim">age</span>
                                    <span>{formatDurationMs(activeRun.ageMs)}</span>
                                    <span className="dc-dim">tokens</span>
                                    <span>{formatTokenCount(activeRun.tokensConsumed)}</span>
                                </div>
                            </div>

                            <div>
                                <div className="dc-rule-title">── policy exceptions ──</div>
                                {(candidateDetail?.policyExceptions.length ?? 0) === 0 ? (
                                    <div className="dc-dim">none</div>
                                ) : (
                                    <ul className="dc-dim">
                                        {candidateDetail?.policyExceptions.map((item) => (
                                            <li key={item}>{item}</li>
                                        ))}
                                    </ul>
                                )}
                            </div>
                        </section>
                    </div>
                </>
            )}

            <ReviewEvidenceDrawer
                gate={evidenceGate}
                onClose={() => {
                    setEvidenceGate(null);
                }}
            />

            <ConfirmDialog
                open={applyConfirmOpen}
                title={`Apply accepted candidate ${sha7} to ${candidate?.targetRef ?? 'target'}?`}
                scopeDetail={`Fast-forwards local branch ${candidate?.targetRef ?? ''} to ${candidate?.candidateSha ?? ''}. Never pushes to remote.`}
                confirmLabel="[ confirm apply ]"
                isPending={actionPending}
                onConfirm={() => {
                    void handleConfirmApply();
                }}
                onCancel={() => {
                    setApplyConfirmOpen(false);
                }}
            />
        </TerminalShell>
    );
}
