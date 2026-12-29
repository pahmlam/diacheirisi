import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link, useNavigate, useRouterState } from '@tanstack/react-router';
import { type ReactElement, useState } from 'react';

import { DisabledControl } from '../components/DisabledControl';
import { type NavContextItem, TerminalShell } from '../components/TerminalShell';
import {
    approvePlan,
    createDraftRun,
    exportTemplate,
    fetchApprovals,
    fetchHealth,
    fetchProjects,
    fetchRunDetail,
    fetchRuns,
    fetchRuntimeStatus,
    generatePlan,
    importTemplate,
    listPlanRevisions,
    listTemplates,
    revisePlan,
} from '../lib/api-client';
import { formatEventTime, formatTokenCount } from '../lib/format';
import { useEventStream } from '../lib/sse-client';
import {
    type ApprovalProfile,
    type PlanRevisionView,
    type PlanTaskChange,
    type TemplateCategory,
    type WorkflowDefinitionInput,
    type WorkflowTaskTemplate,
    type WorkflowTemplateView,
} from '../lib/types';

// Strips an optional sha256: prefix and returns the first n hex characters.
function shortHash(raw: string | null | undefined, length: number): string {
    if (!raw) {
        return 'none';
    }
    const clean = raw.startsWith('sha256:') ? raw.slice(7) : raw;
    return clean.slice(0, length);
}

// Formats task budget in PlanEditor N×Mt style with full comma-grouped soft token limit.
function formatTaskBudget(task: WorkflowTaskTemplate): string {
    const attempts = task.budget?.maxAttempts ?? 3;
    const turns = task.budget?.maxTurnsPerAttempt ?? 5;
    const base = `${String(attempts)}×${String(turns)}t`;
    const limit = task.budget?.softTokenLimit;
    if (limit !== null && limit !== undefined) {
        return `${base} · ${formatTokenCount(limit)}`;
    }
    return base;
}

const DAG_ERROR_CODES = new Set([
    'DAG_CYCLE',
    'MISSING_DEPENDENCY_NODE',
    'SELF_DEPENDENCY',
    'DUPLICATE_TASK_KEY',
    'INVALID_OPTIONAL_EDGE',
    'UNSUPPORTED_CODE_DEPENDENCY',
]);

const SCOPE_ERROR_CODES = new Set([
    'PARALLEL_SCOPE_OVERLAP',
    'INVALID_SCOPE_PATH',
    'EMPTY_WRITE_SCOPE',
    'MISSING_MANDATORY_SCOPE_GATE',
    'POLICY_DENIED_WRITE_TASK',
    'POLICY_OVERLAP_OVERRIDE_DENIED',
]);

// Builds the deterministic pre-formatted validation checklist matching PlanEditor.dc.html.
function buildValidationChecklist(rev: PlanRevisionView): string[] {
    const errors = rev.validation.errors;
    const hasSchemaErr = errors.some((e) => e.code.includes('SCHEMA') || e.code.includes('YAML'));
    const hasDagErr = errors.some(
        (e) =>
            DAG_ERROR_CODES.has(e.code) ||
            e.code.includes('CYCLE') ||
            e.code.includes('MISSING_NODE') ||
            e.code.includes('DAG'),
    );
    const hasScopeErr = errors.some(
        (e) =>
            SCOPE_ERROR_CODES.has(e.code) || e.code.includes('OVERLAP') || e.code.includes('SCOPE'),
    );
    const hasDeniedErr = errors.some((e) => e.code === 'SCOPE_VIOLATES_DENIED_PATHS');
    const hasGateErr = errors.some(
        (e) => e.code.includes('GATE') || e.code.includes('CRITERI') || e.code.includes('UNMAPPED'),
    );

    const edgeCount = rev.definition.tasks.reduce((sum, t) => sum + t.dependsOn.length, 0);
    const deniedSet = new Set<string>();
    for (const task of rev.definition.tasks) {
        for (const p of task.scope?.deniedPaths ?? []) {
            deniedSet.add(p);
        }
    }
    const deniedSummary = deniedSet.size > 0 ? Array.from(deniedSet).join(' ') : 'none configured';

    const lines: string[] = [
        hasSchemaErr ? '✕ schema            failed' : '✓ schema            ok',
        hasDagErr
            ? '✕ dag               invalid graph'
            : `✓ dag               acyclic · ${String(rev.definition.tasks.length)} nodes · ${String(edgeCount)} edges`,
        hasScopeErr
            ? '✕ write scopes      scope policy violation'
            : '✓ write scopes      no overlap between parallel writers',
        hasDeniedErr
            ? '✕ denied paths      denied path intersection'
            : `✓ denied paths      ${deniedSummary}`,
        hasGateErr
            ? '✕ gate mapping      unmapped criterion or unknown gate'
            : '✓ gate mapping      every acceptance criterion has ≥1 gate',
    ];

    for (const err of errors) {
        lines.push(`✕ [${err.code}] ${err.path}: ${err.message}`);
    }

    const unanswered = rev.proposal.questions.filter((q) => {
        const ans = rev.answers?.[q.id] ?? q.answer;
        return ans === null || ans === undefined || ans.trim().length === 0;
    });
    if (unanswered.length > 0) {
        const hasBlocking = unanswered.some((q) => q.blocking);
        const ids = unanswered.map((q) => q.id).join(', ');
        lines.push(
            `! open question     ${ids} unanswered (${hasBlocking ? 'blocking' : 'non-blocking'})`,
        );
    }

    const hash6 = shortHash(rev.planHash, 6);
    if (rev.validation.valid) {
        lines.push(`→ ready for approval · hash ${hash6}`);
    } else {
        lines.push(`✕ blocked from approval · ${String(errors.length)} error(s)`);
    }

    return lines;
}

// Renders Screen 05 Goal & Plan Editor matching PlanEditor.dc.html and P3_SPEC §6.1.
export function PlanEditorPage(): ReactElement {
    const queryClient = useQueryClient();
    const navigate = useNavigate();
    const streamStatus = useEventStream(true);
    const searchStr = useRouterState({ select: (state) => state.location.searchStr });
    const searchRunId = new URLSearchParams(searchStr).get('runId') ?? undefined;

    const healthQuery = useQuery({ queryKey: ['health'], queryFn: fetchHealth });
    const runtimeQuery = useQuery({ queryKey: ['runtime'], queryFn: fetchRuntimeStatus });
    const projectsQuery = useQuery({ queryKey: ['projects'], queryFn: fetchProjects });
    const runsQuery = useQuery({ queryKey: ['runs'], queryFn: () => fetchRuns() });
    const templatesQuery = useQuery({ queryKey: ['templates'], queryFn: () => listTemplates() });
    const approvalsQuery = useQuery({
        queryKey: ['approvals', 'PENDING'],
        queryFn: () => fetchApprovals('PENDING'),
    });

    const projects = projectsQuery.data ?? [];
    const trustedProjects = projects.filter((p) => p.trustStatus === 'trusted');
    const runs = runsQuery.data ?? [];
    const templates = templatesQuery.data ?? [];

    const [selectedRunIdState, setSelectedRunIdState] = useState<string>('');
    const [selectedRevNum, setSelectedRevNum] = useState<number | null>(null);
    const [showLauncher, setShowLauncher] = useState(false);
    const [showTemplateIo, setShowTemplateIo] = useState(false);
    const [showDefEditor, setShowDefEditor] = useState(false);

    // Draft goal launcher state
    const [draftProjectId, setDraftProjectId] = useState<string>('');
    const [draftGoal, setDraftGoal] = useState<string>('');
    const [draftCategory, setDraftCategory] = useState<TemplateCategory | ''>('');
    const [draftProfile, setDraftProfile] = useState<ApprovalProfile>('balanced');

    // Question answers & revision instruction
    const [answersByRunRev, setAnswersByRunRev] = useState<Record<string, string>>({});
    const [reviseInstruction, setReviseInstruction] = useState<string>('');
    const [directDefText, setDirectDefText] = useState<string>('');

    // Template import/export state
    const [importName, setImportName] = useState<string>('');
    const [importCategory, setImportCategory] = useState<TemplateCategory>('feature');
    const [importFormat, setImportFormat] = useState<'yaml' | 'json'>('yaml');
    const [importRawText, setImportRawText] = useState<string>('');
    const [exportedTemplateText, setExportedTemplateText] = useState<string | null>(null);

    const [busy, setBusy] = useState(false);
    const [statusMessage, setStatusMessage] = useState<string | null>(null);
    const [errorMessage, setErrorMessage] = useState<string | null>(null);

    const defaultPlanRun =
        runs.find((r) => r.status === 'AWAITING_PLAN_APPROVAL' || r.status === 'DRAFT') ??
        runs[0] ??
        null;
    const effectiveRunId =
        selectedRunIdState ||
        (searchRunId !== undefined && runs.some((r) => r.id === searchRunId)
            ? searchRunId
            : (defaultPlanRun?.id ?? ''));

    const runDetailQuery = useQuery({
        queryKey: ['runs', effectiveRunId],
        queryFn: () => fetchRunDetail(effectiveRunId),
        enabled: effectiveRunId.length > 0,
    });

    const revisionsQuery = useQuery({
        queryKey: ['plans', effectiveRunId],
        queryFn: () => listPlanRevisions(effectiveRunId),
        enabled: effectiveRunId.length > 0,
    });

    const activeRun = runDetailQuery.data?.run ?? runs.find((r) => r.id === effectiveRunId) ?? null;
    const activeProject = activeRun
        ? projects.find((p) => p.id === activeRun.projectId)
        : undefined;
    const revisions = revisionsQuery.data ?? [];
    const latestRevision = revisions[revisions.length - 1] ?? null;
    const activeRevision =
        (selectedRevNum !== null ? revisions.find((r) => r.revision === selectedRevNum) : null) ??
        latestRevision;

    const effectiveProjectId = draftProjectId || trustedProjects[0]?.id || '';

    // Invalidates plan, run, and event caches after any planner or approval mutation.
    async function invalidatePlanQueries(runId: string): Promise<void> {
        await queryClient.invalidateQueries({ queryKey: ['plans', runId] });
        await queryClient.invalidateQueries({ queryKey: ['runs', runId] });
        await queryClient.invalidateQueries({ queryKey: ['runs'] });
        await queryClient.invalidateQueries({ queryKey: ['events'] });
    }

    // Collects merged question answers for the active revision.
    function collectAnswers(rev: PlanRevisionView | null): Record<string, string> {
        if (rev === null) {
            return {};
        }
        const merged: Record<string, string> = {};
        for (const q of rev.proposal.questions) {
            const key = `${rev.id}:${q.id}`;
            const val = answersByRunRev[key] ?? rev.answers?.[q.id] ?? q.answer ?? '';
            if (val.trim().length > 0) {
                merged[q.id] = val.trim();
            }
        }
        return merged;
    }

    // Creates a DRAFT run and immediately invokes the read-only Codex planner to generate rev 1.
    async function handleCreateDraftAndPlan(): Promise<void> {
        if (effectiveProjectId.length === 0 || draftGoal.trim().length === 0) {
            return;
        }
        setBusy(true);
        setErrorMessage(null);
        setStatusMessage(null);
        try {
            const created = await createDraftRun({
                projectId: effectiveProjectId,
                goalRequest: draftGoal.trim(),
                templateCategory: draftCategory === '' ? null : draftCategory,
                approvalProfile: draftProfile,
            });
            const generated = await generatePlan(created.run.id, {
                templateCategory: draftCategory === '' ? null : draftCategory,
            });
            setSelectedRunIdState(created.run.id);
            setSelectedRevNum(generated.revision.revision);
            setShowLauncher(false);
            setDraftGoal('');
            setStatusMessage(
                `generated rev ${String(generated.revision.revision)} · hash ${shortHash(generated.revision.planHash, 6)}`,
            );
            await invalidatePlanQueries(created.run.id);
        } catch (err) {
            setErrorMessage(err instanceof Error ? err.message : 'Failed to create draft plan.');
        } finally {
            setBusy(false);
        }
    }

    // Generates a plan revision for an existing run (optionally seeded by a chosen template).
    async function handleGenerateForRun(templateCategory?: TemplateCategory): Promise<void> {
        if (activeRun === null) {
            return;
        }
        setBusy(true);
        setErrorMessage(null);
        setStatusMessage(null);
        try {
            const generated = await generatePlan(activeRun.id, {
                templateCategory: templateCategory ?? null,
                answers: collectAnswers(activeRevision),
            });
            setSelectedRevNum(generated.revision.revision);
            setStatusMessage(
                `generated rev ${String(generated.revision.revision)} · hash ${shortHash(generated.revision.planHash, 6)}`,
            );
            await invalidatePlanQueries(activeRun.id);
        } catch (err) {
            setErrorMessage(err instanceof Error ? err.message : 'Failed to generate plan.');
        } finally {
            setBusy(false);
        }
    }

    // Sends user question answers and optional instruction to the planner to create revision + 1.
    async function handleAskPlannerToRevise(): Promise<void> {
        if (activeRun === null) {
            return;
        }
        setBusy(true);
        setErrorMessage(null);
        setStatusMessage(null);
        try {
            const revised = await revisePlan(activeRun.id, {
                answers: collectAnswers(activeRevision),
                ...(reviseInstruction.trim().length > 0
                    ? { instruction: reviseInstruction.trim() }
                    : {}),
            });
            setSelectedRevNum(revised.revision.revision);
            setReviseInstruction('');
            setStatusMessage(
                `created rev ${String(revised.revision.revision)} · hash ${shortHash(revised.revision.planHash, 6)}`,
            );
            await invalidatePlanQueries(activeRun.id);
        } catch (err) {
            setErrorMessage(err instanceof Error ? err.message : 'Failed to revise plan.');
        } finally {
            setBusy(false);
        }
    }

    // Submits direct JSON workflow definition edits to create a new user plan revision.
    async function handleApplyDirectDefinition(): Promise<void> {
        if (activeRun === null || directDefText.trim().length === 0) {
            return;
        }
        setBusy(true);
        setErrorMessage(null);
        setStatusMessage(null);
        try {
            const parsed = JSON.parse(directDefText) as WorkflowDefinitionInput;
            const revised = await revisePlan(activeRun.id, {
                definition: parsed,
                answers: collectAnswers(activeRevision),
            });
            setSelectedRevNum(revised.revision.revision);
            setShowDefEditor(false);
            setStatusMessage(
                `saved user edit rev ${String(revised.revision.revision)} · hash ${shortHash(revised.revision.planHash, 6)}`,
            );
            await invalidatePlanQueries(activeRun.id);
        } catch (err) {
            setErrorMessage(
                err instanceof Error ? err.message : 'Failed to parse or revise definition JSON.',
            );
        } finally {
            setBusy(false);
        }
    }

    // Approves the latest validated plan revision with optimistic revision + hash lock.
    async function handleApprovePlan(): Promise<void> {
        if (activeRun === null || latestRevision === null) {
            return;
        }
        setBusy(true);
        setErrorMessage(null);
        setStatusMessage(null);
        try {
            const started = await approvePlan(activeRun.id, {
                expectedRevision: latestRevision.revision,
                expectedHash: latestRevision.planHash,
                reason: 'Approved in Plan Editor UI',
            });
            setStatusMessage(
                `approved rev ${String(latestRevision.revision)} → run ${started.run.status}`,
            );
            await invalidatePlanQueries(activeRun.id);
            await navigate({ to: '/runs', search: { runId: started.run.id } });
        } catch (err) {
            setErrorMessage(err instanceof Error ? err.message : 'Failed to approve plan.');
        } finally {
            setBusy(false);
        }
    }

    // Imports a custom YAML/JSON workflow template after backend validation.
    async function handleImportTemplate(): Promise<void> {
        if (importName.trim().length === 0 || importRawText.trim().length === 0) {
            return;
        }
        setBusy(true);
        setErrorMessage(null);
        setStatusMessage(null);
        try {
            const saved = await importTemplate({
                name: importName.trim(),
                category: importCategory,
                description: '',
                rawText: importRawText,
                format: importFormat,
            });
            setImportName('');
            setImportRawText('');
            setStatusMessage(`imported template ${saved.name} v${String(saved.version)}`);
            await queryClient.invalidateQueries({ queryKey: ['templates'] });
        } catch (err) {
            setErrorMessage(err instanceof Error ? err.message : 'Failed to import template.');
        } finally {
            setBusy(false);
        }
    }

    // Exports a workflow template in deterministic YAML or JSON format.
    async function handleExportTemplate(
        tmpl: WorkflowTemplateView,
        fmt: 'yaml' | 'json',
    ): Promise<void> {
        setBusy(true);
        setErrorMessage(null);
        try {
            const res = await exportTemplate(tmpl.id, fmt);
            setExportedTemplateText(res.content);
        } catch (err) {
            setErrorMessage(err instanceof Error ? err.message : 'Failed to export template.');
        } finally {
            setBusy(false);
        }
    }

    const hash6 = shortHash(activeRevision?.planHash, 6);
    const latestHash6 = shortHash(latestRevision?.planHash, 6);
    const openQuestionCount = activeRevision
        ? activeRevision.proposal.questions.filter((q) => {
              const key = `${activeRevision.id}:${q.id}`;
              const ans = answersByRunRev[key] ?? activeRevision.answers?.[q.id] ?? q.answer ?? '';
              return ans.trim().length === 0;
          }).length
        : 0;

    const canModifyPlan =
        activeRun !== null &&
        (activeRun.status === 'DRAFT' || activeRun.status === 'AWAITING_PLAN_APPROVAL');

    const approveDisabledReason =
        activeRun === null
            ? 'disabled: select or create a draft run first'
            : latestRevision === null
              ? 'disabled: generate a plan revision first'
              : activeRun.status !== 'DRAFT' && activeRun.status !== 'AWAITING_PLAN_APPROVAL'
                ? `disabled: run is already ${activeRun.status}`
                : !latestRevision.validation.valid
                  ? `disabled: rev ${String(latestRevision.revision)} has validation errors`
                  : activeRevision !== null && activeRevision.revision !== latestRevision.revision
                    ? `disabled: previewing rev ${String(activeRevision.revision)} — switch to rev ${String(latestRevision.revision)} to approve`
                    : null;

    const diff = activeRevision?.diff ?? null;
    const showDiffMarkers =
        diff !== null && diff.baseRevision !== null && diff.baseRevision !== undefined;
    const changeByKey = new Map<string, PlanTaskChange>();
    for (const ch of diff?.taskChanges ?? []) {
        changeByKey.set(ch.logicalKey, ch);
    }

    const contextItems: NavContextItem[] = [
        ...[...revisions].reverse().map((rev) => ({
            label: `${rev.revision === activeRevision?.revision ? '> ' : '  '}rev ${String(rev.revision)} · ${rev.source} · ${formatEventTime(rev.createdAt)}`,
            selected: rev.revision === activeRevision?.revision,
            dim: rev.revision !== activeRevision?.revision,
            onSelect: () => {
                setSelectedRevNum(rev.revision);
            },
        })),
        { label: '# templates', dim: true },
        ...templates.map((tmpl) => ({
            label: `  ${tmpl.name} [${tmpl.category}]`,
            onSelect: () => {
                if (canModifyPlan) {
                    void handleGenerateForRun(tmpl.category);
                } else {
                    setDraftCategory(tmpl.category);
                    setShowLauncher(true);
                }
            },
        })),
        ...(runs.length > 0
            ? [
                  { label: '# runs', dim: true },
                  ...runs.map((run) => ({
                      label: `${run.id === activeRun?.id ? '> ' : '  '}${run.id} [${run.status}]`,
                      selected: run.id === activeRun?.id,
                      onSelect: () => {
                          setSelectedRunIdState(run.id);
                          setSelectedRevNum(null);
                      },
                  })),
              ]
            : []),
    ];

    const routePrompt =
        activeRun !== null ? `/${activeProject?.name ?? 'project'}/${activeRun.id}/plan` : '/plan';

    return (
        <TerminalShell
            routePath={routePrompt}
            activeNav="plan"
            health={healthQuery.data}
            runtime={runtimeQuery.data}
            pendingApprovalCount={(approvalsQuery.data ?? []).length}
            latestSeq={streamStatus.lastSeq}
            modeLabel="PLAN"
            contextHeading="# revisions"
            contextItems={contextItems}
            footerCounters={
                activeRevision !== null
                    ? [
                          `rev ${String(activeRevision.revision)} · hash ${hash6}`,
                          activeRevision.validation.valid ? 'valid' : 'invalid',
                          `${String(openQuestionCount)} open question${openQuestionCount === 1 ? '' : 's'}`,
                      ]
                    : ['no revision']
            }
            headerActions={
                <>
                    {activeRun !== null ? (
                        <span className="dc-dim">
                            {activeRun.id} ·{' '}
                            {activeRun.status === 'DRAFT' && activeRevision?.validation.valid
                                ? 'DRAFT → AWAITING_PLAN_APPROVAL'
                                : activeRun.status}
                        </span>
                    ) : null}
                    <button
                        type="button"
                        className="dc-btn-secondary"
                        onClick={() => {
                            setShowLauncher((prev) => !prev);
                        }}
                    >
                        [ + new draft goal ]
                    </button>
                    <button
                        type="button"
                        className="dc-btn-secondary"
                        onClick={() => {
                            setShowTemplateIo((prev) => !prev);
                        }}
                    >
                        [ templates ]
                    </button>
                    {canModifyPlan && activeRevision !== null ? (
                        <button
                            type="button"
                            className="dc-btn-secondary"
                            disabled={busy}
                            onClick={() => {
                                void handleAskPlannerToRevise();
                            }}
                        >
                            [ ask planner to revise ]
                        </button>
                    ) : (
                        <DisabledControl
                            label="[ ask planner to revise ]"
                            reason={
                                activeRun === null
                                    ? 'disabled: create or select a draft run'
                                    : activeRevision === null
                                      ? 'disabled: generate a plan first'
                                      : `disabled: run is ${activeRun.status}`
                            }
                        />
                    )}
                    {approveDisabledReason === null && latestRevision !== null ? (
                        <button
                            type="button"
                            className="dc-btn-primary"
                            disabled={busy}
                            onClick={() => {
                                void handleApprovePlan();
                            }}
                        >
                            [ approve rev {String(latestRevision.revision)} · {latestHash6} ]
                        </button>
                    ) : (
                        <DisabledControl
                            label={
                                latestRevision !== null
                                    ? `[ approve rev ${String(latestRevision.revision)} · ${latestHash6} ]`
                                    : '[ approve plan ]'
                            }
                            reason={approveDisabledReason ?? 'disabled'}
                        />
                    )}
                </>
            }
            onEmergencyStopComplete={() => {
                void queryClient.invalidateQueries({ queryKey: ['health'] });
                void queryClient.invalidateQueries({ queryKey: ['runs'] });
            }}
        >
            {statusMessage !== null ? <div className="dc-box">{statusMessage}</div> : null}
            {errorMessage !== null ? (
                <div className="dc-alert-inverse" role="alert">
                    <b>[PLAN ERROR]</b> {errorMessage}
                </div>
            ) : null}

            {showLauncher || activeRun === null ? (
                <section className="dc-box dc-flex-col dc-gap-10" aria-label="Draft goal launcher">
                    <div className="dc-flex-between dc-gap-8">
                        <span className="dc-dim">── create draft goal &amp; generate plan ──</span>
                        {activeRun !== null ? (
                            <button
                                type="button"
                                className="dc-btn-secondary dc-btn-sm"
                                onClick={() => {
                                    setShowLauncher(false);
                                }}
                            >
                                [ close ]
                            </button>
                        ) : null}
                    </div>
                    <div className="dc-col-3">
                        <label className="dc-flex-col dc-gap-4">
                            <span className="dc-dim">project (trusted)</span>
                            <select
                                aria-label="Draft project"
                                className="dc-select dc-input-sm"
                                value={effectiveProjectId}
                                onChange={(event) => {
                                    setDraftProjectId(event.target.value);
                                }}
                            >
                                {trustedProjects.length === 0 ? (
                                    <option value="">no trusted projects</option>
                                ) : null}
                                {trustedProjects.map((p) => (
                                    <option key={p.id} value={p.id}>
                                        {p.name}
                                    </option>
                                ))}
                            </select>
                        </label>
                        <label className="dc-flex-col dc-gap-4">
                            <span className="dc-dim">template skeleton</span>
                            <select
                                aria-label="Draft template"
                                className="dc-select dc-input-sm"
                                value={draftCategory}
                                onChange={(event) => {
                                    setDraftCategory(event.target.value as TemplateCategory | '');
                                }}
                            >
                                <option value="">auto-detect from goal</option>
                                <option value="feature">feature</option>
                                <option value="bug_fix">bug_fix</option>
                                <option value="code_review">code_review</option>
                                <option value="refactor">refactor</option>
                                <option value="research">research</option>
                            </select>
                        </label>
                        <label className="dc-flex-col dc-gap-4">
                            <span className="dc-dim">approval profile</span>
                            <select
                                aria-label="Draft approval profile"
                                className="dc-select dc-input-sm"
                                value={draftProfile}
                                onChange={(event) => {
                                    setDraftProfile(event.target.value as ApprovalProfile);
                                }}
                            >
                                <option value="balanced">balanced</option>
                                <option value="strict">strict</option>
                                <option value="autonomous-readonly">autonomous-readonly</option>
                            </select>
                        </label>
                    </div>
                    <label className="dc-flex-col dc-gap-4">
                        <span className="dc-dim">goal (verbatim)</span>
                        <textarea
                            rows={2}
                            className="dc-textarea"
                            placeholder="Describe the goal verbatim for the read-only Codex planner..."
                            value={draftGoal}
                            onChange={(event) => {
                                setDraftGoal(event.target.value);
                            }}
                        />
                    </label>
                    <div className="dc-flex-row dc-gap-8">
                        <button
                            type="button"
                            className="dc-btn-primary"
                            disabled={
                                busy ||
                                effectiveProjectId.length === 0 ||
                                draftGoal.trim().length === 0
                            }
                            onClick={() => {
                                void handleCreateDraftAndPlan();
                            }}
                        >
                            [ create draft &amp; generate plan ]
                        </button>
                        {trustedProjects.length === 0 ? (
                            <span className="dc-dim">
                                register and trust a project on{' '}
                                <Link to="/projects" className="dc-underline">
                                    projects
                                </Link>{' '}
                                first.
                            </span>
                        ) : null}
                    </div>
                </section>
            ) : null}

            {showTemplateIo ? (
                <section className="dc-box dc-flex-col dc-gap-12" aria-label="Workflow templates">
                    <div className="dc-flex-between dc-gap-8">
                        <span className="dc-dim">
                            ── workflow templates (built-in &amp; custom) ──
                        </span>
                        <button
                            type="button"
                            className="dc-btn-secondary dc-btn-sm"
                            onClick={() => {
                                setShowTemplateIo(false);
                            }}
                        >
                            [ close ]
                        </button>
                    </div>
                    <div className="dc-table-wrap">
                        <table className="dc-table">
                            <thead>
                                <tr>
                                    <th>NAME</th>
                                    <th>CATEGORY</th>
                                    <th>VER</th>
                                    <th>DESCRIPTION</th>
                                    <th>ACTIONS</th>
                                </tr>
                            </thead>
                            <tbody>
                                {templates.map((tmpl) => (
                                    <tr key={tmpl.id}>
                                        <td>
                                            {tmpl.name}{' '}
                                            {tmpl.isBuiltin ? (
                                                <span className="dc-badge">built-in</span>
                                            ) : null}
                                        </td>
                                        <td>{tmpl.category}</td>
                                        <td>v{String(tmpl.version)}</td>
                                        <td className="dc-dim">{tmpl.description}</td>
                                        <td>
                                            <div className="dc-flex-row dc-gap-6">
                                                {canModifyPlan ? (
                                                    <button
                                                        type="button"
                                                        className="dc-btn-secondary dc-btn-sm"
                                                        disabled={busy}
                                                        onClick={() => {
                                                            void handleGenerateForRun(
                                                                tmpl.category,
                                                            );
                                                        }}
                                                    >
                                                        [ apply / generate ]
                                                    </button>
                                                ) : null}
                                                <button
                                                    type="button"
                                                    className="dc-btn-secondary dc-btn-sm"
                                                    disabled={busy}
                                                    onClick={() => {
                                                        void handleExportTemplate(tmpl, 'yaml');
                                                    }}
                                                >
                                                    [ export yaml ]
                                                </button>
                                                <button
                                                    type="button"
                                                    className="dc-btn-secondary dc-btn-sm"
                                                    disabled={busy}
                                                    onClick={() => {
                                                        void handleExportTemplate(tmpl, 'json');
                                                    }}
                                                >
                                                    [ export json ]
                                                </button>
                                            </div>
                                        </td>
                                    </tr>
                                ))}
                            </tbody>
                        </table>
                    </div>

                    {exportedTemplateText !== null ? (
                        <div className="dc-flex-col dc-gap-6">
                            <div className="dc-dim">── exported template ──</div>
                            <pre className="dc-pre">{exportedTemplateText}</pre>
                        </div>
                    ) : null}

                    <div className="dc-dashed-divider dc-flex-col dc-gap-8">
                        <div className="dc-dim">── import custom template (YAML / JSON) ──</div>
                        <div className="dc-col-3">
                            <label className="dc-flex-col dc-gap-4">
                                <span className="dc-dim">template name</span>
                                <input
                                    type="text"
                                    className="dc-input dc-input-sm"
                                    placeholder="e.g. custom-service"
                                    value={importName}
                                    onChange={(event) => {
                                        setImportName(event.target.value);
                                    }}
                                />
                            </label>
                            <label className="dc-flex-col dc-gap-4">
                                <span className="dc-dim">category</span>
                                <select
                                    aria-label="Import template category"
                                    className="dc-select dc-input-sm"
                                    value={importCategory}
                                    onChange={(event) => {
                                        setImportCategory(event.target.value as TemplateCategory);
                                    }}
                                >
                                    <option value="feature">feature</option>
                                    <option value="bug_fix">bug_fix</option>
                                    <option value="code_review">code_review</option>
                                    <option value="refactor">refactor</option>
                                    <option value="research">research</option>
                                </select>
                            </label>
                            <label className="dc-flex-col dc-gap-4">
                                <span className="dc-dim">format</span>
                                <select
                                    aria-label="Import template format"
                                    className="dc-select dc-input-sm"
                                    value={importFormat}
                                    onChange={(event) => {
                                        const v = event.target.value;
                                        if (v === 'yaml' || v === 'json') {
                                            setImportFormat(v);
                                        }
                                    }}
                                >
                                    <option value="yaml">yaml</option>
                                    <option value="json">json</option>
                                </select>
                            </label>
                        </div>
                        <textarea
                            rows={4}
                            aria-label="Template YAML or JSON content"
                            className="dc-textarea"
                            placeholder="Paste safe workflow YAML or JSON..."
                            value={importRawText}
                            onChange={(event) => {
                                setImportRawText(event.target.value);
                            }}
                        />
                        <div>
                            <button
                                type="button"
                                className="dc-btn-primary dc-btn-sm"
                                disabled={
                                    busy ||
                                    importName.trim().length === 0 ||
                                    importRawText.trim().length === 0
                                }
                                onClick={() => {
                                    void handleImportTemplate();
                                }}
                            >
                                [ import template ]
                            </button>
                        </div>
                    </div>
                </section>
            ) : null}

            {activeRun !== null ? (
                <>
                    <section className="dc-plan-split">
                        <div className="dc-plan-goal-col">
                            <div className="dc-dim">── goal (verbatim) ──</div>
                            <div className="dc-goal-quote">"{activeRun.goalRequest}"</div>
                            <div className="dc-dim dc-mt-10">
                                base {shortHash(activeRun.baseSha, 7)} · target{' '}
                                {activeRun.targetRef} · approval profile{' '}
                                <span className="dc-fg">{activeRun.approvalProfile}</span>
                            </div>
                        </div>

                        <div className="dc-plan-side-col">
                            <div className="dc-dim">── assumptions / questions ──</div>
                            {activeRevision === null ? (
                                <div className="dc-dim dc-mt-6">
                                    no plan revision generated yet.
                                    {canModifyPlan ? (
                                        <div className="dc-mt-6">
                                            <button
                                                type="button"
                                                className="dc-btn-primary"
                                                disabled={busy}
                                                onClick={() => {
                                                    void handleGenerateForRun();
                                                }}
                                            >
                                                [ generate plan ]
                                            </button>
                                        </div>
                                    ) : null}
                                </div>
                            ) : (
                                <div className="dc-flex-col dc-gap-6 dc-mt-6">
                                    {activeRevision.proposal.assumptions.map((a) => (
                                        <div key={a.id}>
                                            {a.id} {a.text}
                                        </div>
                                    ))}
                                    {activeRevision.proposal.questions.map((q) => {
                                        const ansKey = `${activeRevision.id}:${q.id}`;
                                        const currentVal =
                                            answersByRunRev[ansKey] ??
                                            activeRevision.answers?.[q.id] ??
                                            q.answer ??
                                            '';
                                        return (
                                            <div key={q.id} className="dc-flex-col dc-gap-4">
                                                <div>
                                                    <span className="dc-accent">{q.id}</span>{' '}
                                                    {q.question}{' '}
                                                    <span className="dc-dim">
                                                        (planner default:{' '}
                                                        {q.defaultAnswer ?? 'none'})
                                                    </span>
                                                </div>
                                                {canModifyPlan ? (
                                                    <input
                                                        type="text"
                                                        className="dc-input dc-input-sm"
                                                        aria-label={`Answer for ${q.id}`}
                                                        placeholder={`answer ${q.id}...`}
                                                        value={currentVal}
                                                        onChange={(event) => {
                                                            const val = event.target.value;
                                                            setAnswersByRunRev((prev) => ({
                                                                ...prev,
                                                                [ansKey]: val,
                                                            }));
                                                        }}
                                                    />
                                                ) : currentVal.length > 0 ? (
                                                    <div className="dc-dim">→ {currentVal}</div>
                                                ) : null}
                                            </div>
                                        );
                                    })}
                                    {canModifyPlan ? (
                                        <div className="dc-flex-row dc-gap-6 dc-mt-4">
                                            <input
                                                type="text"
                                                className="dc-input dc-input-sm"
                                                aria-label="Revision instruction"
                                                placeholder="optional revision instruction..."
                                                value={reviseInstruction}
                                                onChange={(event) => {
                                                    setReviseInstruction(event.target.value);
                                                }}
                                            />
                                        </div>
                                    ) : null}
                                </div>
                            )}
                        </div>
                    </section>

                    {activeRevision !== null ? (
                        <>
                            <section>
                                <div className="dc-flex-between dc-gap-8">
                                    <div className="dc-dim">
                                        ── tasks ({String(activeRevision.definition.tasks.length)})
                                        ──
                                        {showDiffMarkers ? (
                                            <>
                                                {' '}
                                                changed vs rev {String(
                                                    diff.baseRevision,
                                                )} marked <span className="dc-fg">~</span> /{' '}
                                                <span className="dc-fg">+</span> /{' '}
                                                <span className="dc-fg">-</span>
                                            </>
                                        ) : null}
                                    </div>
                                    {canModifyPlan ? (
                                        <button
                                            type="button"
                                            className="dc-btn-secondary dc-btn-sm"
                                            onClick={() => {
                                                if (!showDefEditor) {
                                                    setDirectDefText(
                                                        JSON.stringify(
                                                            activeRevision.definition,
                                                            null,
                                                            2,
                                                        ),
                                                    );
                                                }
                                                setShowDefEditor((prev) => !prev);
                                            }}
                                        >
                                            {showDefEditor ? '[ hide json ]' : '[ edit json ]'}
                                        </button>
                                    ) : null}
                                </div>

                                {showDefEditor ? (
                                    <div className="dc-box dc-flex-col dc-gap-8 dc-mt-6">
                                        <textarea
                                            rows={10}
                                            aria-label="Workflow definition JSON"
                                            className="dc-textarea"
                                            value={directDefText}
                                            onChange={(event) => {
                                                setDirectDefText(event.target.value);
                                            }}
                                        />
                                        <div className="dc-flex-row dc-gap-8">
                                            <button
                                                type="button"
                                                className="dc-btn-primary dc-btn-sm"
                                                disabled={busy}
                                                onClick={() => {
                                                    void handleApplyDirectDefinition();
                                                }}
                                            >
                                                [ save user edit ]
                                            </button>
                                            <button
                                                type="button"
                                                className="dc-btn-secondary dc-btn-sm"
                                                onClick={() => {
                                                    setShowDefEditor(false);
                                                }}
                                            >
                                                [ cancel ]
                                            </button>
                                        </div>
                                    </div>
                                ) : null}

                                <div className="dc-table-wrap dc-mt-6">
                                    <table className="dc-table dc-table-wide">
                                        <thead>
                                            <tr>
                                                <th> </th>
                                                <th>TASK</th>
                                                <th>ROLE</th>
                                                <th>DEPENDS ON</th>
                                                <th>WRITE SCOPE</th>
                                                <th>GATES</th>
                                                <th className="dc-num">BUDGET</th>
                                            </tr>
                                        </thead>
                                        <tbody>
                                            {activeRevision.definition.tasks.map((task) => {
                                                const ch = changeByKey.get(task.logicalKey);
                                                const marker =
                                                    !showDiffMarkers || ch === undefined
                                                        ? ' '
                                                        : ch.changeType === 'added'
                                                          ? '+'
                                                          : ch.changeType === 'modified'
                                                            ? '~'
                                                            : ' ';
                                                const isHighlighted = marker !== ' ';
                                                const addedDeps = new Set(
                                                    showDiffMarkers
                                                        ? (ch?.addedDependencies ?? [])
                                                        : [],
                                                );
                                                const writeScope =
                                                    task.scope?.workspaceMode === 'read-only'
                                                        ? 'read-only'
                                                        : (task.scope?.writePaths.length ?? 0) > 0
                                                          ? (task.scope?.writePaths.join(', ') ??
                                                            '—')
                                                          : task.scope?.workspaceMode === 'snapshot'
                                                            ? 'snapshot'
                                                            : '—';

                                                return (
                                                    <tr
                                                        key={task.logicalKey}
                                                        className={
                                                            isHighlighted
                                                                ? 'dc-row-highlight'
                                                                : undefined
                                                        }
                                                    >
                                                        <td>
                                                            {isHighlighted ? <b>{marker}</b> : ' '}
                                                        </td>
                                                        <td>{task.logicalKey}</td>
                                                        <td>{task.agentProfileId}</td>
                                                        <td>
                                                            {task.dependsOn.length === 0 ? (
                                                                <span className="dc-dim">—</span>
                                                            ) : (
                                                                task.dependsOn.map((dep, idx) => {
                                                                    const isAdded = addedDeps.has(
                                                                        dep.taskId,
                                                                    );
                                                                    const label = `${dep.taskId} [${dep.condition}]`;
                                                                    return (
                                                                        <div
                                                                            key={`${dep.taskId}-${dep.condition}-${String(idx)}`}
                                                                        >
                                                                            {isAdded ? (
                                                                                <b>+ {label}</b>
                                                                            ) : (
                                                                                label
                                                                            )}
                                                                        </div>
                                                                    );
                                                                })
                                                            )}
                                                        </td>
                                                        <td
                                                            className={
                                                                writeScope === 'read-only' ||
                                                                writeScope === '—'
                                                                    ? 'dc-dim'
                                                                    : undefined
                                                            }
                                                        >
                                                            {writeScope}
                                                        </td>
                                                        <td>
                                                            {task.gates.length > 0
                                                                ? task.gates.join(', ')
                                                                : '—'}
                                                        </td>
                                                        <td className="dc-num">
                                                            {formatTaskBudget(task)}
                                                        </td>
                                                    </tr>
                                                );
                                            })}
                                            {showDiffMarkers
                                                ? diff.removedTasks.map((removedKey) => (
                                                      <tr
                                                          key={`removed-${removedKey}`}
                                                          className="dc-row-highlight dc-stale"
                                                      >
                                                          <td>
                                                              <b>-</b>
                                                          </td>
                                                          <td>{removedKey}</td>
                                                          <td colSpan={5}>
                                                              removed in rev{' '}
                                                              {String(activeRevision.revision)}
                                                          </td>
                                                      </tr>
                                                  ))
                                                : null}
                                        </tbody>
                                    </table>
                                </div>
                            </section>

                            <section className="dc-plan-split">
                                <div className="dc-plan-validate-col">
                                    <div className="dc-dim">
                                        $ diacheirisi plan validate --rev{' '}
                                        {String(activeRevision.revision)}
                                    </div>
                                    <pre className="dc-pre-plain dc-mt-6">
                                        {buildValidationChecklist(activeRevision).join('\n')}
                                    </pre>
                                </div>

                                <div className="dc-plan-estimate-col">
                                    <div className="dc-dim">── estimate (not a promise) ──</div>
                                    <div className="dc-kv-200 dc-mt-6">
                                        <span className="dc-dim">max parallel writers</span>
                                        <span>
                                            {String(
                                                activeRevision.proposal.estimates
                                                    .maxParallelWriters,
                                            )}
                                        </span>
                                        <span className="dc-dim">attempt budget</span>
                                        <span>
                                            {String(
                                                activeRevision.proposal.estimates
                                                    .totalAttemptsBudget,
                                            )}{' '}
                                            attempts ·{' '}
                                            {String(
                                                activeRevision.proposal.estimates.totalTurnsBudget,
                                            )}{' '}
                                            turns
                                        </span>
                                        <span className="dc-dim">soft token budget</span>
                                        <span>
                                            {formatTokenCount(
                                                activeRevision.proposal.estimates.softTokenBudget,
                                            )}
                                        </span>
                                        <span className="dc-dim">gate executor</span>
                                        <span>
                                            {runtimeQuery.data?.capabilities?.['command/exec']
                                                ?.state === 'supported'
                                                ? 'runtime-sandboxed'
                                                : activeProject?.executionTrust === 'trusted-host'
                                                  ? 'trusted-host'
                                                  : 'manual (no sandbox)'}
                                        </span>
                                    </div>
                                    {activeRevision.proposal.risks.length > 0 ? (
                                        <div className="dc-mt-10 dc-flex-col dc-gap-4">
                                            <div className="dc-dim">── risks ──</div>
                                            {activeRevision.proposal.risks.map((r) => (
                                                <div key={r.id} className="dc-text-12">
                                                    <b>[{r.severity}]</b> {r.id}: {r.description}{' '}
                                                    <span className="dc-dim">
                                                        (mitigation: {r.mitigation})
                                                    </span>
                                                </div>
                                            ))}
                                        </div>
                                    ) : null}
                                </div>
                            </section>
                        </>
                    ) : null}
                </>
            ) : null}
        </TerminalShell>
    );
}
