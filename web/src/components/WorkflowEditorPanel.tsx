import { useQueryClient } from '@tanstack/react-query';
import { type ReactElement, useState } from 'react';

import { createRun, createWorkflow, validateWorkflow } from '../lib/api-client';
import {
    type ApprovalProfile,
    type DependencyCondition,
    type IntegrationStrategy,
    type Project,
    type TaskType,
    type WorkflowDefinitionInput,
    type WorkflowDefinitionRecord,
    type WorkflowValidationResponse,
    type WorkspaceMode,
} from '../lib/types';

export interface WorkflowEditorPanelProps {
    projects: readonly Project[];
    savedWorkflows: readonly WorkflowDefinitionRecord[];
    onRunCreated: (runId: string) => void;
    onClose: () => void;
}

interface EditableTaskRow {
    logicalKey: string;
    title: string;
    type: TaskType;
    objective: string;
    depTaskId: string;
    depCondition: DependencyCondition;
    depArtifactType: string;
    writePathsText: string;
    deniedPathsText: string;
    workspaceMode: WorkspaceMode;
    gatesText: string;
    priority: string;
    maxAttempts: string;
    maxTurnsPerAttempt: string;
    maxWallTimeSeconds: string;
}

const DEFAULT_NEW_TASK_ROW: EditableTaskRow = {
    logicalKey: 'impl',
    title: 'Implementation',
    type: 'implementation',
    objective: 'Implement feature changes within writePaths.',
    depTaskId: 'contract',
    depCondition: 'accepted',
    depArtifactType: '',
    writePathsText: 'src/**',
    deniedPathsText: '.git/**,.env*',
    workspaceMode: 'isolated-write',
    gatesText: 'scope',
    priority: '50',
    maxAttempts: '3',
    maxTurnsPerAttempt: '5',
    maxWallTimeSeconds: '1800',
};

const DEFAULT_TASK_ROWS: EditableTaskRow[] = [
    {
        logicalKey: 'contract',
        title: 'API contract',
        type: 'contract',
        objective: 'Define the interface contract and expected artifacts.',
        depTaskId: '',
        depCondition: 'accepted',
        depArtifactType: '',
        writePathsText: 'docs/**',
        deniedPathsText: '.git/**,.env*',
        workspaceMode: 'isolated-write',
        gatesText: 'scope',
        priority: '70',
        maxAttempts: '3',
        maxTurnsPerAttempt: '5',
        maxWallTimeSeconds: '1800',
    },
    DEFAULT_NEW_TASK_ROW,
];

// Serializes a WorkflowDefinitionInput into clean deterministic YAML text without dependencies.
function serializeDefinitionToYaml(def: WorkflowDefinitionInput): string {
    const lines: string[] = [
        'schemaVersion: 1',
        `name: ${JSON.stringify(def.name)}`,
        `version: ${String(def.version)}`,
        `description: ${JSON.stringify(def.description)}`,
        'policy:',
        `  maxActiveTasks: ${String(def.policy?.maxActiveTasks ?? 3)}`,
        `  integrationStrategy: ${def.policy?.integrationStrategy ?? 'cherry_pick'}`,
        `  allowScopeOverlapOverride: ${String(def.policy?.allowScopeOverlapOverride ?? false)}`,
        `  interruptOnBudgetExceeded: ${String(def.policy?.interruptOnBudgetExceeded ?? false)}`,
        `  failureMode: ${def.policy?.failureMode ?? 'continue_independent'}`,
    ];
    if (def.policy?.softTokenLimit !== null && def.policy?.softTokenLimit !== undefined) {
        lines.push(`  softTokenLimit: ${String(def.policy.softTokenLimit)}`);
    }
    lines.push('tasks:');
    for (const task of def.tasks) {
        lines.push(`  - logicalKey: ${JSON.stringify(task.logicalKey)}`);
        lines.push(`    title: ${JSON.stringify(task.title)}`);
        lines.push(`    type: ${task.type}`);
        lines.push(`    objective: ${JSON.stringify(task.objective)}`);
        lines.push(`    priority: ${String(task.priority)}`);
        if (task.dependsOn.length === 0) {
            lines.push('    dependsOn: []');
        } else {
            lines.push('    dependsOn:');
            for (const dep of task.dependsOn) {
                lines.push(`      - taskId: ${JSON.stringify(dep.taskId)}`);
                lines.push(`        condition: ${dep.condition}`);
                if (dep.artifactType) {
                    lines.push(`        artifactType: ${JSON.stringify(dep.artifactType)}`);
                }
            }
        }
        lines.push('    scope:');
        lines.push(`      workspaceMode: ${task.scope?.workspaceMode ?? 'isolated-write'}`);
        lines.push(`      enforcement: ${task.scope?.enforcement ?? 'verify-and-gate'}`);
        lines.push(`      readPaths: ${JSON.stringify(task.scope?.readPaths ?? ['**'])}`);
        lines.push(`      writePaths: ${JSON.stringify(task.scope?.writePaths ?? [])}`);
        lines.push(`      deniedPaths: ${JSON.stringify(task.scope?.deniedPaths ?? [])}`);
        lines.push(`    gates: ${JSON.stringify(task.gates)}`);
        lines.push('    budget:');
        lines.push(`      maxAttempts: ${String(task.budget?.maxAttempts ?? 3)}`);
        lines.push(`      maxTurnsPerAttempt: ${String(task.budget?.maxTurnsPerAttempt ?? 5)}`);
        lines.push(`      maxWallTimeSeconds: ${String(task.budget?.maxWallTimeSeconds ?? 1800)}`);
    }
    return lines.join('\n');
}

// Splits comma-separated text into trimmed non-empty strings.
function splitCommaList(raw: string): string[] {
    return raw
        .split(',')
        .map((item) => item.trim())
        .filter((item) => item.length > 0);
}

// Renders the table-based DAG workflow editor with YAML/JSON import/export, validation, and run launch.
export function WorkflowEditorPanel({
    projects,
    savedWorkflows,
    onRunCreated,
    onClose,
}: WorkflowEditorPanelProps): ReactElement {
    const queryClient = useQueryClient();
    const trustedProjects = projects.filter((p) => p.trustStatus === 'trusted');

    const [projectId, setProjectId] = useState(trustedProjects[0]?.id ?? '');
    const [wfName, setWfName] = useState('feature-workflow');
    const [wfVersion, setWfVersion] = useState('1');
    const [maxActiveTasks, setMaxActiveTasks] = useState('3');
    const [strategy, setStrategy] = useState<IntegrationStrategy>('cherry_pick');
    const [softTokenLimit, setSoftTokenLimit] = useState('');
    const [rows, setRows] = useState<EditableTaskRow[]>(DEFAULT_TASK_ROWS);

    const [inputMode, setInputMode] = useState<'table' | 'raw'>('table');
    const [rawFormat, setRawFormat] = useState<'yaml' | 'json'>('yaml');
    const [rawText, setRawText] = useState('');

    const [validation, setValidation] = useState<WorkflowValidationResponse | null>(null);
    const [savedWorkflowId, setSavedWorkflowId] = useState(savedWorkflows[0]?.id ?? '');
    const [goalRequest, setGoalRequest] = useState('Implement workflow objective');
    const [baseRef, setBaseRef] = useState('HEAD');
    const [approvalProfile, setApprovalProfile] = useState<ApprovalProfile>('balanced');
    const [busy, setBusy] = useState(false);
    const [statusMessage, setStatusMessage] = useState<string | null>(null);
    const [errorMessage, setErrorMessage] = useState<string | null>(null);

    const effectiveProjectId = projectId || trustedProjects[0]?.id || '';
    const effectiveWorkflowId = savedWorkflowId || savedWorkflows[0]?.id || '';

    // Builds a WorkflowDefinitionInput payload from the current table editor rows.
    function buildDefinitionFromTable(): WorkflowDefinitionInput {
        const cleanLimit = softTokenLimit.replace(/,/g, '').trim();
        const parsedLimit = cleanLimit.length > 0 ? Number(cleanLimit) : null;
        return {
            schemaVersion: 1,
            name: wfName.trim() || 'workflow',
            version: Math.max(1, Number(wfVersion) || 1),
            description: '',
            policy: {
                maxActiveTasks: Math.max(1, Number(maxActiveTasks) || 3),
                approvalProfile: null,
                integrationStrategy: strategy,
                allowScopeOverlapOverride: false,
                softTokenLimit:
                    parsedLimit !== null && Number.isFinite(parsedLimit) ? parsedLimit : null,
                interruptOnBudgetExceeded: false,
                failureMode: 'continue_independent',
            },
            tasks: rows.map((row) => ({
                logicalKey: row.logicalKey.trim(),
                title: row.title.trim() || row.logicalKey.trim(),
                type: row.type,
                objective: row.objective.trim() || 'Execute task',
                agentProfileId: 'default@1',
                dependsOn:
                    row.depTaskId.trim().length > 0
                        ? [
                              {
                                  taskId: row.depTaskId.trim(),
                                  condition: row.depCondition,
                                  optional: false,
                                  ...(row.depArtifactType.trim().length > 0
                                      ? { artifactType: row.depArtifactType.trim() }
                                      : {}),
                              },
                          ]
                        : [],
                scope: {
                    readPaths: ['**'],
                    writePaths: splitCommaList(row.writePathsText),
                    deniedPaths: splitCommaList(row.deniedPathsText),
                    workspaceMode: row.workspaceMode,
                    enforcement: 'verify-and-gate',
                },
                acceptanceCriteria: [],
                expectedArtifacts: [],
                gates: splitCommaList(row.gatesText),
                priority: Math.min(100, Math.max(0, Number(row.priority) || 50)),
                budget: {
                    maxAttempts: Math.max(1, Number(row.maxAttempts) || 3),
                    maxTurnsPerAttempt: Math.max(1, Number(row.maxTurnsPerAttempt) || 5),
                    maxWallTimeSeconds: Math.max(60, Number(row.maxWallTimeSeconds) || 1800),
                },
                nativeDelegation: { allowed: false, maxDepth: 0, maxConcurrentThreads: 2 },
                optional: false,
            })),
        };
    }

    // Runs side-effect-free workflow validation (AC-06).
    async function handleValidate(): Promise<void> {
        setBusy(true);
        setErrorMessage(null);
        setStatusMessage(null);
        try {
            const payload =
                inputMode === 'raw'
                    ? { rawText, format: rawFormat }
                    : { definition: buildDefinitionFromTable() };
            const res = await validateWorkflow(
                payload,
                effectiveProjectId.length > 0 ? effectiveProjectId : undefined,
            );
            setValidation(res);
            setStatusMessage(
                res.valid
                    ? `[VALID] topo: ${res.topoOrder.join(' → ')} (${String(res.warnings.length)} warnings)`
                    : `[INVALID] ${String(res.errors.length)} error(s)`,
            );
        } catch (err) {
            setErrorMessage(err instanceof Error ? err.message : 'Workflow validation failed.');
        } finally {
            setBusy(false);
        }
    }

    // Saves an immutable versioned workflow definition under the selected trusted project.
    async function handleSaveWorkflow(): Promise<void> {
        if (effectiveProjectId.length === 0) {
            setErrorMessage('Register and trust a project on /projects first.');
            return;
        }
        setBusy(true);
        setErrorMessage(null);
        setStatusMessage(null);
        try {
            const payload =
                inputMode === 'raw'
                    ? { projectId: effectiveProjectId, rawText, format: rawFormat }
                    : { projectId: effectiveProjectId, definition: buildDefinitionFromTable() };
            const saved = await createWorkflow(payload);
            setSavedWorkflowId(saved.id);
            setStatusMessage(
                `saved workflow ${saved.name} v${String(saved.version)} (${saved.id})`,
            );
            await queryClient.invalidateQueries({ queryKey: ['workflows'] });
        } catch (err) {
            setErrorMessage(err instanceof Error ? err.message : 'Failed to save workflow.');
        } finally {
            setBusy(false);
        }
    }

    // Starts a DAG workflow run from the selected saved workflow definition.
    async function handleStartRun(): Promise<void> {
        if (effectiveProjectId.length === 0 || effectiveWorkflowId.length === 0) {
            setErrorMessage('Select a trusted project and save or choose a workflow first.');
            return;
        }
        setBusy(true);
        setErrorMessage(null);
        setStatusMessage(null);
        try {
            const created = await createRun({
                projectId: effectiveProjectId,
                workflowDefinitionId: effectiveWorkflowId,
                goalRequest: goalRequest.trim() || 'Execute workflow',
                baseRef: baseRef.trim() || 'HEAD',
                approvalProfile,
                autoStart: true,
            });
            await queryClient.invalidateQueries({ queryKey: ['runs'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
            onRunCreated(created.run.id);
        } catch (err) {
            setErrorMessage(err instanceof Error ? err.message : 'Failed to start workflow run.');
        } finally {
            setBusy(false);
        }
    }

    // Exports the table workflow definition into raw JSON or YAML text mode.
    function handleExport(fmt: 'json' | 'yaml'): void {
        const def = buildDefinitionFromTable();
        setRawFormat(fmt);
        setRawText(fmt === 'json' ? JSON.stringify(def, null, 2) : serializeDefinitionToYaml(def));
        setInputMode('raw');
    }

    // Updates a single field on a table task row.
    function updateRow(index: number, patch: Partial<EditableTaskRow>): void {
        setRows((prev) => prev.map((row, idx) => (idx === index ? { ...row, ...patch } : row)));
    }

    return (
        <section className="dc-box dc-flex-col dc-gap-12" aria-label="Workflow editor">
            <div className="dc-flex-between dc-gap-8">
                <div className="dc-dim">── workflow &amp; DAG run builder ──</div>
                <div className="dc-flex-row dc-gap-8">
                    <button
                        type="button"
                        className={
                            inputMode === 'table'
                                ? 'dc-btn-primary dc-btn-sm'
                                : 'dc-btn-secondary dc-btn-sm'
                        }
                        onClick={() => {
                            setInputMode('table');
                        }}
                    >
                        [ table editor ]
                    </button>
                    <button
                        type="button"
                        className={
                            inputMode === 'raw'
                                ? 'dc-btn-primary dc-btn-sm'
                                : 'dc-btn-secondary dc-btn-sm'
                        }
                        onClick={() => {
                            if (rawText.trim().length === 0) {
                                handleExport('yaml');
                            } else {
                                setInputMode('raw');
                            }
                        }}
                    >
                        [ json / yaml ]
                    </button>
                    <button
                        type="button"
                        className="dc-btn-secondary dc-btn-sm"
                        onClick={() => {
                            handleExport('yaml');
                        }}
                    >
                        export yaml
                    </button>
                    <button
                        type="button"
                        className="dc-btn-secondary dc-btn-sm"
                        onClick={() => {
                            handleExport('json');
                        }}
                    >
                        export json
                    </button>
                    <button type="button" className="dc-btn-secondary dc-btn-sm" onClick={onClose}>
                        [ close ]
                    </button>
                </div>
            </div>

            <div className="dc-col-3">
                <label className="dc-flex-col dc-gap-4">
                    <span className="dc-dim">project (trusted)</span>
                    <select
                        className="dc-select dc-input-sm"
                        value={effectiveProjectId}
                        onChange={(event) => {
                            setProjectId(event.target.value);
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
                    <span className="dc-dim">workflow name</span>
                    <input
                        type="text"
                        className="dc-input dc-input-sm"
                        value={wfName}
                        onChange={(event) => {
                            setWfName(event.target.value);
                        }}
                    />
                </label>
                <label className="dc-flex-col dc-gap-4">
                    <span className="dc-dim">version / maxActive / strategy</span>
                    <div className="dc-flex-row dc-gap-6">
                        <input
                            type="number"
                            aria-label="Workflow version"
                            className="dc-input dc-input-sm"
                            value={wfVersion}
                            onChange={(event) => {
                                setWfVersion(event.target.value);
                            }}
                        />
                        <input
                            type="number"
                            aria-label="Max active tasks"
                            className="dc-input dc-input-sm"
                            value={maxActiveTasks}
                            onChange={(event) => {
                                setMaxActiveTasks(event.target.value);
                            }}
                        />
                        <select
                            aria-label="Integration strategy"
                            className="dc-select dc-input-sm"
                            value={strategy}
                            onChange={(event) => {
                                const val = event.target.value;
                                if (val === 'cherry_pick' || val === 'merge_no_ff') {
                                    setStrategy(val);
                                }
                            }}
                        >
                            <option value="cherry_pick">cherry_pick</option>
                            <option value="merge_no_ff">merge_no_ff</option>
                        </select>
                    </div>
                </label>
            </div>

            {inputMode === 'raw' ? (
                <div className="dc-flex-col dc-gap-8">
                    <div className="dc-flex-row dc-gap-8">
                        <span className="dc-dim">format:</span>
                        <select
                            aria-label="Import format"
                            className="dc-select dc-input-sm"
                            value={rawFormat}
                            onChange={(event) => {
                                const val = event.target.value;
                                if (val === 'yaml' || val === 'json') {
                                    setRawFormat(val);
                                }
                            }}
                        >
                            <option value="yaml">yaml</option>
                            <option value="json">json</option>
                        </select>
                    </div>
                    <textarea
                        rows={10}
                        aria-label="Workflow YAML or JSON"
                        className="dc-textarea"
                        placeholder="Paste workflow YAML or JSON..."
                        value={rawText}
                        onChange={(event) => {
                            setRawText(event.target.value);
                        }}
                    />
                </div>
            ) : (
                <div className="dc-flex-col dc-gap-8">
                    {rows.map((row, idx) => (
                        <div key={`task-row-${String(idx)}`} className="dc-editor-row">
                            <div className="dc-col-3">
                                <label className="dc-flex-col dc-gap-4">
                                    <span className="dc-dim">logicalKey</span>
                                    <input
                                        type="text"
                                        className="dc-input dc-input-sm"
                                        value={row.logicalKey}
                                        onChange={(event) => {
                                            updateRow(idx, { logicalKey: event.target.value });
                                        }}
                                    />
                                </label>
                                <label className="dc-flex-col dc-gap-4">
                                    <span className="dc-dim">title</span>
                                    <input
                                        type="text"
                                        className="dc-input dc-input-sm"
                                        value={row.title}
                                        onChange={(event) => {
                                            updateRow(idx, { title: event.target.value });
                                        }}
                                    />
                                </label>
                                <label className="dc-flex-col dc-gap-4">
                                    <span className="dc-dim">type · workspaceMode</span>
                                    <div className="dc-flex-row dc-gap-6">
                                        <select
                                            className="dc-select dc-input-sm"
                                            value={row.type}
                                            onChange={(event) => {
                                                updateRow(idx, {
                                                    type: event.target.value as TaskType,
                                                });
                                            }}
                                        >
                                            <option value="analysis">analysis</option>
                                            <option value="contract">contract</option>
                                            <option value="implementation">implementation</option>
                                            <option value="testing">testing</option>
                                            <option value="review">review</option>
                                            <option value="integration">integration</option>
                                            <option value="documentation">documentation</option>
                                            <option value="manual">manual</option>
                                        </select>
                                        <select
                                            className="dc-select dc-input-sm"
                                            value={row.workspaceMode}
                                            onChange={(event) => {
                                                updateRow(idx, {
                                                    workspaceMode: event.target
                                                        .value as WorkspaceMode,
                                                });
                                            }}
                                        >
                                            <option value="isolated-write">isolated-write</option>
                                            <option value="read-only">read-only</option>
                                            <option value="snapshot">snapshot</option>
                                        </select>
                                    </div>
                                </label>
                            </div>
                            <div className="dc-col-3">
                                <label className="dc-flex-col dc-gap-4">
                                    <span className="dc-dim">dependsOn key · condition</span>
                                    <div className="dc-flex-row dc-gap-6">
                                        <input
                                            type="text"
                                            placeholder="pred key"
                                            className="dc-input dc-input-sm"
                                            value={row.depTaskId}
                                            onChange={(event) => {
                                                updateRow(idx, { depTaskId: event.target.value });
                                            }}
                                        />
                                        <select
                                            aria-label={`Condition for ${row.logicalKey}`}
                                            className="dc-select dc-input-sm"
                                            value={row.depCondition}
                                            onChange={(event) => {
                                                updateRow(idx, {
                                                    depCondition: event.target
                                                        .value as DependencyCondition,
                                                });
                                            }}
                                        >
                                            <option value="accepted">accepted</option>
                                            <option value="artifact">artifact</option>
                                            <option value="manual">manual</option>
                                            <option value="code">code (P3)</option>
                                        </select>
                                        {row.depCondition === 'artifact' ? (
                                            <input
                                                type="text"
                                                placeholder="artifactType"
                                                aria-label={`Artifact type for ${row.logicalKey}`}
                                                className="dc-input dc-input-sm"
                                                value={row.depArtifactType}
                                                onChange={(event) => {
                                                    updateRow(idx, {
                                                        depArtifactType: event.target.value,
                                                    });
                                                }}
                                            />
                                        ) : null}
                                    </div>
                                </label>
                                <label className="dc-flex-col dc-gap-4">
                                    <span className="dc-dim">writePaths (comma-separated)</span>
                                    <input
                                        type="text"
                                        className="dc-input dc-input-sm"
                                        value={row.writePathsText}
                                        onChange={(event) => {
                                            updateRow(idx, { writePathsText: event.target.value });
                                        }}
                                    />
                                </label>
                                <label className="dc-flex-col dc-gap-4">
                                    <span className="dc-dim">gates · priority</span>
                                    <div className="dc-flex-row dc-gap-6">
                                        <input
                                            type="text"
                                            className="dc-input dc-input-sm"
                                            value={row.gatesText}
                                            onChange={(event) => {
                                                updateRow(idx, { gatesText: event.target.value });
                                            }}
                                        />
                                        <input
                                            type="number"
                                            className="dc-input dc-input-sm"
                                            value={row.priority}
                                            onChange={(event) => {
                                                updateRow(idx, { priority: event.target.value });
                                            }}
                                        />
                                        {rows.length > 1 ? (
                                            <button
                                                type="button"
                                                className="dc-btn-secondary dc-btn-sm"
                                                onClick={() => {
                                                    setRows((prev) =>
                                                        prev.filter((_, i) => i !== idx),
                                                    );
                                                }}
                                            >
                                                [ - ]
                                            </button>
                                        ) : null}
                                    </div>
                                </label>
                            </div>
                        </div>
                    ))}
                    <div>
                        <button
                            type="button"
                            className="dc-btn-secondary dc-btn-sm"
                            onClick={() => {
                                setRows((prev) => [
                                    ...prev,
                                    {
                                        ...DEFAULT_NEW_TASK_ROW,
                                        logicalKey: `task-${String(prev.length + 1)}`,
                                        title: `Task ${String(prev.length + 1)}`,
                                        depTaskId: '',
                                    },
                                ]);
                            }}
                        >
                            [ + add task row ]
                        </button>
                    </div>
                </div>
            )}

            <div className="dc-flex-row dc-gap-8">
                <button
                    type="button"
                    className="dc-btn-secondary"
                    disabled={busy}
                    onClick={() => {
                        void handleValidate();
                    }}
                >
                    [ validate ]
                </button>
                <button
                    type="button"
                    className="dc-btn-primary"
                    disabled={busy || effectiveProjectId.length === 0}
                    onClick={() => {
                        void handleSaveWorkflow();
                    }}
                >
                    [ save workflow ]
                </button>
                <label className="dc-flex-row dc-gap-6">
                    <span className="dc-dim">soft limit:</span>
                    <input
                        type="text"
                        placeholder="optional"
                        className="dc-input dc-input-sm"
                        value={softTokenLimit}
                        onChange={(event) => {
                            setSoftTokenLimit(event.target.value);
                        }}
                    />
                </label>
            </div>

            {validation !== null ? (
                <div className="dc-box dc-flex-col dc-gap-6">
                    <div>
                        validation: <b>{validation.valid ? '[VALID]' : '[INVALID]'}</b>
                        {validation.topoOrder.length > 0
                            ? ` · topo: ${validation.topoOrder.join(' → ')}`
                            : ''}
                    </div>
                    {validation.errors.map((err) => (
                        <div key={`${err.code}-${err.path}`} className="dc-alert-inverse">
                            <b>[{err.code}]</b> {err.path}: {err.message}
                        </div>
                    ))}
                    {validation.warnings.map((warn) => (
                        <div key={`${warn.code}-${warn.path}`} className="dc-accent">
                            [WARN {warn.code}] {warn.path}: {warn.message}
                        </div>
                    ))}
                </div>
            ) : null}

            <div className="dc-dashed-divider dc-flex-col dc-gap-8">
                <div className="dc-dim">── launch run from saved workflow ──</div>
                <div className="dc-col-3">
                    <label className="dc-flex-col dc-gap-4">
                        <span className="dc-dim">workflow</span>
                        <select
                            className="dc-select dc-input-sm"
                            value={effectiveWorkflowId}
                            onChange={(event) => {
                                setSavedWorkflowId(event.target.value);
                            }}
                        >
                            {savedWorkflows.length === 0 ? (
                                <option value="">save a workflow first</option>
                            ) : null}
                            {savedWorkflows.map((wf) => (
                                <option key={wf.id} value={wf.id}>
                                    {wf.name} v{String(wf.version)} ({wf.id})
                                </option>
                            ))}
                        </select>
                    </label>
                    <label className="dc-flex-col dc-gap-4">
                        <span className="dc-dim">goal request</span>
                        <input
                            type="text"
                            className="dc-input dc-input-sm"
                            value={goalRequest}
                            onChange={(event) => {
                                setGoalRequest(event.target.value);
                            }}
                        />
                    </label>
                    <label className="dc-flex-col dc-gap-4">
                        <span className="dc-dim">base ref · profile</span>
                        <div className="dc-flex-row dc-gap-6">
                            <input
                                type="text"
                                className="dc-input dc-input-sm"
                                value={baseRef}
                                onChange={(event) => {
                                    setBaseRef(event.target.value);
                                }}
                            />
                            <select
                                className="dc-select dc-input-sm"
                                value={approvalProfile}
                                onChange={(event) => {
                                    setApprovalProfile(event.target.value as ApprovalProfile);
                                }}
                            >
                                <option value="balanced">balanced</option>
                                <option value="strict">strict</option>
                                <option value="autonomous-readonly">autonomous-readonly</option>
                            </select>
                        </div>
                    </label>
                </div>
                <div>
                    <button
                        type="button"
                        className="dc-btn-primary"
                        disabled={busy || effectiveWorkflowId.length === 0}
                        onClick={() => {
                            void handleStartRun();
                        }}
                    >
                        [ start run ]
                    </button>
                </div>
            </div>

            {statusMessage !== null ? <div className="dc-output">{statusMessage}</div> : null}
            {errorMessage !== null ? (
                <div className="dc-alert-inverse" role="alert">
                    <b>[WORKFLOW ERROR]</b> {errorMessage}
                </div>
            ) : null}
        </section>
    );
}
