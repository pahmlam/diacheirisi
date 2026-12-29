import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import {
    type PlanRevisionView,
    type Project,
    type RunDetailResponse,
    type RunSummary,
    type WorkflowTemplateView,
} from '../lib/types';
import {
    buildHealthFixture,
    buildRuntimeFixture,
    extractRequestUrl,
    jsonResponse,
    renderWithProviders,
} from '../TestUtils';
import { PlanEditorPage } from './PlanEditorPage';

const TRUSTED_PROJECT: Project = {
    id: 'proj_01',
    repoIdentity: 'repo_01',
    canonicalRoot: '/tmp/auth-service',
    name: 'auth-service',
    trustStatus: 'trusted',
    executionTrust: 'none',
    approvalProfile: 'balanced',
    defaultBaseRef: 'main',
    revision: 1,
    createdAt: '2026-12-23T09:00:00Z',
    updatedAt: '2026-12-23T09:00:00Z',
};

const DRAFT_RUN_SUMMARY: RunSummary = {
    id: 'run_plan_01',
    projectId: 'proj_01',
    goalId: 'goal_01',
    definitionId: null,
    definitionVersion: null,
    goalRequest: 'Add login, registration and refresh token to auth-service.',
    goalRevision: 1,
    currentPlanHash: null,
    replanCount: 0,
    status: 'AWAITING_PLAN_APPROVAL',
    baseRef: 'main',
    baseSha: 'a4f9e2100000',
    targetRef: 'diacheirisi/run-auth-01/integration',
    approvalProfile: 'balanced',
    version: 1,
    blockingReasons: [],
    tasksTotal: 0,
    tasksCompleted: 0,
    tasksSummary: '0/0',
    tokensConsumed: '0',
    softTokenLimit: null,
    ageMs: 1000,
    createdAt: '2026-12-23T09:00:00Z',
    updatedAt: '2026-12-23T09:00:00Z',
};

const BUILTIN_TEMPLATE: WorkflowTemplateView = {
    id: 'tmpl_feature',
    name: 'Feature',
    category: 'feature',
    version: 1,
    description: 'Analyze -> contract -> parallel implement -> integrate -> test/review -> accept',
    definitionHash: 'sha256:tmpl1',
    isBuiltin: true,
    createdBy: 'system',
    createdAt: '2026-12-23T08:00:00Z',
    updatedAt: '2026-12-23T08:00:00Z',
    definition: {
        schemaVersion: 1,
        name: 'Feature',
        version: 1,
        description: 'Feature template',
        policy: {
            maxActiveTasks: 3,
            approvalProfile: 'balanced',
            integrationStrategy: 'cherry_pick',
            allowScopeOverlapOverride: false,
            softTokenLimit: null,
            interruptOnBudgetExceeded: false,
            failureMode: 'continue_independent',
        },
        tasks: [],
    },
};

function makeRevision(overrides: Partial<PlanRevisionView> = {}): PlanRevisionView {
    return {
        id: 'prev_01',
        runId: 'run_plan_01',
        revision: 1,
        source: 'planner',
        planHash: 'sha256:1a2b3c4d5e6f',
        diff: null,
        answers: {},
        plannerThreadId: 'thr_plan_01',
        repairTurnsUsed: 0,
        approvedBy: null,
        approvedAt: null,
        createdAt: '2026-12-23T09:01:00Z',
        validation: {
            valid: true,
            errors: [],
            warnings: [],
            topoOrder: ['analyze', 'database', 'backend'],
            layers: { analyze: 0, database: 1, backend: 2 },
            definitionHash: 'sha256:1a2b3c4d5e6f',
        },
        definition: {
            schemaVersion: 1,
            name: 'auth-plan',
            version: 1,
            description: '',
            policy: {
                maxActiveTasks: 2,
                approvalProfile: 'balanced',
                integrationStrategy: 'cherry_pick',
                allowScopeOverlapOverride: false,
                softTokenLimit: '600000',
                interruptOnBudgetExceeded: false,
                failureMode: 'continue_independent',
            },
            tasks: [
                {
                    logicalKey: 'analyze',
                    title: 'Analyze auth',
                    type: 'analysis',
                    objective: 'Inspect repo',
                    agentProfileId: 'planner',
                    dependsOn: [],
                    scope: {
                        readPaths: ['**'],
                        writePaths: [],
                        deniedPaths: ['.git/**', '.env*'],
                        workspaceMode: 'read-only',
                        enforcement: 'verify-and-gate',
                    },
                    acceptanceCriteria: [],
                    expectedArtifacts: [],
                    gates: ['schema'],
                    priority: 90,
                    budget: {
                        maxAttempts: 1,
                        maxTurnsPerAttempt: 3,
                        maxWallTimeSeconds: 900,
                        softTokenLimit: null,
                    },
                    nativeDelegation: { allowed: false, maxDepth: 0, maxConcurrentThreads: 2 },
                    optional: false,
                },
                {
                    logicalKey: 'database',
                    title: 'Database migration',
                    type: 'implementation',
                    objective: 'Add auth tables',
                    agentProfileId: 'db-worker',
                    dependsOn: [{ taskId: 'analyze', condition: 'accepted', optional: false }],
                    scope: {
                        readPaths: ['**'],
                        writePaths: ['db/migrations/**'],
                        deniedPaths: ['.git/**', '.env*'],
                        workspaceMode: 'isolated-write',
                        enforcement: 'verify-and-gate',
                    },
                    acceptanceCriteria: [],
                    expectedArtifacts: [],
                    gates: ['scope', 'build'],
                    priority: 80,
                    budget: {
                        maxAttempts: 3,
                        maxTurnsPerAttempt: 5,
                        maxWallTimeSeconds: 1800,
                        softTokenLimit: null,
                    },
                    nativeDelegation: { allowed: false, maxDepth: 0, maxConcurrentThreads: 2 },
                    optional: false,
                },
                {
                    logicalKey: 'backend',
                    title: 'Backend API',
                    type: 'implementation',
                    objective: 'Add auth endpoints',
                    agentProfileId: 'be-worker',
                    dependsOn: [{ taskId: 'analyze', condition: 'accepted', optional: false }],
                    scope: {
                        readPaths: ['**'],
                        writePaths: ['src/backend/auth/**'],
                        deniedPaths: ['.git/**', '.env*'],
                        workspaceMode: 'isolated-write',
                        enforcement: 'verify-and-gate',
                    },
                    acceptanceCriteria: [],
                    expectedArtifacts: [],
                    gates: ['scope', 'tests', 'contract'],
                    priority: 70,
                    budget: {
                        maxAttempts: 3,
                        maxTurnsPerAttempt: 5,
                        maxWallTimeSeconds: 1800,
                        softTokenLimit: '80000',
                    },
                    nativeDelegation: { allowed: false, maxDepth: 0, maxConcurrentThreads: 2 },
                    optional: false,
                },
            ],
        },
        proposal: {
            schemaVersion: 1,
            templateUsed: 'feature',
            assumptions: [{ id: 'A1', text: 'passwords hashed with bcrypt' }],
            questions: [
                {
                    id: 'Q1',
                    question: 'token TTL?',
                    defaultAnswer: '15m / 7d',
                    blocking: false,
                    answer: null,
                },
            ],
            workflow: {
                schemaVersion: 1,
                name: 'auth-plan',
                version: 1,
                description: '',
                policy: {
                    maxActiveTasks: 2,
                    approvalProfile: 'balanced',
                    integrationStrategy: 'cherry_pick',
                    allowScopeOverlapOverride: false,
                    softTokenLimit: '600000',
                    interruptOnBudgetExceeded: false,
                    failureMode: 'continue_independent',
                },
                tasks: [],
            },
            gateMapping: [],
            risks: [],
            estimates: {
                label: 'ESTIMATE_NOT_A_PROMISE',
                maxParallelWriters: 2,
                totalAttemptsBudget: 7,
                totalTurnsBudget: 13,
                softTokenBudget: '600000',
                estimatedDurationMinutes: 25,
            },
        },
        ...overrides,
    };
}

describe('PlanEditorPage', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('supports draft goal creation, planner revision with inline question answers + diff markers, invalid approval gating, and plan approval', async () => {
        const rev1Invalid = makeRevision({
            revision: 1,
            planHash: 'sha256:111111aaaaaa',
            validation: {
                valid: false,
                errors: [
                    {
                        code: 'SCOPE_VIOLATES_DENIED_PATHS',
                        severity: 'error',
                        path: 'tasks[2].scope.writePaths',
                        message: 'Denied path overlap',
                        taskKey: 'backend',
                    },
                ],
                warnings: [],
                topoOrder: [],
                layers: {},
                definitionHash: 'sha256:111111aaaaaa',
            },
        });

        const rev2ValidBase = makeRevision({
            id: 'prev_02',
            revision: 2,
            planHash: 'sha256:9f3c1a222222',
            answers: { Q1: '30m / 14d' },
            diff: {
                baseRevision: 1,
                targetRevision: 2,
                addedTasks: ['tests'],
                removedTasks: [],
                modifiedTasks: ['backend'],
                policyChanged: false,
                changeKind: 'scope_or_gate_change',
                taskChanges: [
                    {
                        logicalKey: 'analyze',
                        changeType: 'unchanged',
                        addedDependencies: [],
                        removedDependencies: [],
                        scopeChanged: false,
                        gatesChanged: false,
                        objectiveChanged: false,
                        budgetChanged: false,
                        priorityChanged: false,
                        summary: 'unchanged',
                    },
                    {
                        logicalKey: 'database',
                        changeType: 'unchanged',
                        addedDependencies: [],
                        removedDependencies: [],
                        scopeChanged: false,
                        gatesChanged: false,
                        objectiveChanged: false,
                        budgetChanged: false,
                        priorityChanged: false,
                        summary: 'unchanged',
                    },
                    {
                        logicalKey: 'backend',
                        changeType: 'modified',
                        addedDependencies: ['database'],
                        removedDependencies: [],
                        scopeChanged: false,
                        gatesChanged: false,
                        objectiveChanged: false,
                        budgetChanged: false,
                        priorityChanged: false,
                        summary: '+deps(database)',
                    },
                    {
                        logicalKey: 'tests',
                        changeType: 'added',
                        addedDependencies: ['backend'],
                        removedDependencies: [],
                        scopeChanged: false,
                        gatesChanged: false,
                        objectiveChanged: false,
                        budgetChanged: false,
                        priorityChanged: false,
                        summary: 'added task tests',
                    },
                ],
            },
        });
        const baseTasks = rev2ValidBase.definition.tasks;
        const analyzeTask = baseTasks[0];
        const databaseTask = baseTasks[1];
        const backendTask = baseTasks[2];
        if (analyzeTask === undefined || databaseTask === undefined || backendTask === undefined) {
            throw new Error('Expected 3 base tasks in rev2ValidBase');
        }
        const rev2Valid: PlanRevisionView = {
            ...rev2ValidBase,
            definition: {
                ...rev2ValidBase.definition,
                tasks: [
                    analyzeTask,
                    databaseTask,
                    {
                        ...backendTask,
                        dependsOn: [
                            { taskId: 'analyze', condition: 'accepted', optional: false },
                            { taskId: 'database', condition: 'code', optional: false },
                        ],
                    },
                    {
                        logicalKey: 'tests',
                        title: 'E2E auth tests',
                        type: 'testing',
                        objective: 'Run auth E2E',
                        agentProfileId: 'tester',
                        dependsOn: [{ taskId: 'backend', condition: 'accepted', optional: false }],
                        scope: {
                            readPaths: ['**'],
                            writePaths: ['tests/e2e/auth/**'],
                            deniedPaths: ['.git/**', '.env*'],
                            workspaceMode: 'isolated-write',
                            enforcement: 'verify-and-gate',
                        },
                        acceptanceCriteria: [],
                        expectedArtifacts: [],
                        gates: ['tests'],
                        priority: 50,
                        budget: {
                            maxAttempts: 2,
                            maxTurnsPerAttempt: 4,
                            maxWallTimeSeconds: 1200,
                            softTokenLimit: null,
                        },
                        nativeDelegation: { allowed: false, maxDepth: 0, maxConcurrentThreads: 2 },
                        optional: false,
                    },
                ],
            },
        };

        let runExists = false;
        let revisions: PlanRevisionView[] = [];
        const draftCalls: string[] = [];
        const generateCalls: string[] = [];
        const reviseCalls: string[] = [];
        const approveCalls: string[] = [];
        const importCalls: string[] = [];
        const exportCalls: string[] = [];

        const runDetail: RunDetailResponse = {
            run: DRAFT_RUN_SUMMARY,
            tasks: [],
            edges: [],
            budgetSummary: [],
            candidate: null,
            snapshots: [],
            replanProposals: [],
            messages: [],
        };

        vi.stubGlobal(
            'fetch',
            vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
                const url = extractRequestUrl(input);
                if (url === '/api/v1/health') {
                    return Promise.resolve(jsonResponse(buildHealthFixture()));
                }
                if (url === '/api/v1/runtime') {
                    return Promise.resolve(jsonResponse(buildRuntimeFixture()));
                }
                if (url === '/api/v1/projects') {
                    return Promise.resolve(jsonResponse({ projects: [TRUSTED_PROJECT] }));
                }
                if (url === '/api/v1/templates' && init?.method === 'POST') {
                    importCalls.push(typeof init.body === 'string' ? init.body : '');
                    return Promise.resolve(
                        jsonResponse(
                            {
                                template: {
                                    ...BUILTIN_TEMPLATE,
                                    id: 'tmpl_custom',
                                    name: 'custom-tpl',
                                    isBuiltin: false,
                                },
                            },
                            201,
                        ),
                    );
                }
                if (url.startsWith('/api/v1/templates/tmpl_feature/export')) {
                    exportCalls.push(url);
                    return Promise.resolve(
                        jsonResponse({
                            templateId: 'tmpl_feature',
                            name: 'Feature',
                            version: 1,
                            format: 'yaml',
                            content: 'schemaVersion: 1\nname: Feature\n',
                        }),
                    );
                }
                if (url.startsWith('/api/v1/templates')) {
                    return Promise.resolve(jsonResponse({ templates: [BUILTIN_TEMPLATE] }));
                }
                if (url === '/api/v1/runs/draft' && init?.method === 'POST') {
                    draftCalls.push(typeof init.body === 'string' ? init.body : '');
                    runExists = true;
                    return Promise.resolve(jsonResponse(runDetail, 201));
                }
                if (url === '/api/v1/runs/run_plan_01/plan/generate' && init?.method === 'POST') {
                    generateCalls.push(typeof init.body === 'string' ? init.body : '');
                    revisions = [rev1Invalid];
                    return Promise.resolve(
                        jsonResponse({ revision: rev1Invalid, run: DRAFT_RUN_SUMMARY }),
                    );
                }
                if (url === '/api/v1/runs/run_plan_01/plan/revise' && init?.method === 'POST') {
                    reviseCalls.push(typeof init.body === 'string' ? init.body : '');
                    revisions = [rev1Invalid, rev2Valid];
                    return Promise.resolve(
                        jsonResponse({ revision: rev2Valid, run: DRAFT_RUN_SUMMARY }),
                    );
                }
                if (url === '/api/v1/runs/run_plan_01/approve-plan' && init?.method === 'POST') {
                    approveCalls.push(typeof init.body === 'string' ? init.body : '');
                    return Promise.resolve(
                        jsonResponse({
                            ...runDetail,
                            run: { ...DRAFT_RUN_SUMMARY, status: 'RUNNING' },
                        }),
                    );
                }
                if (url === '/api/v1/runs/run_plan_01/plan/revisions') {
                    return Promise.resolve(jsonResponse({ revisions }));
                }
                if (url === '/api/v1/runs/run_plan_01') {
                    return Promise.resolve(jsonResponse(runDetail));
                }
                if (url === '/api/v1/runs') {
                    return Promise.resolve(
                        jsonResponse({ runs: runExists ? [DRAFT_RUN_SUMMARY] : [] }),
                    );
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                if (url.startsWith('/api/v1/events')) {
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 10, nextCursor: null, events: [] }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<PlanEditorPage />, '/plan');

        // 1. Draft goal launcher creates draft run and invokes planner rev 1 (invalid).
        fireEvent.change(
            await screen.findByPlaceholderText(
                'Describe the goal verbatim for the read-only Codex planner...',
            ),
            { target: { value: 'Add login, registration and refresh token to auth-service.' } },
        );
        fireEvent.click(screen.getByRole('button', { name: '[ create draft & generate plan ]' }));

        await waitFor(() => {
            expect(draftCalls).toHaveLength(1);
            expect(generateCalls).toHaveLength(1);
        });

        // 2. Verbatim goal, assumptions/questions, validation failure & disabled approve button.
        expect(
            await screen.findByText(/"Add login, registration and refresh token to auth-service."/),
        ).toBeInTheDocument();
        expect(screen.getByText('A1 passwords hashed with bcrypt')).toBeInTheDocument();
        expect(screen.getByText(/\(planner default: 15m \/ 7d\)/)).toBeInTheDocument();
        expect(screen.getByText(/80,000/)).toBeInTheDocument();

        const approveRev1Btn = screen.getByRole('button', {
            name: '[ approve rev 1 · 111111 ]',
        });
        expect(approveRev1Btn).toBeDisabled();
        expect(screen.getByText('disabled: rev 1 has validation errors')).toBeInTheDocument();

        // 3. Answer Q1 inline and click [ ask planner to revise ] -> rev 2 with diff markers.
        fireEvent.change(screen.getByLabelText('Answer for Q1'), {
            target: { value: '30m / 14d' },
        });
        fireEvent.click(screen.getByRole('button', { name: '[ ask planner to revise ]' }));

        await waitFor(() => {
            expect(reviseCalls).toHaveLength(1);
        });
        expect(JSON.parse(reviseCalls[0] ?? '{}')).toMatchObject({
            answers: { Q1: '30m / 14d' },
        });

        expect(await screen.findByText('+ database [code]')).toBeInTheDocument();
        expect(screen.getByText(/→ ready for approval · hash 9f3c1a/)).toBeInTheDocument();

        // 4. Approve valid rev 2 with expectedRevision & expectedHash.
        const approveRev2Btn = screen.getByRole('button', {
            name: '[ approve rev 2 · 9f3c1a ]',
        });
        expect(approveRev2Btn).toBeEnabled();
        fireEvent.click(approveRev2Btn);

        await waitFor(() => {
            expect(approveCalls).toHaveLength(1);
        });
        expect(JSON.parse(approveCalls[0] ?? '{}')).toMatchObject({
            expectedRevision: 2,
            expectedHash: 'sha256:9f3c1a222222',
        });

        // 5. Open templates drawer and exercise export & import.
        fireEvent.click(screen.getByRole('button', { name: '[ templates ]' }));
        fireEvent.click(await screen.findByRole('button', { name: '[ export yaml ]' }));
        await waitFor(() => {
            expect(exportCalls).toHaveLength(1);
        });
        expect(await screen.findByText(/schemaVersion: 1/)).toBeInTheDocument();

        fireEvent.change(screen.getByPlaceholderText('e.g. custom-service'), {
            target: { value: 'custom-tpl' },
        });
        fireEvent.change(screen.getByLabelText('Template YAML or JSON content'), {
            target: { value: 'schemaVersion: 1\nname: custom-tpl\ntasks: []' },
        });
        fireEvent.click(screen.getByRole('button', { name: '[ import template ]' }));
        await waitFor(() => {
            expect(importCalls).toHaveLength(1);
        });
    });

    it('classifies DAG/scope/denied errors accurately and derives gate executor from capabilities and project trust', async () => {
        const revWithPolicyAndDagErrors = makeRevision({
            revision: 1,
            planHash: 'sha256:abcdef123456',
            validation: {
                valid: false,
                errors: [
                    {
                        code: 'SELF_DEPENDENCY',
                        severity: 'error',
                        path: 'tasks[0].dependsOn',
                        message: 'Task depends on itself',
                        taskKey: 'analyze',
                    },
                    {
                        code: 'POLICY_DENIED_WRITE_TASK',
                        severity: 'error',
                        path: 'tasks[1].scope',
                        message: 'Autonomous readonly disallows writes',
                        taskKey: 'database',
                    },
                ],
                warnings: [],
                topoOrder: [],
                layers: {},
                definitionHash: 'sha256:abcdef123456',
            },
        });

        const runDetail: RunDetailResponse = {
            run: DRAFT_RUN_SUMMARY,
            tasks: [],
            edges: [],
            budgetSummary: [],
            candidate: null,
            snapshots: [],
            replanProposals: [],
            messages: [],
        };

        vi.stubGlobal(
            'fetch',
            vi.fn((input: RequestInfo | URL) => {
                const url = extractRequestUrl(input);
                if (url === '/api/v1/health') {
                    return Promise.resolve(jsonResponse(buildHealthFixture()));
                }
                if (url === '/api/v1/runtime') {
                    return Promise.resolve(jsonResponse(buildRuntimeFixture()));
                }
                if (url === '/api/v1/projects') {
                    return Promise.resolve(jsonResponse({ projects: [TRUSTED_PROJECT] }));
                }
                if (url.startsWith('/api/v1/templates')) {
                    return Promise.resolve(jsonResponse({ templates: [BUILTIN_TEMPLATE] }));
                }
                if (url === '/api/v1/runs') {
                    return Promise.resolve(jsonResponse({ runs: [DRAFT_RUN_SUMMARY] }));
                }
                if (url === '/api/v1/runs/run_plan_01') {
                    return Promise.resolve(jsonResponse(runDetail));
                }
                if (url === '/api/v1/runs/run_plan_01/plan/revisions') {
                    return Promise.resolve(
                        jsonResponse({ revisions: [revWithPolicyAndDagErrors] }),
                    );
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                if (url.startsWith('/api/v1/events')) {
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 10, nextCursor: null, events: [] }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<PlanEditorPage />, '/plan?runId=run_plan_01');

        expect(await screen.findByText(/✕ dag\s+invalid graph/)).toBeInTheDocument();
        expect(screen.getByText(/✕ write scopes\s+scope policy violation/)).toBeInTheDocument();
        expect(screen.getByText(/✓ denied paths/)).toBeInTheDocument();
        expect(screen.getByText('manual (no sandbox)')).toBeInTheDocument();
    });
});
