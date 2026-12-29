import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import {
    type Project,
    type RunDetailResponse,
    type RunSummary,
    type WorkflowDefinitionRecord,
} from '../lib/types';
import {
    buildHealthFixture,
    buildRuntimeFixture,
    extractRequestUrl,
    jsonResponse,
    renderWithProviders,
} from '../TestUtils';
import { RunControlRoomPage } from './RunControlRoomPage';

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
    createdAt: '2026-12-22T09:00:00Z',
    updatedAt: '2026-12-22T09:00:00Z',
};

const RUN_SUMMARY: RunSummary = {
    id: 'run_01',
    projectId: 'proj_01',
    goalId: 'goal_01',
    definitionId: 'wdef_01',
    definitionVersion: 2,
    goalRequest: 'Implement auth workflow',
    goalRevision: 1,
    replanCount: 0,
    status: 'RUNNING',
    baseRef: 'main',
    baseSha: 'a4f9e2100000',
    targetRef: 'main',
    approvalProfile: 'balanced',
    version: 1,
    blockingReasons: ['APPROVAL_PENDING'],
    tasksTotal: 2,
    tasksCompleted: 1,
    tasksSummary: '1/2',
    tokensConsumed: '118420',
    softTokenLimit: '80000',
    ageMs: 840000,
    createdAt: '2026-12-22T09:00:00Z',
    updatedAt: '2026-12-22T09:14:00Z',
};

const RUN_DETAIL_FIXTURE: RunDetailResponse = {
    run: RUN_SUMMARY,
    tasks: [
        {
            id: 'task_contract',
            runId: 'run_01',
            runStatus: 'RUNNING',
            revision: 1,
            version: 2,
            logicalKey: 'contract',
            title: 'API contract',
            type: 'contract',
            objective: 'Define auth API schema',
            status: 'COMPLETED',
            blockingReasons: [],
            activeAttemptId: null,
            priority: 70,
            scope: {
                readPaths: ['**'],
                writePaths: ['docs/**'],
                deniedPaths: ['.git/**', '.env*'],
                workspaceMode: 'isolated-write',
                enforcement: 'verify-and-gate',
            },
            budget: {
                maxAttempts: 3,
                maxTurnsPerAttempt: 5,
                maxWallTimeSeconds: 1800,
                softTokenLimit: '80000',
            },
            gates: ['scope'],
            dependsOn: [],
            activeAttempt: null,
            activeLease: null,
            gateRuns: [
                {
                    id: 'grun_01',
                    projectId: 'proj_01',
                    runId: 'run_01',
                    taskId: 'task_contract',
                    attemptId: null,
                    candidateId: null,
                    gateDefinitionId: null,
                    gateId: 'scope',
                    gateVersion: 1,
                    gateType: 'scope',
                    executor: 'diacheirisi',
                    candidateSha: 'a4f9e2100000',
                    baseSha: 'a4f9e2100000',
                    configHash: 'cfg_1',
                    result: 'PASS',
                    exitCode: 0,
                    evidenceArtifactId: null,
                    findings: [],
                    reason: 'all files in scope',
                    stale: false,
                    staleReason: null,
                    waivedBy: null,
                    waiveReason: null,
                    durationMs: 120,
                    createdAt: '2026-12-22T09:05:00Z',
                    completedAt: '2026-12-22T09:05:01Z',
                },
            ],
            tokensConsumed: '12400',
            attemptsUsed: 1,
            createdAt: '2026-12-22T09:00:00Z',
            updatedAt: '2026-12-22T09:05:01Z',
        },
        {
            id: 'task_backend',
            runId: 'run_01',
            runStatus: 'RUNNING',
            revision: 1,
            version: 1,
            logicalKey: 'backend',
            title: 'Backend auth API',
            type: 'implementation',
            objective: 'Implement login and refresh endpoints',
            status: 'RUNNING',
            blockingReasons: ['APPROVAL_PENDING'],
            activeAttemptId: 'att_02',
            priority: 60,
            scope: {
                readPaths: ['**'],
                writePaths: ['src/backend/**'],
                deniedPaths: ['.git/**', '.env*'],
                workspaceMode: 'isolated-write',
                enforcement: 'verify-and-gate',
            },
            budget: {
                maxAttempts: 3,
                maxTurnsPerAttempt: 5,
                maxWallTimeSeconds: 1800,
                softTokenLimit: '80000',
            },
            gates: ['scope', 'tests'],
            dependsOn: [
                {
                    id: 'tdep_01',
                    taskId: 'task_backend',
                    predecessorId: 'task_contract',
                    condition: 'artifact',
                    requiredArtifactType: 'openapi-spec',
                    optional: false,
                    fallbackRef: null,
                    satisfied: true,
                    manualSatisfied: false,
                    manualSatisfiedBy: null,
                    manualSatisfiedAt: null,
                },
            ],
            activeAttempt: {
                id: 'att_02',
                taskId: 'task_backend',
                agentId: 'agt_backend',
                attemptNo: 1,
                state: 'ACTIVE',
                leaseGeneration: 4,
                workspaceId: 'ws_backend',
                baseSha: '7c02d1800000',
                threadId: 'thr_02',
                activeTurnId: 'trn_03',
                activeTurnStatus: 'IN_PROGRESS',
                failureCode: null,
                createdAt: '2026-12-22T09:06:00Z',
                updatedAt: '2026-12-22T09:10:00Z',
            },
            activeLease: {
                id: 'lease_04',
                resourceType: 'attempt',
                resourceKey: 'task_backend',
                ownerId: 'att_02',
                generation: 4,
                ttlSeconds: 60,
                expiresAt: '2026-12-22T09:15:00Z',
                renewedAt: '2026-12-22T09:14:00Z',
                state: 'ACTIVE',
            },
            gateRuns: [
                {
                    id: 'grun_02',
                    projectId: 'proj_01',
                    runId: 'run_01',
                    taskId: 'task_backend',
                    attemptId: 'att_02',
                    candidateId: null,
                    gateDefinitionId: null,
                    gateId: 'tests',
                    gateVersion: 1,
                    gateType: 'tests',
                    executor: 'runtime-sandboxed',
                    candidateSha: '7c02d1800000',
                    baseSha: 'a4f9e2100000',
                    configHash: 'cfg_2',
                    result: 'ERROR',
                    exitCode: null,
                    evidenceArtifactId: null,
                    findings: [],
                    reason: 'sandbox unavailable',
                    stale: false,
                    staleReason: null,
                    waivedBy: null,
                    waiveReason: null,
                    durationMs: null,
                    createdAt: '2026-12-22T09:10:00Z',
                    completedAt: null,
                },
            ],
            tokensConsumed: '118420',
            attemptsUsed: 1,
            createdAt: '2026-12-22T09:00:00Z',
            updatedAt: '2026-12-22T09:14:00Z',
        },
    ],
    edges: [
        {
            id: 'tdep_01',
            taskId: 'task_backend',
            predecessorId: 'task_contract',
            condition: 'artifact',
            requiredArtifactType: 'openapi-spec',
            optional: false,
            fallbackRef: null,
            satisfied: true,
            manualSatisfied: false,
            manualSatisfiedBy: null,
            manualSatisfiedAt: null,
        },
    ],
    budgetSummary: [],
    candidate: null,
    snapshots: [],
    replanProposals: [],
    messages: [],
};

const WORKFLOW_RECORD: WorkflowDefinitionRecord = {
    id: 'wdef_01',
    projectId: 'proj_01',
    name: 'feature-workflow',
    version: 1,
    schemaVersion: 1,
    hash: 'hash_01',
    definition: {
        schemaVersion: 1,
        name: 'feature-workflow',
        version: 1,
        description: '',
        policy: {
            maxActiveTasks: 3,
            approvalProfile: null,
            integrationStrategy: 'cherry_pick',
            allowScopeOverlapOverride: false,
            softTokenLimit: null,
            interruptOnBudgetExceeded: false,
            failureMode: 'continue_independent',
        },
        tasks: [],
    },
    createdBy: 'local-operator',
    createdAt: '2026-12-22T09:00:00Z',
    updatedAt: '2026-12-22T09:00:00Z',
};

describe('RunControlRoomPage', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('supports graph/list toggle, j/k selection without mutations, AC-12 path reservation distinction, AC-29 soft limit overshoot, and WorkflowEditorPanel validate/save/start', async () => {
        const validateCalls: string[] = [];
        const createWorkflowCalls: string[] = [];
        const createRunCalls: string[] = [];
        const taskActionCalls: string[] = [];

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
                if (url === '/api/v1/workflows' && init?.method === 'POST') {
                    createWorkflowCalls.push(typeof init.body === 'string' ? init.body : '');
                    return Promise.resolve(jsonResponse({ workflow: WORKFLOW_RECORD }, 201));
                }
                if (url === '/api/v1/workflows') {
                    return Promise.resolve(jsonResponse({ workflows: [WORKFLOW_RECORD] }));
                }
                if (url.startsWith('/api/v1/workflows/validate') && init?.method === 'POST') {
                    validateCalls.push(typeof init.body === 'string' ? init.body : '');
                    return Promise.resolve(
                        jsonResponse({
                            valid: false,
                            errors: [
                                {
                                    code: 'UNSUPPORTED_CODE_DEPENDENCY',
                                    severity: 'error',
                                    path: 'tasks[1].dependsOn[0].condition',
                                    message: "Dependency condition 'code' is supported from P3",
                                    taskKey: 'impl',
                                },
                            ],
                            warnings: [],
                            topoOrder: [],
                            layers: {},
                            definitionHash: 'abc',
                        }),
                    );
                }
                if (url === '/api/v1/runs' && init?.method === 'POST') {
                    createRunCalls.push(typeof init.body === 'string' ? init.body : '');
                    return Promise.resolve(jsonResponse(RUN_DETAIL_FIXTURE, 201));
                }
                if (url === '/api/v1/runs') {
                    return Promise.resolve(jsonResponse({ runs: [RUN_SUMMARY] }));
                }
                if (url === '/api/v1/runs/run_01') {
                    return Promise.resolve(jsonResponse(RUN_DETAIL_FIXTURE));
                }
                if (url.startsWith('/api/v1/gates')) {
                    return Promise.resolve(
                        jsonResponse({
                            gateDefinitions: [],
                            gateRuns: RUN_DETAIL_FIXTURE.tasks[1]?.gateRuns ?? [],
                        }),
                    );
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                if (url.startsWith('/api/v1/events')) {
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 120, nextCursor: null, events: [] }),
                    );
                }
                if (url.includes('/actions') && init?.method === 'POST') {
                    taskActionCalls.push(url);
                    return Promise.resolve(jsonResponse({}, 200));
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        const { container } = renderWithProviders(<RunControlRoomPage />, '/runs');

        // Default graph mode shows first task selected in inspector and visible React Flow nodes.
        expect(await screen.findByText('── selected: contract ──')).toBeInTheDocument();
        await waitFor(() => {
            const rfNodes = container.querySelectorAll('.react-flow__node');
            expect(rfNodes.length).toBe(2);
            for (const rfNode of rfNodes) {
                expect((rfNode as HTMLElement).style.visibility).not.toBe('hidden');
            }
        });

        // Toggle to list mode and move selection to backend with 'j'.
        fireEvent.click(screen.getByRole('button', { name: 'list' }));
        expect(screen.getByText('keys: j/k or ↑/↓ to move')).toBeInTheDocument();

        fireEvent.keyDown(window, { key: 'j' });
        expect(await screen.findByText('── selected: backend ──')).toBeInTheDocument();
        expect(taskActionCalls).toHaveLength(0);

        // AC-12: path reservation vs sandbox explicit distinction.
        expect(
            screen.getByText(/path reservation \(scheduler guard — not an OS sandbox\)/),
        ).toBeInTheDocument();
        expect(screen.getByText(/sandbox: isolated-write \(verify-and-gate\)/)).toBeInTheDocument();

        // AC-29: actual overshoot with "soft" label.
        expect(screen.getByText(/118,420 \/ 80,000 soft/)).toBeInTheDocument();

        // Bottom gates tab exposes manual evidence + review link.
        fireEvent.click(screen.getByRole('button', { name: 'gates' }));
        expect(
            await screen.findByRole('button', { name: '[ manual evidence ]' }),
        ).toBeInTheDocument();
        expect(
            screen.getByRole('link', { name: '[ open review & acceptance → ]' }),
        ).toBeInTheDocument();

        // Open WorkflowEditorPanel, validate, save, and start run.
        const editorToggles = screen.getAllByRole('button', { name: '[ + new workflow / run ]' });
        const editorToggle = editorToggles[0];
        if (editorToggle === undefined) {
            throw new Error('Expected workflow editor toggle button');
        }
        fireEvent.click(editorToggle);
        expect(screen.getByLabelText('Workflow editor')).toBeInTheDocument();

        fireEvent.click(screen.getByRole('button', { name: '[ validate ]' }));
        expect(await screen.findByText(/\[UNSUPPORTED_CODE_DEPENDENCY\]/)).toBeInTheDocument();
        expect(validateCalls).toHaveLength(1);

        fireEvent.click(screen.getByRole('button', { name: '[ save workflow ]' }));
        await waitFor(() => {
            expect(createWorkflowCalls).toHaveLength(1);
        });

        fireEvent.click(screen.getByRole('button', { name: '[ start run ]' }));
        await waitFor(() => {
            expect(createRunCalls).toHaveLength(1);
        });
    });

    it('renders P3 snapshot nodes, STALE resolution banner/inspector, replan approval, handoff modal, and messages tab', async () => {
        const staleResolveCalls: string[] = [];
        const approveReplanCalls: string[] = [];
        const handoffCalls: string[] = [];
        const messageCalls: string[] = [];

        const contractTask = RUN_DETAIL_FIXTURE.tasks[0];
        const backendTask = RUN_DETAIL_FIXTURE.tasks[1];
        const firstEdge = RUN_DETAIL_FIXTURE.edges[0];
        if (contractTask === undefined || backendTask === undefined || firstEdge === undefined) {
            throw new Error('Expected contractTask, backendTask, and firstEdge fixtures');
        }

        const p3Detail: RunDetailResponse = {
            ...RUN_DETAIL_FIXTURE,
            tasks: [
                contractTask,
                {
                    ...backendTask,
                    status: 'STALE',
                    blockingReasons: ['SNAPSHOT_PENDING'],
                    staleReason: 'upstream database changed',
                    staleSourceRef: 'task_contract@rev2',
                    affectedAttemptId: 'att_02',
                },
            ],
            edges: [
                {
                    ...firstEdge,
                    condition: 'code',
                    satisfied: true,
                },
            ],
            snapshots: [
                {
                    id: 'snap_00_failed',
                    runId: 'run_01',
                    projectId: 'proj_01',
                    upstreamSetHash: 'sha256:snap0',
                    upstreamTaskIds: ['task_contract'],
                    upstreamCandidateShas: { task_contract: 'deadbeef0000' },
                    branchRef: 'diacheirisi/run_01/snap-0',
                    baseSha: 'a4f9e2100000',
                    snapshotSha: 'deadbeef0000',
                    workspaceId: 'ws_snap_00',
                    state: 'FAILED',
                    gateSummary: {},
                    conflictDetails: [],
                    staleReason: null,
                    version: 1,
                    createdAt: '2026-12-23T09:05:00Z',
                    updatedAt: '2026-12-23T09:06:00Z',
                },
                {
                    id: 'snap_01',
                    runId: 'run_01',
                    projectId: 'proj_01',
                    upstreamSetHash: 'sha256:snap1',
                    upstreamTaskIds: ['task_contract'],
                    upstreamCandidateShas: { task_contract: '7c02d1800000' },
                    branchRef: 'diacheirisi/run_01/snap-1',
                    baseSha: 'a4f9e2100000',
                    snapshotSha: '7c02d1800000',
                    workspaceId: 'ws_snap_01',
                    state: 'READY',
                    gateSummary: {},
                    conflictDetails: [],
                    staleReason: null,
                    version: 1,
                    createdAt: '2026-12-23T09:10:00Z',
                    updatedAt: '2026-12-23T09:11:00Z',
                },
            ],
            replanProposals: [
                {
                    id: 'rprop_01',
                    runId: 'run_01',
                    basePlanRevision: 1,
                    proposedRevisionId: 'prev_02',
                    triggerType: 'contract_changed',
                    triggerRef: 'msg_01',
                    reason: 'API schema added refresh endpoint',
                    changeKind: 'scope_or_gate_change',
                    requiresApproval: true,
                    status: 'PENDING',
                    diff: {
                        baseRevision: 1,
                        targetRevision: 2,
                        addedTasks: ['e2e'],
                        removedTasks: [],
                        modifiedTasks: ['backend'],
                        taskChanges: [],
                        policyChanged: false,
                        changeKind: 'scope_or_gate_change',
                    },
                    decidedBy: null,
                    decidedAt: null,
                    decisionReason: null,
                    createdAt: '2026-12-23T09:12:00Z',
                    updatedAt: '2026-12-23T09:12:00Z',
                },
            ],
            messages: [
                {
                    id: 'msg_01',
                    runId: 'run_01',
                    producerRef: 'agent:be-worker',
                    recipientScope: 'user',
                    recipientTaskId: null,
                    taskId: 'task_backend',
                    attemptId: 'att_02',
                    type: 'QUESTION',
                    content: { text: 'Should refresh rotate cookie?' },
                    artifactRefs: [],
                    trustLevel: 'untrusted_agent',
                    sensitivity: 'internal',
                    correlationId: null,
                    replyToMessageId: null,
                    state: 'PENDING',
                    deliveryAttemptId: null,
                    deliveryError: null,
                    expiresAt: null,
                    createdAt: '2026-12-23T09:13:00Z',
                    updatedAt: '2026-12-23T09:13:00Z',
                },
            ],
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
                if (url === '/api/v1/workflows') {
                    return Promise.resolve(jsonResponse({ workflows: [WORKFLOW_RECORD] }));
                }
                if (url === '/api/v1/runs') {
                    return Promise.resolve(jsonResponse({ runs: [RUN_SUMMARY] }));
                }
                if (url === '/api/v1/runs/run_01') {
                    return Promise.resolve(jsonResponse(p3Detail));
                }
                if (url === '/api/v1/profiles') {
                    return Promise.resolve(
                        jsonResponse({
                            profiles: [
                                {
                                    id: 'specialist@1',
                                    name: 'specialist',
                                    version: 1,
                                    role: 'backend',
                                    instructions: '',
                                    enabled: true,
                                },
                            ],
                        }),
                    );
                }
                if (url === '/api/v1/tasks/task_backend/stale-resolve' && init?.method === 'POST') {
                    staleResolveCalls.push(typeof init.body === 'string' ? init.body : '');
                    return Promise.resolve(
                        jsonResponse({
                            ...p3Detail.tasks[1],
                            status: 'READY',
                        }),
                    );
                }
                if (
                    url === '/api/v1/runs/run_01/replan/rprop_01/approve' &&
                    init?.method === 'POST'
                ) {
                    approveReplanCalls.push(url);
                    return Promise.resolve(jsonResponse(p3Detail));
                }
                if (url === '/api/v1/tasks/task_backend/handoff' && init?.method === 'POST') {
                    handoffCalls.push(typeof init.body === 'string' ? init.body : '');
                    return Promise.resolve(
                        jsonResponse({
                            handoff: {
                                id: 'hnd_01',
                                runId: 'run_01',
                                taskId: 'task_backend',
                                taskRevision: 1,
                                fromAttemptId: 'att_02',
                                toAttemptId: null,
                                fromAgentId: 'agt_backend',
                                toAgentId: null,
                                bundle: {},
                                bundleHash: 'sha256:hnd1',
                                artifactId: null,
                                createdBy: 'local-operator',
                                reason: 'switch specialist',
                                createdAt: '2026-12-23T09:15:00Z',
                            },
                            task: p3Detail.tasks[1],
                        }),
                    );
                }
                if (url === '/api/v1/runs/run_01/messages' && init?.method === 'POST') {
                    messageCalls.push(typeof init.body === 'string' ? init.body : '');
                    return Promise.resolve(jsonResponse({ message: p3Detail.messages[0] }, 201));
                }
                if (url.startsWith('/api/v1/gates')) {
                    return Promise.resolve(jsonResponse({ gateDefinitions: [], gateRuns: [] }));
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                if (url.startsWith('/api/v1/events')) {
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 120, nextCursor: null, events: [] }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<RunControlRoomPage />, '/runs');

        // Snapshot node, legend, STALE & SNAPSHOT_PENDING badges (READY snapshot replaces earlier FAILED)
        expect(await screen.findByText(/snap-2 · 7c02d18/)).toBeInTheDocument();
        expect(screen.getByText(/base \+ contract · PASS/)).toBeInTheDocument();
        expect(screen.getByText(/dashed = snapshot/)).toBeInTheDocument();
        expect(screen.getByText('◌ SNAPSHOT_PENDING')).toBeInTheDocument();

        // STALE banner + continue action
        expect(screen.getByLabelText('Stale tasks banner')).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: '[ continue ]' }));
        await waitFor(() => {
            expect(staleResolveCalls).toHaveLength(1);
        });
        expect(JSON.parse(staleResolveCalls[0] ?? '{}')).toMatchObject({ action: 'continue' });

        // Pending ReplanProposal banner + approve replan
        expect(screen.getByLabelText('Pending replan proposals')).toBeInTheDocument();
        expect(screen.getByText(/API schema added refresh endpoint/)).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: '[ approve replan ]' }));
        await waitFor(() => {
            expect(approveReplanCalls).toHaveLength(1);
        });

        // Select backend task in inspector and trigger handoff modal
        fireEvent.click(screen.getByRole('button', { name: 'list' }));
        fireEvent.keyDown(window, { key: 'j' });
        expect(await screen.findByText('upstream database changed')).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: '[ handoff ]' }));
        fireEvent.change(screen.getByLabelText('Handoff reason'), {
            target: { value: 'switch specialist' },
        });
        fireEvent.click(screen.getByRole('button', { name: '[ confirm handoff ]' }));
        await waitFor(() => {
            expect(handoffCalls).toHaveLength(1);
        });

        // Messages tab + inline answer
        fireEvent.click(screen.getByRole('button', { name: 'messages' }));
        expect(await screen.findByText('Should refresh rotate cookie?')).toBeInTheDocument();
        fireEvent.change(screen.getByLabelText('Answer message msg_01'), {
            target: { value: 'Yes, rotate on every use' },
        });
        fireEvent.click(screen.getByRole('button', { name: '[ answer ]' }));
        await waitFor(() => {
            expect(messageCalls).toHaveLength(1);
        });
        expect(JSON.parse(messageCalls[0] ?? '{}')).toMatchObject({
            type: 'ANSWER',
            replyToMessageId: 'msg_01',
        });
    });
});
