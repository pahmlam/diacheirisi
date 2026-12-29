import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { type Project, type RunSummary, type TaskResponse } from '../lib/types';
import {
    buildHealthFixture,
    buildRuntimeFixture,
    extractRequestUrl,
    jsonResponse,
    renderWithProviders,
} from '../TestUtils';
import { OverviewPage } from './OverviewPage';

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

const ACTIVE_RUNS_FIXTURE: RunSummary[] = [
    {
        id: 'run_01',
        projectId: 'proj_01',
        goalId: 'goal_01',
        definitionId: 'wdef_01',
        definitionVersion: 1,
        goalRequest: 'auth: login, register, refresh',
        goalRevision: 1,
        replanCount: 0,
        status: 'RUNNING',
        baseRef: 'main',
        baseSha: 'a4f9e2100000',
        targetRef: 'main',
        approvalProfile: 'balanced',
        version: 2,
        blockingReasons: ['APPROVAL_PENDING'],
        tasksTotal: 9,
        tasksCompleted: 3,
        tasksSummary: '3/9',
        tokensConsumed: '412880',
        softTokenLimit: '400000',
        ageMs: 4320000,
        createdAt: '2026-12-22T08:22:00Z',
        updatedAt: '2026-12-22T09:30:00Z',
    },
    {
        id: 'run_02',
        projectId: 'proj_01',
        goalId: 'goal_02',
        definitionId: 'wdef_01',
        definitionVersion: 1,
        goalRequest: 'flaky cache test',
        goalRevision: 1,
        replanCount: 0,
        status: 'PAUSED',
        baseRef: 'main',
        baseSha: 'a4f9e2100000',
        targetRef: 'main',
        approvalProfile: 'strict',
        version: 1,
        blockingReasons: ['QUOTA'],
        tasksTotal: 5,
        tasksCompleted: 2,
        tasksSummary: '2/5',
        tokensConsumed: '96340',
        softTokenLimit: null,
        ageMs: 1080000,
        createdAt: '2026-12-22T09:12:00Z',
        updatedAt: '2026-12-22T09:30:00Z',
    },
];

const MANUAL_TASK_CREATED: TaskResponse = {
    id: 'task_manual_01',
    runId: 'run_manual_01',
    runStatus: 'DRAFT',
    revision: 1,
    version: 1,
    title: 'add health endpoint tests',
    type: 'testing',
    objective: 'write tests for /health',
    status: 'READY',
    blockingReasons: [],
    activeAttemptId: null,
    createdAt: '2026-12-22T09:31:00Z',
    updatedAt: '2026-12-22T09:31:00Z',
};

describe('OverviewPage', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('renders active runs table, 5h quota header & KPI, pause admission confirm modal, and preserves P1 manual dispatch', async () => {
        const runActionCalls: Array<{
            url: string;
            headers: HeadersInit | undefined;
            body: string;
        }> = [];
        const manualDispatchCalls: string[] = [];

        vi.stubGlobal(
            'fetch',
            vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
                const url = extractRequestUrl(input);
                if (url === '/api/v1/health') {
                    return Promise.resolve(jsonResponse(buildHealthFixture()));
                }
                if (url === '/api/v1/runtime') {
                    return Promise.resolve(
                        jsonResponse(
                            buildRuntimeFixture({
                                quotaFiveHourUsedPercent: 38,
                                quotaFreshnessSeconds: 12,
                            }),
                        ),
                    );
                }
                if (url === '/api/v1/settings') {
                    return Promise.resolve(
                        jsonResponse({
                            revision: 1,
                            config: { scheduler: { maxActiveManagedAttempts: 3 } },
                        }),
                    );
                }
                if (url === '/api/v1/projects') {
                    return Promise.resolve(jsonResponse({ projects: [TRUSTED_PROJECT] }));
                }
                if (url === '/api/v1/runs') {
                    return Promise.resolve(jsonResponse({ runs: ACTIVE_RUNS_FIXTURE }));
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                if (url === '/api/v1/agents') {
                    return Promise.resolve(jsonResponse({ agents: [] }));
                }
                if (url === '/api/v1/projects/proj_01/tasks' && init?.method === 'POST') {
                    manualDispatchCalls.push(url);
                    return Promise.resolve(jsonResponse(MANUAL_TASK_CREATED, 201));
                }
                if (url === '/api/v1/projects/proj_01/tasks') {
                    return Promise.resolve(jsonResponse({ tasks: [] }));
                }
                if (url === '/api/v1/tasks/task_manual_01/actions' && init?.method === 'POST') {
                    manualDispatchCalls.push(url);
                    return Promise.resolve(
                        jsonResponse({ ...MANUAL_TASK_CREATED, status: 'RUNNING', version: 2 }),
                    );
                }
                if (url === '/api/v1/runs/run_01/actions' && init?.method === 'POST') {
                    runActionCalls.push({
                        url,
                        headers: init.headers,
                        body: typeof init.body === 'string' ? init.body : '',
                    });
                    return Promise.resolve(
                        jsonResponse({
                            run: { ...ACTIVE_RUNS_FIXTURE[0], status: 'PAUSED', version: 3 },
                            tasks: [],
                            edges: [],
                            budgetSummary: [],
                            candidate: null,
                        }),
                    );
                }
                if (url.startsWith('/api/v1/events')) {
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 18204, nextCursor: null, events: [] }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<OverviewPage />, '/overview');

        // Active runs table & quota display.
        expect(await screen.findByText('auth: login, register, refresh')).toBeInTheDocument();
        expect(screen.getByText('APPROVAL_PENDING')).toBeInTheDocument();
        expect(screen.getByText(/412,880/)).toBeInTheDocument();
        expect(screen.getByText('quota 5h: 38% · fresh 12s')).toBeInTheDocument();
        expect(screen.getByText('38% used · fresh 12s')).toBeInTheDocument();

        // Pause admission modal flow.
        fireEvent.click(screen.getByRole('button', { name: '[ pause admission ]' }));
        expect(
            screen.getByRole('dialog', {
                name: 'Pause new task admission across 1 running run(s)?',
            }),
        ).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: '[ confirm pause admission ]' }));

        await waitFor(() => {
            expect(runActionCalls).toHaveLength(1);
        });
        expect(JSON.parse(runActionCalls[0]?.body ?? '{}')).toMatchObject({
            action: 'pause_admission',
        });

        // P1 manual task dispatch section intact.
        expect(screen.getByText('── manual task (P1 dispatch) ──')).toBeInTheDocument();
        fireEvent.change(screen.getByPlaceholderText('e.g. add health endpoint tests'), {
            target: { value: 'add health endpoint tests' },
        });
        fireEvent.change(
            screen.getByPlaceholderText(
                'instruction for the managed agent in isolated worktree...',
            ),
            { target: { value: 'write tests for /health' } },
        );
        fireEvent.click(screen.getByRole('button', { name: '[ dispatch task ]' }));

        await waitFor(() => {
            expect(manualDispatchCalls).toEqual([
                '/api/v1/projects/proj_01/tasks',
                '/api/v1/tasks/task_manual_01/actions',
            ]);
        });
        expect(
            await screen.findByText(/receipt: dispatched task task_manual_01/),
        ).toBeInTheDocument();
    });

    it('renders open alerts and pending Supervisor recommendations in Inbox with view evidence, acknowledge, approve rec, and reject rec', async () => {
        const ackCalls: string[] = [];
        const approveCalls: string[] = [];
        const rejectCalls: string[] = [];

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
                if (url === '/api/v1/settings') {
                    return Promise.resolve(
                        jsonResponse({
                            revision: 1,
                            config: { scheduler: { maxActiveManagedAttempts: 3 } },
                        }),
                    );
                }
                if (url === '/api/v1/projects') {
                    return Promise.resolve(jsonResponse({ projects: [TRUSTED_PROJECT] }));
                }
                if (url === '/api/v1/runs') {
                    return Promise.resolve(jsonResponse({ runs: ACTIVE_RUNS_FIXTURE }));
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                if (url === '/api/v1/agents') {
                    return Promise.resolve(
                        jsonResponse({
                            agents: [
                                {
                                    id: 'agt_sup',
                                    projectId: 'proj_01',
                                    profileId: 'supervisor@1',
                                    logicalName: 'supervisor',
                                    state: 'ACTIVE',
                                    managedMode: 'MANAGED',
                                    nativeDelegationEnabled: false,
                                    createdAtMs: 1700000000000,
                                    updatedAtMs: 1700000000000,
                                },
                            ],
                        }),
                    );
                }
                if (url === '/api/v1/projects/proj_01/tasks') {
                    return Promise.resolve(jsonResponse({ tasks: [] }));
                }
                if (url === '/api/v1/alerts/alrt_01/actions' && init?.method === 'POST') {
                    ackCalls.push(url);
                    return Promise.resolve(
                        jsonResponse({
                            alert: {
                                id: 'alrt_01',
                                fingerprint: 'fp_01',
                                detectorKey: 'repeated_failure',
                                detectorVersion: '1.0',
                                targetRef: 'task:task_01',
                                severity: 'HIGH',
                                state: 'ACKNOWLEDGED',
                                confidence: 'high',
                                occurrenceCount: 3,
                                reopenedCount: 0,
                                title: 'repeated failure ×3 / 10m',
                                summary: 'pnpm test failed 3 times',
                                evidenceRefs: ['art_01'],
                                metrics: { count: 3 },
                                autoPausedAdmission: false,
                                firstSeenAt: '2026-12-28T09:30:00Z',
                                lastSeenAt: '2026-12-28T09:32:00Z',
                                version: 2,
                            },
                        }),
                    );
                }
                if (url.startsWith('/api/v1/alerts')) {
                    return Promise.resolve(
                        jsonResponse({
                            alerts: [
                                {
                                    id: 'alrt_01',
                                    fingerprint: 'fp_01',
                                    detectorKey: 'repeated_failure',
                                    detectorVersion: '1.0',
                                    targetRef: 'task:task_01',
                                    severity: 'HIGH',
                                    state: 'OPEN',
                                    confidence: 'high',
                                    occurrenceCount: 3,
                                    reopenedCount: 0,
                                    title: 'repeated failure ×3 / 10m',
                                    summary: 'pnpm test failed 3 times',
                                    evidenceRefs: ['art_01'],
                                    metrics: { count: 3 },
                                    autoPausedAdmission: false,
                                    firstSeenAt: '2026-12-28T09:30:00Z',
                                    lastSeenAt: '2026-12-28T09:32:00Z',
                                    version: 1,
                                },
                            ],
                            riskScore: {
                                score: 30,
                                ruleVersion: 'risk-v1',
                                breakdown: [],
                                unknownCoverage: false,
                                unknownCoverageReasons: [],
                            },
                            openCriticalCount: 0,
                        }),
                    );
                }
                if (url === '/api/v1/recommendations/rec_01/approve' && init?.method === 'POST') {
                    approveCalls.push(url);
                    return Promise.resolve(
                        jsonResponse({
                            recommendation: {
                                id: 'rec_01',
                                alertId: 'alrt_01',
                                targetGeneration: 1,
                                recommendationType: 'PROPOSE_STEER',
                                assessment: 'Steer worker to install missing jwt dependency',
                                confidence: 'high',
                                evidenceRefs: [],
                                payload: { type: 'PROPOSE_STEER', reason: 'missing module' },
                                alternatives: [],
                                uncertainties: [],
                                status: 'APPROVED',
                                createdAt: '2026-12-28T09:33:00Z',
                                updatedAt: '2026-12-28T09:34:00Z',
                            },
                            executedAction: 'steer_attempt',
                        }),
                    );
                }
                if (url === '/api/v1/recommendations/rec_02/reject' && init?.method === 'POST') {
                    rejectCalls.push(url);
                    return Promise.resolve(
                        jsonResponse({
                            recommendation: {
                                id: 'rec_02',
                                alertId: 'alrt_01',
                                targetGeneration: 1,
                                recommendationType: 'PROPOSE_RETRY',
                                assessment: 'Retry task cleanly',
                                confidence: 'medium',
                                evidenceRefs: [],
                                payload: { type: 'PROPOSE_RETRY', reason: 'flaky' },
                                alternatives: [],
                                uncertainties: [],
                                status: 'REJECTED',
                                createdAt: '2026-12-28T09:33:00Z',
                                updatedAt: '2026-12-28T09:34:00Z',
                            },
                        }),
                    );
                }
                if (url.startsWith('/api/v1/recommendations')) {
                    return Promise.resolve(
                        jsonResponse({
                            recommendations: [
                                {
                                    id: 'rec_01',
                                    alertId: 'alrt_01',
                                    targetGeneration: 1,
                                    recommendationType: 'PROPOSE_STEER',
                                    assessment: 'Steer worker to install missing jwt dependency',
                                    confidence: 'high',
                                    evidenceRefs: [],
                                    payload: { type: 'PROPOSE_STEER', reason: 'missing module' },
                                    alternatives: [],
                                    uncertainties: [],
                                    status: 'PENDING',
                                    createdAt: '2026-12-28T09:33:00Z',
                                    updatedAt: '2026-12-28T09:33:00Z',
                                },
                                {
                                    id: 'rec_02',
                                    alertId: 'alrt_01',
                                    targetGeneration: 1,
                                    recommendationType: 'PROPOSE_RETRY',
                                    assessment: 'Retry task cleanly',
                                    confidence: 'medium',
                                    evidenceRefs: [],
                                    payload: { type: 'PROPOSE_RETRY', reason: 'flaky' },
                                    alternatives: [],
                                    uncertainties: [],
                                    status: 'PENDING',
                                    createdAt: '2026-12-28T09:33:00Z',
                                    updatedAt: '2026-12-28T09:33:00Z',
                                },
                            ],
                        }),
                    );
                }
                if (url.startsWith('/api/v1/events')) {
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 18204, nextCursor: null, events: [] }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<OverviewPage />, '/overview');

        expect(await screen.findByText(/supervisor 1\/1/)).toBeInTheDocument();
        expect(screen.getByText(/1 alert · risk 30/)).toBeInTheDocument();
        expect(screen.getByText(/\[ALERT HIGH\]/)).toBeInTheDocument();
        expect(
            screen.getByText(/Steer worker to install missing jwt dependency/),
        ).toBeInTheDocument();

        fireEvent.click(screen.getByRole('button', { name: '[ view evidence ]' }));
        expect(await screen.findByText(/detector: repeated_failure@1\.0/)).toBeInTheDocument();

        fireEvent.click(screen.getByRole('button', { name: '[ acknowledge ]' }));
        await waitFor(() => {
            expect(ackCalls).toEqual(['/api/v1/alerts/alrt_01/actions']);
        });

        const approveButtons = screen.getAllByRole('button', { name: '[ approve rec ]' });
        if (approveButtons[0]) {
            fireEvent.click(approveButtons[0]);
        }
        await waitFor(() => {
            expect(approveCalls).toEqual(['/api/v1/recommendations/rec_01/approve']);
        });

        const rejectButtons = screen.getAllByRole('button', { name: '[ reject rec ]' });
        if (rejectButtons[1]) {
            fireEvent.click(rejectButtons[1]);
        }
        await waitFor(() => {
            expect(rejectCalls).toEqual(['/api/v1/recommendations/rec_02/reject']);
        });
    });
});
