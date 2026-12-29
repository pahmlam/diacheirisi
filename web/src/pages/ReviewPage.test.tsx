import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import {
    type CandidateDetailResponse,
    type GateRunView,
    type Project,
    type RunSummary,
} from '../lib/types';
import {
    buildHealthFixture,
    buildRuntimeFixture,
    extractRequestUrl,
    jsonResponse,
    renderWithProviders,
} from '../TestUtils';
import { ReviewPage } from './ReviewPage';

const PROJECT_FIXTURE: Project = {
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
    definitionVersion: 1,
    goalRequest: 'Implement auth',
    goalRevision: 1,
    replanCount: 0,
    status: 'AWAITING_ACCEPTANCE',
    baseRef: 'main',
    baseSha: 'a4f9e2100000',
    targetRef: 'main',
    approvalProfile: 'balanced',
    version: 3,
    blockingReasons: [],
    tasksTotal: 4,
    tasksCompleted: 4,
    tasksSummary: '4/4',
    tokensConsumed: '250000',
    softTokenLimit: null,
    ageMs: 7200000,
    createdAt: '2026-12-22T08:00:00Z',
    updatedAt: '2026-12-22T10:00:00Z',
};

const PASSING_GATES: GateRunView[] = [
    {
        id: 'grun_scope',
        projectId: 'proj_01',
        runId: 'run_01',
        taskId: null,
        attemptId: null,
        candidateId: 'cand_01',
        gateDefinitionId: null,
        gateId: 'scope',
        gateVersion: 1,
        gateType: 'scope',
        executor: 'diacheirisi',
        candidateSha: 'e51b7c900000',
        baseSha: 'a4f9e2100000',
        configHash: 'cfg_1',
        result: 'PASS',
        exitCode: 0,
        evidenceArtifactId: 'art_scope_01',
        findings: [],
        reason: '14/14 in scope',
        stale: false,
        staleReason: null,
        waivedBy: null,
        waiveReason: null,
        durationMs: 1400,
        createdAt: '2026-12-22T09:50:00Z',
        completedAt: '2026-12-22T09:50:01Z',
    },
    {
        id: 'grun_tests_err',
        projectId: 'proj_01',
        runId: 'run_01',
        taskId: null,
        attemptId: null,
        candidateId: 'cand_01',
        gateDefinitionId: null,
        gateId: 'tests',
        gateVersion: 1,
        gateType: 'tests',
        executor: 'runtime-sandboxed',
        candidateSha: 'e51b7c900000',
        baseSha: 'a4f9e2100000',
        configHash: 'cfg_2',
        result: 'ERROR',
        exitCode: null,
        evidenceArtifactId: null,
        findings: [],
        reason: 'No sandboxed gate executor available',
        stale: false,
        staleReason: null,
        waivedBy: null,
        waiveReason: null,
        durationMs: null,
        createdAt: '2026-12-22T09:50:02Z',
        completedAt: '2026-12-22T09:50:02Z',
    },
    {
        id: 'grun_review_current',
        projectId: 'proj_01',
        runId: 'run_01',
        taskId: null,
        attemptId: null,
        candidateId: 'cand_01',
        gateDefinitionId: null,
        gateId: 'independent_review',
        gateVersion: 1,
        gateType: 'independent_review',
        executor: 'reviewer-thread',
        candidateSha: 'e51b7c900000',
        baseSha: 'a4f9e2100000',
        configHash: 'cfg_3',
        result: 'PASS',
        exitCode: 0,
        evidenceArtifactId: null,
        findings: [],
        reason: null,
        stale: false,
        staleReason: null,
        waivedBy: null,
        waiveReason: null,
        durationMs: 3900,
        createdAt: '2026-12-22T09:50:05Z',
        completedAt: '2026-12-22T09:50:09Z',
    },
    {
        id: 'grun_stale_review',
        projectId: 'proj_01',
        runId: 'run_01',
        taskId: null,
        attemptId: null,
        candidateId: 'cand_01',
        gateDefinitionId: null,
        gateId: 'independent_review',
        gateVersion: 1,
        gateType: 'independent_review',
        executor: 'reviewer-thread',
        candidateSha: 'd81e0aa00000',
        baseSha: 'a4f9e2100000',
        configHash: 'cfg_3',
        result: 'PASS',
        exitCode: 0,
        evidenceArtifactId: null,
        findings: [],
        reason: null,
        stale: true,
        staleReason: 'superseded by e51b7c9',
        waivedBy: null,
        waiveReason: null,
        durationMs: 4200,
        createdAt: '2026-12-22T09:30:00Z',
        completedAt: '2026-12-22T09:30:04Z',
    },
];

function buildCandidateDetail(
    overrides: Partial<CandidateDetailResponse> = {},
): CandidateDetailResponse {
    return {
        candidate: {
            id: 'cand_01',
            runId: 'run_01',
            projectId: 'proj_01',
            workspaceId: 'ws_int_01',
            branchRef: 'diacheirisi/run_01/integration',
            baseSha: 'a4f9e2100000',
            candidateSha: 'e51b7c900000',
            targetRef: 'main',
            targetHeadShaAtBuild: 'a4f9e2100000',
            status: 'READY',
            commitMapping: [],
            conflictDetails: [],
            diffSummary: {
                filesChanged: 14,
                insertions: 612,
                deletions: 48,
                binaryCount: 0,
            },
            reviewPackage: {},
            acceptedBy: null,
            acceptedAt: null,
            appliedBy: null,
            appliedAt: null,
            appliedTargetSha: null,
            version: 1,
            createdAt: '2026-12-22T09:50:00Z',
            updatedAt: '2026-12-22T09:50:00Z',
        },
        targetCurrentSha: 'a4f9e2100000',
        targetDiverged: false,
        targetClean: true,
        gateRuns: PASSING_GATES,
        findings: [
            {
                id: 'R-03',
                severity: 'MEDIUM',
                file: 'src/auth/refresh.ts',
                line: 41,
                description: 'refresh token not rotated on reuse',
                evidence: 'refresh.ts:41',
                impact: 'moderate',
                recommendation: 'rotate token on reuse',
                confidence: 'high',
            },
        ],
        policyExceptions: [],
        ...overrides,
    };
}

describe('ReviewPage', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('renders candidate banner, stale gate row, manual evidence submission, evidence drawer, and accept/apply gating', async () => {
        let candidateState = buildCandidateDetail();
        const manualCalls: string[] = [];
        const acceptCalls: string[] = [];
        const applyCalls: string[] = [];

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
                    return Promise.resolve(jsonResponse({ projects: [PROJECT_FIXTURE] }));
                }
                if (url === '/api/v1/runs') {
                    return Promise.resolve(jsonResponse({ runs: [RUN_SUMMARY] }));
                }
                if (url === '/api/v1/runs/run_01') {
                    return Promise.resolve(
                        jsonResponse({
                            run: RUN_SUMMARY,
                            tasks: [],
                            edges: [],
                            budgetSummary: [],
                            candidate: candidateState.candidate,
                        }),
                    );
                }
                if (url === '/api/v1/runs/run_01/candidate') {
                    return Promise.resolve(jsonResponse(candidateState));
                }
                if (url === '/api/v1/artifacts/art_scope_01') {
                    return Promise.resolve(
                        jsonResponse({
                            artifact: {
                                id: 'art_scope_01',
                                producerRef: 'grun_scope',
                                type: 'gate_evidence',
                                sha256: 'deadbeef123456',
                                sizeBytes: 128,
                                sensitivity: 'normal',
                                provenance: {},
                                createdAt: '2026-12-22T09:50:01Z',
                            },
                            content: 'SCOPE CHECK PASS: 14/14 files within writePaths',
                        }),
                    );
                }
                if (
                    url === '/api/v1/gates/grun_tests_err/manual-evidence' &&
                    init?.method === 'POST'
                ) {
                    manualCalls.push(typeof init.body === 'string' ? init.body : '');
                    const targetGate = candidateState.gateRuns.find(
                        (g) => g.id === 'grun_tests_err',
                    );
                    if (targetGate === undefined) {
                        throw new Error('Expected grun_tests_err fixture entry');
                    }
                    const updatedGate: GateRunView = {
                        ...targetGate,
                        result: 'PASS',
                        executor: 'manual',
                        exitCode: 0,
                        reason: 'pytest passed locally',
                    };
                    candidateState = {
                        ...candidateState,
                        gateRuns: candidateState.gateRuns.map((g) =>
                            g.id === 'grun_tests_err' ? updatedGate : g,
                        ),
                    };
                    return Promise.resolve(jsonResponse({ gateRun: updatedGate }));
                }
                if (url === '/api/v1/runs/run_01/candidate/accept' && init?.method === 'POST') {
                    acceptCalls.push(typeof init.body === 'string' ? init.body : '');
                    candidateState = {
                        ...candidateState,
                        candidate: {
                            ...candidateState.candidate,
                            status: 'ACCEPTED',
                            version: 2,
                        },
                    };
                    return Promise.resolve(jsonResponse(candidateState));
                }
                if (url === '/api/v1/runs/run_01/candidate/apply' && init?.method === 'POST') {
                    applyCalls.push(typeof init.body === 'string' ? init.body : '');
                    candidateState = {
                        ...candidateState,
                        candidate: {
                            ...candidateState.candidate,
                            status: 'APPLIED',
                            appliedTargetSha: 'e51b7c900000',
                            version: 3,
                        },
                    };
                    return Promise.resolve(jsonResponse(candidateState));
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<ReviewPage />, '/review?runId=run_01');

        // Candidate banner and AC-45 gating before gates pass.
        expect(await screen.findByText(/14 files · \+612 −48 · 0 binary/)).toBeInTheDocument();
        expect(screen.getByRole('button', { name: '[ accept e51b7c9 ]' })).toBeDisabled();
        expect(screen.getByRole('button', { name: 'apply to main' })).toBeDisabled();
        expect(screen.getByText('apply unlocks after accept · never pushes')).toBeInTheDocument();

        // AC-26: Stale gate rendered with strikethrough and superseded note.
        const reviewGateCells = screen.getAllByText('independent_review');
        expect(reviewGateCells.some((cell) => cell.tagName === 'S')).toBe(true);
        expect(screen.getByText('superseded by e51b7c9')).toBeInTheDocument();

        // Evidence drawer loads GET /api/v1/artifacts/art_scope_01.
        fireEvent.click(screen.getByRole('button', { name: /view evidence/ }));
        expect(
            await screen.findByText('SCOPE CHECK PASS: 14/14 files within writePaths'),
        ).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: '[ close ]' }));

        // AC-43: Attach manual evidence to resolve ERROR gate.
        const manualButtons = screen.getAllByRole('button', { name: '[ manual evidence ]' });
        const testsManualBtn = manualButtons[1];
        if (testsManualBtn === undefined) {
            throw new Error('Expected manual evidence button for tests gate');
        }
        fireEvent.click(testsManualBtn);
        fireEvent.change(screen.getByPlaceholderText('e.g. pytest passed locally (42/42)'), {
            target: { value: 'pytest passed locally' },
        });
        fireEvent.click(screen.getByRole('button', { name: '[ save manual evidence ]' }));

        await waitFor(() => {
            expect(manualCalls).toHaveLength(1);
        });

        // After gate resolves to PASS, accept unlocks; apply unlocks only after accept.
        await waitFor(() => {
            expect(screen.getByRole('button', { name: '[ accept e51b7c9 ]' })).toBeEnabled();
        });
        fireEvent.click(screen.getByRole('button', { name: '[ accept e51b7c9 ]' }));

        await waitFor(() => {
            expect(acceptCalls).toHaveLength(1);
        });
        await waitFor(() => {
            expect(screen.getByRole('button', { name: 'apply to main' })).toBeEnabled();
        });

        fireEvent.click(screen.getByRole('button', { name: 'apply to main' }));
        expect(
            screen.getByRole('dialog', { name: 'Apply accepted candidate e51b7c9 to main?' }),
        ).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: '[ confirm apply ]' }));

        await waitFor(() => {
            expect(applyCalls).toHaveLength(1);
        });
    });

    it('displays INTEGRATION_CONFLICT panel and disables accept when candidate status is CONFLICT (AC-14)', async () => {
        const conflictDetail = buildCandidateDetail({
            candidate: {
                ...buildCandidateDetail().candidate,
                status: 'CONFLICT',
                conflictDetails: [
                    {
                        path: 'src/auth/routes.ts',
                        baseSha: 'a4f9e2100000',
                        candidateSha: 'f99123400000',
                        taskId: 'task_frontend',
                    },
                ],
            },
        });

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
                    return Promise.resolve(jsonResponse({ projects: [PROJECT_FIXTURE] }));
                }
                if (url === '/api/v1/runs') {
                    return Promise.resolve(jsonResponse({ runs: [RUN_SUMMARY] }));
                }
                if (url === '/api/v1/runs/run_01') {
                    return Promise.resolve(
                        jsonResponse({
                            run: RUN_SUMMARY,
                            tasks: [],
                            edges: [],
                            budgetSummary: [],
                            candidate: conflictDetail.candidate,
                        }),
                    );
                }
                if (url === '/api/v1/runs/run_01/candidate') {
                    return Promise.resolve(jsonResponse(conflictDetail));
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<ReviewPage />, '/review?runId=run_01');

        expect(await screen.findByText(/\[INTEGRATION_CONFLICT\]/)).toBeInTheDocument();
        expect(screen.getByText(/src\/auth\/routes\.ts · task task_frontend/)).toBeInTheDocument();
        expect(screen.getByRole('button', { name: '[ accept e51b7c9 ]' })).toBeDisabled();
        expect(
            screen.getByText('disabled: resolve INTEGRATION_CONFLICT and rebuild candidate'),
        ).toBeInTheDocument();
    });

    it('disables accept when a stale gate lacks a current non-stale PASS/WAIVED run (AC-26)', async () => {
        const scopePassGate = PASSING_GATES[0];
        const staleReviewGate = PASSING_GATES[3];
        if (scopePassGate === undefined || staleReviewGate === undefined) {
            throw new Error('Expected PASSING_GATES fixtures');
        }
        const unsupersededDetail = buildCandidateDetail({
            gateRuns: [scopePassGate, staleReviewGate],
        });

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
                    return Promise.resolve(jsonResponse({ projects: [PROJECT_FIXTURE] }));
                }
                if (url === '/api/v1/runs') {
                    return Promise.resolve(jsonResponse({ runs: [RUN_SUMMARY] }));
                }
                if (url === '/api/v1/runs/run_01') {
                    return Promise.resolve(
                        jsonResponse({
                            run: RUN_SUMMARY,
                            tasks: [],
                            edges: [],
                            budgetSummary: [],
                            candidate: unsupersededDetail.candidate,
                        }),
                    );
                }
                if (url === '/api/v1/runs/run_01/candidate') {
                    return Promise.resolve(jsonResponse(unsupersededDetail));
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<ReviewPage />, '/review?runId=run_01');

        expect(await screen.findByRole('button', { name: '[ accept e51b7c9 ]' })).toBeDisabled();
        expect(
            screen.getByText('disabled: stale gate has not been re-verified on current candidate'),
        ).toBeInTheDocument();
    });
});
