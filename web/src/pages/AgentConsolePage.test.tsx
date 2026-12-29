import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import {
    type AgentSummary,
    type AttemptResponse,
    type EventEnvelope,
    type Project,
    type TaskResponse,
    type TurnUsageRecord,
} from '../lib/types';
import {
    buildHealthFixture,
    buildRuntimeFixture,
    extractRequestUrl,
    jsonResponse,
    renderWithProviders,
} from '../TestUtils';
import { AgentConsolePage } from './AgentConsolePage';

const AGENT_FIXTURE: AgentSummary = {
    id: 'agt_01',
    projectId: 'proj_01',
    profileId: 'default@1',
    logicalName: 'backend-worker',
    state: 'ACTIVE',
    managedMode: 'MANAGED',
    nativeDelegationEnabled: false,
    createdAtMs: 1700000000000,
    updatedAtMs: 1700000000000,
};

const PROJECT_FIXTURE: Project = {
    id: 'proj_01',
    repoIdentity: 'repo_01',
    canonicalRoot: '/tmp/repo',
    name: 'auth-service',
    trustStatus: 'trusted',
    executionTrust: 'none',
    approvalProfile: 'strict',
    defaultBaseRef: 'main',
    revision: 1,
    createdAt: '2026-12-22T09:00:00Z',
    updatedAt: '2026-12-22T09:00:00Z',
};

const TASK_FIXTURE: TaskResponse = {
    id: 'task_01',
    runId: 'run_01',
    runStatus: 'RUNNING',
    revision: 1,
    version: 1,
    title: 'task-auth-api',
    type: 'implementation',
    objective: 'implement login',
    status: 'RUNNING',
    blockingReasons: [],
    activeAttemptId: 'att_01',
    createdAt: '2026-12-22T09:00:00Z',
    updatedAt: '2026-12-22T09:00:00Z',
};

const ATTEMPT_FIXTURE: AttemptResponse = {
    id: 'att_01',
    taskId: 'task_01',
    agentId: 'agt_01',
    attemptNo: 1,
    state: 'ACTIVE',
    leaseGeneration: 1,
    workspaceId: 'ws_01',
    baseSha: 'abcdef123456',
    threadId: 'thr_01',
    activeTurnId: 'trn_03',
    activeTurnStatus: 'IN_PROGRESS',
    failureCode: null,
    createdAt: '2026-12-22T09:00:00Z',
    updatedAt: '2026-12-22T09:00:00Z',
};

const USAGE_FIXTURE: TurnUsageRecord = {
    id: 'usg_01',
    threadId: 'thr_01',
    turnId: 'trn_03',
    promptId: 'pmt_01',
    counterEpoch: 0,
    revision: 1,
    baselineSampleId: null,
    endSampleId: null,
    breakdown: {
        inputTokens: '12000',
        cachedInputTokens: '8000',
        uncachedInputTokens: '4000',
        cacheWriteInputTokens: null,
        outputTokens: '500',
        reasoningOutputTokens: null,
        totalTokens: '12500',
        runtimeReportedTotalTokens: '12500',
        cacheHitRate: 0.667,
    },
    status: 'live',
    source: 'app_server_cumulative_delta',
    sharedTurnUsage: false,
    usageScope: 'self_only',
    coverageReason: null,
    observedAt: '2026-12-22T09:30:00Z',
    finalizedAt: null,
};

const EVENT_FIXTURE: EventEnvelope = {
    schemaVersion: 1,
    seq: 10,
    eventId: 'evt_10',
    type: 'runtime.item.completed',
    source: 'codex.adapter',
    occurredAt: '2026-12-22T09:31:00Z',
    receivedAt: '2026-12-22T09:31:00Z',
    scope: {
        attemptId: 'att_01',
        threadId: 'thr_01',
        turnId: 'trn_03',
    },
    severity: 'info',
    provenance: { method: 'notification', confidence: 'reported', redacted: true },
    payload: { text: '<script>window.__xss=1</script><img src=x onerror="window.__xss=2" />' },
};

describe('AgentConsolePage', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('renders agent output as plain text without executing XSS payloads and enters stopping state on interrupt', async () => {
        let interruptCalled = false;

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
                if (url === '/api/v1/agents') {
                    return Promise.resolve(jsonResponse({ agents: [AGENT_FIXTURE] }));
                }
                if (url === '/api/v1/projects') {
                    return Promise.resolve(jsonResponse({ projects: [PROJECT_FIXTURE] }));
                }
                if (url === '/api/v1/projects/proj_01/tasks') {
                    return Promise.resolve(jsonResponse({ tasks: [TASK_FIXTURE] }));
                }
                if (url === '/api/v1/tasks/task_01/attempts') {
                    return Promise.resolve(
                        jsonResponse({
                            attempts: [
                                {
                                    ...ATTEMPT_FIXTURE,
                                    state: interruptCalled ? 'STOP_REQUESTED' : 'ACTIVE',
                                    activeTurnStatus: interruptCalled
                                        ? 'INTERRUPT_REQUESTED'
                                        : 'IN_PROGRESS',
                                },
                            ],
                        }),
                    );
                }
                if (url.startsWith('/api/v1/usage/turns')) {
                    return Promise.resolve(jsonResponse({ records: [USAGE_FIXTURE] }));
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                if (url === '/api/v1/attempts/att_01/interrupt' && init?.method === 'POST') {
                    interruptCalled = true;
                    return Promise.resolve(
                        jsonResponse({
                            ...ATTEMPT_FIXTURE,
                            state: 'STOP_REQUESTED',
                            activeTurnStatus: 'INTERRUPT_REQUESTED',
                        }),
                    );
                }
                if (url.startsWith('/api/v1/events')) {
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 10, nextCursor: null, events: [EVENT_FIXTURE] }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        const { container } = renderWithProviders(<AgentConsolePage />, '/agents');

        const matches = await screen.findAllByText(
            /<script>window\.__xss=1<\/script><img src=x onerror="window\.__xss=2" \/>/,
        );
        expect(matches.length).toBeGreaterThanOrEqual(1);
        expect(container.querySelector('script')).toBeNull();
        expect(container.querySelector('img')).toBeNull();

        fireEvent.click(screen.getByRole('button', { name: 'interrupt turn' }));
        expect(
            screen.getByRole('dialog', { name: 'Interrupt active turn trn_03?' }),
        ).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: '[ confirm interrupt ]' }));

        await waitFor(() => {
            expect(interruptCalled).toBe(true);
        });
        expect(await screen.findByRole('button', { name: 'stopping...' })).toBeDisabled();
        expect(
            screen.getByText(
                'interrupt sent — waiting for terminal turn event (no automatic file rollback)',
            ),
        ).toBeInTheDocument();
    });

    it('fetches attempt diff tab, renders attempt total + soft limit, fetches artifact text, and closes ConfirmDialog on interrupt error', async () => {
        const requestedEventUrls: string[] = [];
        const requestedDiffUrls: string[] = [];
        const requestedArtifactUrls: string[] = [];

        const artifactEvent: EventEnvelope = {
            ...EVENT_FIXTURE,
            eventId: 'evt_11',
            seq: 11,
            payload: {
                itemType: 'agentMessage',
                status: 'completed',
                summary: 'truncated preview...',
                artifactId: 'art_01',
            },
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
                if (url === '/api/v1/agents') {
                    return Promise.resolve(jsonResponse({ agents: [AGENT_FIXTURE] }));
                }
                if (url === '/api/v1/projects') {
                    return Promise.resolve(jsonResponse({ projects: [PROJECT_FIXTURE] }));
                }
                if (url === '/api/v1/projects/proj_01/tasks') {
                    return Promise.resolve(jsonResponse({ tasks: [TASK_FIXTURE] }));
                }
                if (url === '/api/v1/tasks/task_01/attempts') {
                    return Promise.resolve(jsonResponse({ attempts: [ATTEMPT_FIXTURE] }));
                }
                if (url.startsWith('/api/v1/usage/turns')) {
                    return Promise.resolve(jsonResponse({ records: [USAGE_FIXTURE] }));
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                if (url === '/api/v1/settings') {
                    return Promise.resolve(
                        jsonResponse({
                            revision: 1,
                            config: {
                                budget: {
                                    warnPercent: 80,
                                    defaultMaxAttempts: 3,
                                    defaultMaxTurnsPerAttempt: 5,
                                    defaultMaxWallTimeSeconds: 1800,
                                    defaultSoftTokenLimit: '10000',
                                    admissionHeadroomPercent: 10,
                                },
                            },
                        }),
                    );
                }
                if (url.startsWith('/api/v1/events/stream')) {
                    return Promise.resolve(jsonResponse({}, 404));
                }
                if (url.startsWith('/api/v1/events')) {
                    requestedEventUrls.push(url);
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 11, nextCursor: null, events: [artifactEvent] }),
                    );
                }
                if (url === '/api/v1/artifacts/art_01') {
                    requestedArtifactUrls.push(url);
                    return Promise.resolve(
                        jsonResponse({
                            artifact: {
                                id: 'art_01',
                                producerRef: 'trn_03',
                                type: 'item_output',
                                sha256: 'abc',
                                sizeBytes: 1200,
                                sensitivity: 'normal',
                                provenance: {},
                                createdAt: '2026-12-22T09:31:00Z',
                            },
                            content: 'FULL REDACTED ARTIFACT OUTPUT LINE 1\nLINE 2',
                        }),
                    );
                }
                if (url === '/api/v1/attempts/att_01/diff') {
                    requestedDiffUrls.push(url);
                    return Promise.resolve(
                        jsonResponse({
                            taskId: 'task_01',
                            attemptId: 'att_01',
                            baseSha: 'abcdef123456',
                            files: [
                                {
                                    path: 'src/auth.ts',
                                    status: 'modified',
                                    inScope: true,
                                    isBinary: false,
                                    byteSize: 42,
                                    unifiedDiff: '@@ -1 +1 @@\n-old\n+new',
                                },
                            ],
                        }),
                    );
                }
                if (url === '/api/v1/attempts/att_01/interrupt' && init?.method === 'POST') {
                    return Promise.resolve(
                        jsonResponse(
                            {
                                error: {
                                    code: 'STALE_VERSION',
                                    message: 'Turn already ended (STALE_VERSION)',
                                    correlationId: 'cor_1',
                                    retryable: false,
                                    details: {},
                                },
                            },
                            409,
                        ),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<AgentConsolePage />, '/agents');

        // Full artifact content fetched and rendered in output tab.
        expect(await screen.findByText(/FULL REDACTED ARTIFACT OUTPUT LINE 1/)).toBeInTheDocument();
        expect(requestedArtifactUrls).toContain('/api/v1/artifacts/art_01');
        expect(
            requestedEventUrls.some(
                (u) => u.includes('tail=true') && u.includes('attemptId=att_01'),
            ),
        ).toBe(true);

        // Attempt total + soft limit overshoot rendered.
        expect(screen.getByLabelText('Attempt total usage')).toHaveTextContent('total 12,500');
        expect(screen.getByLabelText('Attempt total usage')).toHaveTextContent(
            'soft limit 10,000 → overshoot 2,500 (125%)',
        );

        // Switch to diff tab and verify /diff API is fetched and rendered.
        fireEvent.click(screen.getByRole('tab', { name: 'diff' }));
        expect(await screen.findByText('[modified] src/auth.ts (in scope)')).toBeInTheDocument();
        expect(screen.getByText(/\+new/)).toBeInTheDocument();
        expect(requestedDiffUrls).toContain('/api/v1/attempts/att_01/diff');

        // Interrupt failure closes ConfirmDialog and surfaces alert visibly.
        fireEvent.click(screen.getByRole('button', { name: 'interrupt turn' }));
        expect(
            screen.getByRole('dialog', { name: 'Interrupt active turn trn_03?' }),
        ).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: '[ confirm interrupt ]' }));

        await waitFor(() => {
            expect(
                screen.queryByRole('dialog', { name: 'Interrupt active turn trn_03?' }),
            ).not.toBeInTheDocument();
        });
        expect(await screen.findByRole('alert')).toHaveTextContent(
            'Turn already ended (STALE_VERSION)',
        );
    });

    it('renders task QUESTION/BLOCKER messages with untrusted_agent badge and submits ANSWER reply', async () => {
        const sentMessages: string[] = [];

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
                if (url === '/api/v1/agents') {
                    return Promise.resolve(jsonResponse({ agents: [AGENT_FIXTURE] }));
                }
                if (url === '/api/v1/projects') {
                    return Promise.resolve(jsonResponse({ projects: [PROJECT_FIXTURE] }));
                }
                if (url === '/api/v1/projects/proj_01/tasks') {
                    return Promise.resolve(jsonResponse({ tasks: [TASK_FIXTURE] }));
                }
                if (url === '/api/v1/tasks/task_01/attempts') {
                    return Promise.resolve(jsonResponse({ attempts: [ATTEMPT_FIXTURE] }));
                }
                if (url.startsWith('/api/v1/usage/turns')) {
                    return Promise.resolve(jsonResponse({ records: [USAGE_FIXTURE] }));
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                if (url.startsWith('/api/v1/runs/run_01/messages') && init?.method === 'POST') {
                    sentMessages.push(typeof init.body === 'string' ? init.body : '');
                    return Promise.resolve(
                        jsonResponse(
                            {
                                message: {
                                    id: 'msg_ans_01',
                                    runId: 'run_01',
                                    producerRef: 'local-operator',
                                    recipientScope: 'task:task_01',
                                    recipientTaskId: 'task_01',
                                    taskId: 'task_01',
                                    attemptId: null,
                                    type: 'ANSWER',
                                    content: { text: 'Use RS256' },
                                    artifactRefs: [],
                                    trustLevel: 'user',
                                    sensitivity: 'internal',
                                    correlationId: null,
                                    replyToMessageId: 'msg_q1',
                                    state: 'SENT',
                                    deliveryAttemptId: 'att_01',
                                    deliveryError: null,
                                    expiresAt: null,
                                    createdAt: '2026-12-23T09:32:00Z',
                                    updatedAt: '2026-12-23T09:32:00Z',
                                },
                            },
                            201,
                        ),
                    );
                }
                if (url.startsWith('/api/v1/runs/run_01/messages')) {
                    return Promise.resolve(
                        jsonResponse({
                            messages: [
                                {
                                    id: 'msg_q1',
                                    runId: 'run_01',
                                    producerRef: 'agent:backend-worker',
                                    recipientScope: 'user',
                                    recipientTaskId: null,
                                    taskId: 'task_01',
                                    attemptId: 'att_01',
                                    type: 'QUESTION',
                                    content: { text: 'Which JWT algorithm should I use?' },
                                    artifactRefs: [],
                                    trustLevel: 'untrusted_agent',
                                    sensitivity: 'internal',
                                    correlationId: null,
                                    replyToMessageId: null,
                                    state: 'PENDING',
                                    deliveryAttemptId: null,
                                    deliveryError: null,
                                    expiresAt: null,
                                    createdAt: '2026-12-23T09:31:00Z',
                                    updatedAt: '2026-12-23T09:31:00Z',
                                },
                            ],
                        }),
                    );
                }
                if (url.startsWith('/api/v1/events')) {
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 10, nextCursor: null, events: [] }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<AgentConsolePage />, '/agents');

        expect(await screen.findByText('Which JWT algorithm should I use?')).toBeInTheDocument();
        expect(screen.getByText('untrusted_agent')).toBeInTheDocument();

        fireEvent.change(screen.getByLabelText('Answer msg_q1'), {
            target: { value: 'Use RS256' },
        });
        fireEvent.click(screen.getByRole('button', { name: '[ answer ]' }));

        await waitFor(() => {
            expect(sentMessages).toHaveLength(1);
        });
        expect(JSON.parse(sentMessages[0] ?? '{}')).toMatchObject({
            type: 'ANSWER',
            replyToMessageId: 'msg_q1',
            content: { text: 'Use RS256' },
        });
    });

    it('renders verified subagent tree, unobserved delegated work warning, task alerts/supervisor actions, and read-only OBSERVED sessions', async () => {
        const assessCalls: string[] = [];
        const approveCalls: string[] = [];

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
                if (url === '/api/v1/agents') {
                    return Promise.resolve(jsonResponse({ agents: [AGENT_FIXTURE] }));
                }
                if (url === '/api/v1/sessions/external') {
                    return Promise.resolve(
                        jsonResponse({
                            sessions: [
                                {
                                    id: 'ext_01',
                                    threadId: null,
                                    accountScope: 'acct_01',
                                    codexThreadId: 'cli-session-7f',
                                    origin: 'OBSERVED',
                                    sourceLabel: 'cli-session-7f',
                                    cwd: '/tmp/repo',
                                    titlePreview: 'CLI debugging session',
                                    status: 'completed',
                                    freshnessAt: '2026-12-28T09:30:00Z',
                                    completeness: 'partial',
                                    completenessReason: 'log tail truncated',
                                    turnCount: 1,
                                    observedInputTokens: '4000',
                                    observedCachedTokens: '1000',
                                    observedOutputTokens: '500',
                                    observedTotalTokens: '4500',
                                    includedInManagedQuota: false,
                                    readOnly: true,
                                },
                            ],
                        }),
                    );
                }
                if (url === '/api/v1/sessions/external/ext_01') {
                    return Promise.resolve(
                        jsonResponse({
                            session: {
                                id: 'ext_01',
                                threadId: null,
                                accountScope: 'acct_01',
                                codexThreadId: 'cli-session-7f',
                                origin: 'OBSERVED',
                                sourceLabel: 'cli-session-7f',
                                cwd: '/tmp/repo',
                                titlePreview: 'CLI debugging session',
                                status: 'completed',
                                freshnessAt: '2026-12-28T09:30:00Z',
                                completeness: 'partial',
                                completenessReason: 'log tail truncated',
                                turnCount: 1,
                                includedInManagedQuota: false,
                                readOnly: true,
                            },
                            turns: [
                                {
                                    turnId: 'ext_trn_1',
                                    status: 'completed',
                                    summary: 'Read auth middleware',
                                    inputTokens: '4000',
                                    cachedInputTokens: '1000',
                                    outputTokens: '500',
                                    totalTokens: '4500',
                                },
                            ],
                            usageSummary: {
                                turnCount: 1,
                                inputTokens: '4000',
                                cachedInputTokens: '1000',
                                outputTokens: '500',
                                totalTokens: '4500',
                                weightedCacheHitRate: 0.25,
                            },
                        }),
                    );
                }
                if (url === '/api/v1/projects') {
                    return Promise.resolve(jsonResponse({ projects: [PROJECT_FIXTURE] }));
                }
                if (url === '/api/v1/projects/proj_01/tasks') {
                    return Promise.resolve(jsonResponse({ tasks: [TASK_FIXTURE] }));
                }
                if (url === '/api/v1/tasks/task_01/attempts') {
                    return Promise.resolve(jsonResponse({ attempts: [ATTEMPT_FIXTURE] }));
                }
                if (url.startsWith('/api/v1/usage/turns')) {
                    return Promise.resolve(jsonResponse({ records: [USAGE_FIXTURE] }));
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                if (url === '/api/v1/threads/thr_01/tree') {
                    return Promise.resolve(
                        jsonResponse({
                            rootThreadId: 'thr_01',
                            unobservedDelegatedWork: true,
                            unobservedReason: 'Subagent turn lacked token attribution',
                            usageScope: 'unknown_overlap',
                            root: {
                                threadId: 'thr_01',
                                codexThreadId: 'codex_root',
                                parentThreadId: null,
                                agentPath: 'root-worker',
                                depth: 0,
                                parentRelationSource: null,
                                status: 'active',
                                completeness: 'partial',
                                usageScope: 'unknown_overlap',
                                children: [
                                    {
                                        threadId: 'thr_child',
                                        codexThreadId: 'codex_child',
                                        parentThreadId: 'thr_01',
                                        agentPath: 'root-worker/helper',
                                        depth: 1,
                                        parentRelationSource: 'collabAgentToolCall',
                                        status: 'completed',
                                        completeness: 'complete',
                                        usageScope: 'self_only',
                                        children: [],
                                    },
                                ],
                            },
                        }),
                    );
                }
                if (url.startsWith('/api/v1/alerts')) {
                    return Promise.resolve(
                        jsonResponse({
                            alerts: [
                                {
                                    id: 'alrt_task_1',
                                    fingerprint: 'fp_t1',
                                    detectorKey: 'no_progress',
                                    detectorVersion: '1.0',
                                    taskId: 'task_01',
                                    targetRef: 'task:task_01',
                                    severity: 'WARNING',
                                    state: 'OPEN',
                                    confidence: 'medium',
                                    occurrenceCount: 1,
                                    reopenedCount: 0,
                                    title: 'suspected stall',
                                    summary: 'No progress for 180s',
                                    evidenceRefs: [],
                                    metrics: {},
                                    autoPausedAdmission: false,
                                    firstSeenAt: '2026-12-28T09:30:00Z',
                                    lastSeenAt: '2026-12-28T09:33:00Z',
                                    version: 1,
                                },
                            ],
                            riskScore: {
                                score: 15,
                                ruleVersion: 'risk-v1',
                                breakdown: [],
                                unknownCoverage: false,
                                unknownCoverageReasons: [],
                            },
                            openCriticalCount: 0,
                        }),
                    );
                }
                if (url === '/api/v1/supervisor/assess' && init?.method === 'POST') {
                    assessCalls.push(url);
                    return Promise.resolve(
                        jsonResponse({
                            recommendation: {
                                id: 'rec_t1',
                                alertId: 'alrt_task_1',
                                taskId: 'task_01',
                                targetGeneration: 1,
                                recommendationType: 'PROPOSE_STEER',
                                assessment: 'Prompt worker to report test status',
                                confidence: 'high',
                                evidenceRefs: [],
                                payload: { type: 'PROPOSE_STEER', reason: 'stalled' },
                                alternatives: [],
                                uncertainties: [],
                                status: 'PENDING',
                                createdAt: '2026-12-28T09:34:00Z',
                                updatedAt: '2026-12-28T09:34:00Z',
                            },
                        }),
                    );
                }
                if (url === '/api/v1/recommendations/rec_t1/approve' && init?.method === 'POST') {
                    approveCalls.push(url);
                    return Promise.resolve(
                        jsonResponse({
                            recommendation: {
                                id: 'rec_t1',
                                alertId: 'alrt_task_1',
                                taskId: 'task_01',
                                targetGeneration: 1,
                                recommendationType: 'PROPOSE_STEER',
                                assessment: 'Prompt worker to report test status',
                                confidence: 'high',
                                evidenceRefs: [],
                                payload: { type: 'PROPOSE_STEER', reason: 'stalled' },
                                alternatives: [],
                                uncertainties: [],
                                status: 'APPROVED',
                                createdAt: '2026-12-28T09:34:00Z',
                                updatedAt: '2026-12-28T09:35:00Z',
                            },
                            executedAction: 'steer_attempt',
                        }),
                    );
                }
                if (url.startsWith('/api/v1/recommendations')) {
                    return Promise.resolve(
                        jsonResponse({
                            recommendations: [
                                {
                                    id: 'rec_t1',
                                    alertId: 'alrt_task_1',
                                    taskId: 'task_01',
                                    targetGeneration: 1,
                                    recommendationType: 'PROPOSE_STEER',
                                    assessment: 'Prompt worker to report test status',
                                    confidence: 'high',
                                    evidenceRefs: [],
                                    payload: { type: 'PROPOSE_STEER', reason: 'stalled' },
                                    alternatives: [],
                                    uncertainties: [],
                                    status: 'PENDING',
                                    createdAt: '2026-12-28T09:34:00Z',
                                    updatedAt: '2026-12-28T09:34:00Z',
                                },
                            ],
                        }),
                    );
                }
                if (url.startsWith('/api/v1/events')) {
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 10, nextCursor: null, events: [] }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<AgentConsolePage />, '/agents');

        // Subagent tree + unobserved delegated work warning.
        expect(await screen.findByText('[UNOBSERVED DELEGATED WORK]')).toBeInTheDocument();
        expect(screen.getByText('root-worker/helper')).toBeInTheDocument();

        // Task alert & supervisor ask/approve.
        expect(screen.getByText(/suspected stall/)).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: '[ ask supervisor ]' }));
        await waitFor(() => {
            expect(assessCalls).toEqual(['/api/v1/supervisor/assess']);
        });
        fireEvent.click(screen.getByRole('button', { name: '[ approve ]' }));
        await waitFor(() => {
            expect(approveCalls).toEqual(['/api/v1/recommendations/rec_t1/approve']);
        });

        // Switch to read-only OBSERVED session and verify zero steer/interrupt controls.
        fireEvent.click(screen.getByRole('button', { name: 'cli-session-7f (OBSERVED)' }));
        expect(await screen.findByText(/read-only OBSERVED session/)).toBeInTheDocument();
        expect(await screen.findByText('Read auth middleware')).toBeInTheDocument();
        expect(screen.queryByRole('button', { name: /send steer/ })).not.toBeInTheDocument();
        expect(screen.queryByRole('button', { name: 'interrupt turn' })).not.toBeInTheDocument();
    });

    it('supports ARIA tablist ArrowLeft/ArrowRight navigation, polite turn status, and labeled steer input', async () => {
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
                if (url === '/api/v1/agents') {
                    return Promise.resolve(jsonResponse({ agents: [AGENT_FIXTURE] }));
                }
                if (url === '/api/v1/projects') {
                    return Promise.resolve(jsonResponse({ projects: [PROJECT_FIXTURE] }));
                }
                if (url === '/api/v1/projects/proj_01/tasks') {
                    return Promise.resolve(jsonResponse({ tasks: [TASK_FIXTURE] }));
                }
                if (url === '/api/v1/tasks/task_01/attempts') {
                    return Promise.resolve(jsonResponse({ attempts: [ATTEMPT_FIXTURE] }));
                }
                if (url.startsWith('/api/v1/usage/turns')) {
                    return Promise.resolve(jsonResponse({ records: [USAGE_FIXTURE] }));
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                if (url === '/api/v1/attempts/att_01/diff') {
                    return Promise.resolve(
                        jsonResponse({
                            taskId: 'task_01',
                            attemptId: 'att_01',
                            baseSha: 'abcdef123456',
                            files: [],
                        }),
                    );
                }
                if (url.startsWith('/api/v1/events')) {
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 10, nextCursor: null, events: [] }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<AgentConsolePage />, '/agents');

        const tablist = await screen.findByRole('tablist', { name: 'Attempt inspector tabs' });
        expect(tablist).toBeInTheDocument();

        const outputTab = screen.getByRole('tab', { name: 'output' });
        const diffTab = screen.getByRole('tab', { name: 'diff' });
        const filesTab = screen.getByRole('tab', { name: 'files' });

        expect(outputTab).toHaveAttribute('aria-selected', 'true');
        expect(diffTab).toHaveAttribute('aria-selected', 'false');

        const panel = screen.getByRole('tabpanel');
        expect(panel).toHaveAttribute('aria-labelledby', outputTab.id);
        expect(outputTab).toHaveAttribute('aria-controls', panel.id);

        outputTab.focus();
        fireEvent.keyDown(outputTab, { key: 'ArrowRight' });
        expect(diffTab).toHaveAttribute('aria-selected', 'true');
        expect(document.activeElement).toBe(diffTab);
        expect(screen.getByRole('tabpanel')).toHaveAttribute('aria-labelledby', diffTab.id);

        fireEvent.keyDown(diffTab, { key: 'ArrowRight' });
        expect(filesTab).toHaveAttribute('aria-selected', 'true');
        expect(document.activeElement).toBe(filesTab);
        expect(await screen.findByText(/worktree metadata/)).toBeInTheDocument();

        fireEvent.keyDown(filesTab, { key: 'ArrowLeft' });
        expect(diffTab).toHaveAttribute('aria-selected', 'true');
        expect(document.activeElement).toBe(diffTab);

        const steerTextarea = screen.getByLabelText(/steer → trn_03/);
        expect(steerTextarea).toHaveAttribute('id', 'steer-input');

        const statusRegion = screen.getByRole('status');
        expect(statusRegion).toHaveAttribute('aria-live', 'polite');
        expect(statusRegion).toHaveTextContent('IN_PROGRESS');
    });
});
