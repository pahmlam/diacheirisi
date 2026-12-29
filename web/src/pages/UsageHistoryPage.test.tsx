import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { type PromptUsageHistoryResponse } from '../lib/types';
import {
    buildHealthFixture,
    buildRuntimeFixture,
    extractRequestUrl,
    jsonResponse,
    renderWithProviders,
} from '../TestUtils';
import { UsageHistoryPage } from './UsageHistoryPage';

const USAGE_HISTORY_FIXTURE: PromptUsageHistoryResponse = {
    rows: [
        {
            rowNumber: 3,
            promptId: 'pmt_03',
            submittedAt: '2026-12-28T02:41:00Z',
            localTimeLabel: '09:41',
            projectId: 'proj_01',
            runId: 'run_01',
            taskId: 'task_01',
            attemptId: 'att_01',
            agentId: 'agt_01',
            agentLabel: 'backend',
            source: 'scheduler',
            inputKind: 'start',
            promptHash: '61d0aabbcc112233',
            promptPreview: 'follow-up: bcrypt',
            threadId: 'thr_01',
            turnId: 'trn_03',
            turnKind: 'managed',
            turnStatus: 'IN_PROGRESS',
            usageId: 'usg_03',
            usageStatus: 'live',
            usageSource: 'app_server_cumulative_delta',
            usageScope: 'self_only',
            sharedTurnUsage: false,
            sharedWithRowNumber: null,
            counterEpoch: 1,
            revision: 6,
            baselineSampleId: 'smp_118',
            endSampleId: 'smp_131',
            model: 'gpt-5',
            effort: 'medium',
            breakdown: {
                inputTokens: '41920',
                cachedInputTokens: '35600',
                uncachedInputTokens: '6320',
                cacheWriteInputTokens: null,
                outputTokens: '1000',
                reasoningOutputTokens: null,
                totalTokens: '42920',
                runtimeReportedTotalTokens: '42920',
                cacheHitRate: 0.849,
            },
            lowCacheHit: false,
            coverageReason: null,
            observedAt: '2026-12-28T02:41:10Z',
        },
        {
            rowNumber: 4,
            promptId: 'pmt_04',
            submittedAt: '2026-12-28T02:42:00Z',
            localTimeLabel: '09:42',
            projectId: 'proj_01',
            runId: 'run_01',
            taskId: 'task_01',
            attemptId: 'att_01',
            agentId: 'agt_01',
            agentLabel: 'backend',
            source: 'user',
            inputKind: 'steer',
            promptHash: '77889900aabbccdd',
            promptPreview: 'keep error codes',
            threadId: 'thr_01',
            turnId: 'trn_03',
            turnKind: 'managed',
            turnStatus: 'IN_PROGRESS',
            usageId: 'usg_03',
            usageStatus: 'live',
            usageSource: 'app_server_cumulative_delta',
            usageScope: 'self_only',
            sharedTurnUsage: true,
            sharedWithRowNumber: 3,
            counterEpoch: 1,
            revision: 6,
            baselineSampleId: 'smp_118',
            endSampleId: 'smp_131',
            model: 'gpt-5',
            effort: 'medium',
            breakdown: {
                inputTokens: null,
                cachedInputTokens: null,
                uncachedInputTokens: null,
                cacheWriteInputTokens: null,
                outputTokens: null,
                reasoningOutputTokens: null,
                totalTokens: null,
                runtimeReportedTotalTokens: null,
                cacheHitRate: null,
            },
            lowCacheHit: false,
            coverageReason: null,
            observedAt: null,
        },
        {
            rowNumber: 5,
            promptId: 'pmt_05',
            submittedAt: '2026-12-28T02:30:00Z',
            localTimeLabel: '09:30',
            projectId: 'proj_01',
            runId: 'run_01',
            taskId: 'task_02',
            attemptId: 'att_02',
            agentId: 'agt_02',
            agentLabel: 'db-worker',
            source: 'scheduler',
            inputKind: 'start',
            promptHash: '554433221100ffaa',
            promptPreview: 'migration 004',
            threadId: 'thr_02',
            turnId: 'trn_05',
            turnKind: 'managed',
            turnStatus: 'COMPLETED',
            usageId: 'usg_05',
            usageStatus: 'partial',
            usageSource: 'app_server_cumulative_delta',
            usageScope: 'self_only',
            sharedTurnUsage: false,
            sharedWithRowNumber: null,
            counterEpoch: 0,
            revision: 1,
            baselineSampleId: 'smp_100',
            endSampleId: 'smp_105',
            model: 'gpt-5',
            effort: 'medium',
            breakdown: {
                inputTokens: '31200',
                cachedInputTokens: null,
                uncachedInputTokens: null,
                cacheWriteInputTokens: null,
                outputTokens: '2200',
                reasoningOutputTokens: null,
                totalTokens: '33400',
                runtimeReportedTotalTokens: '33400',
                cacheHitRate: null,
            },
            lowCacheHit: false,
            coverageReason: 'cached tokens absent',
            observedAt: '2026-12-28T02:30:10Z',
        },
        {
            rowNumber: 8,
            promptId: 'pmt_08',
            submittedAt: '2026-12-28T02:34:00Z',
            localTimeLabel: '09:34',
            projectId: 'proj_01',
            runId: 'run_01',
            taskId: 'task_01',
            attemptId: null,
            agentId: null,
            agentLabel: 'supervisor',
            source: 'supervisor',
            inputKind: 'start',
            promptHash: '8899aabbccddeeff',
            promptPreview: 'assess repeated failure',
            threadId: 'thr_sup',
            turnId: 'trn_sup_01',
            turnKind: 'supervisor',
            turnStatus: 'COMPLETED',
            usageId: 'usg_08',
            usageStatus: 'final',
            usageSource: 'app_server_cumulative_delta',
            usageScope: 'self_only',
            sharedTurnUsage: false,
            sharedWithRowNumber: null,
            counterEpoch: 0,
            revision: 1,
            baselineSampleId: null,
            endSampleId: null,
            model: 'gpt-5',
            effort: 'low',
            breakdown: {
                inputTokens: '18400',
                cachedInputTokens: '2100',
                uncachedInputTokens: '16300',
                cacheWriteInputTokens: null,
                outputTokens: '900',
                reasoningOutputTokens: null,
                totalTokens: '19300',
                runtimeReportedTotalTokens: '19300',
                cacheHitRate: 0.114,
            },
            lowCacheHit: true,
            coverageReason: null,
            observedAt: '2026-12-28T02:34:05Z',
        },
    ],
    knownSubtotal: {
        turnCount: 2,
        inputTokens: '60320',
        cachedInputTokens: '37700',
        uncachedInputTokens: '22620',
        cacheWriteInputTokens: null,
        outputTokens: '1900',
        reasoningOutputTokens: null,
        totalTokens: '62220',
        weightedCacheHitRate: 0.625,
    },
    coverage: {
        totalPrompts: 4,
        totalTurns: 3,
        fullTurns: 2,
        liveTurns: 1,
        partialTurns: 1,
        unknownTurns: 0,
        notApplicablePrompts: 0,
        unknownOverlapTurns: 0,
        isCompleteTotal: false,
        coverageLabel: 'partial',
        reasons: ['1 partial turn'],
    },
    timezone: 'Asia/Bangkok',
    sortBy: 'total',
    sortDir: 'desc',
    page: 1,
    pageSize: 50,
    totalCount: 4,
    totalPages: 1,
    lowCacheHitWarnPercent: 30,
};

describe('UsageHistoryPage', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
        vi.restoreAllMocks();
    });

    it('renders 12-column usage table with shared/partial/low-cache badges, subtotal, inspector, and exports CSV', async () => {
        const requestedUrls: string[] = [];

        vi.stubGlobal(
            'fetch',
            vi.fn((input: RequestInfo | URL) => {
                const url = extractRequestUrl(input);
                requestedUrls.push(url);
                if (url === '/api/v1/health') {
                    return Promise.resolve(jsonResponse(buildHealthFixture()));
                }
                if (url === '/api/v1/runtime') {
                    return Promise.resolve(jsonResponse(buildRuntimeFixture()));
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                if (url === '/api/v1/projects') {
                    return Promise.resolve(jsonResponse({ projects: [] }));
                }
                if (url === '/api/v1/runs') {
                    return Promise.resolve(jsonResponse({ runs: [] }));
                }
                if (url === '/api/v1/agents') {
                    return Promise.resolve(jsonResponse({ agents: [] }));
                }
                if (url.startsWith('/api/v1/usage/prompts')) {
                    return Promise.resolve(jsonResponse(USAGE_HISTORY_FIXTURE));
                }
                if (url.startsWith('/api/v1/usage/export')) {
                    return Promise.resolve(
                        new Response('rowNumber,promptId\n3,pmt_03\n', {
                            status: 200,
                            headers: { 'Content-Type': 'text/csv' },
                        }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        vi.spyOn(URL, 'createObjectURL').mockReturnValue('blob:mock-csv');
        vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => undefined);

        renderWithProviders(<UsageHistoryPage />, '/usage');

        const matches = await screen.findAllByText('follow-up: bcrypt');
        expect(matches.length).toBeGreaterThanOrEqual(1);
        expect(screen.getByText('counted once in #3 · not duplicated')).toBeInTheDocument();
        expect(screen.getByText('N/A ²')).toBeInTheDocument();
        expect(screen.getByText(/11\.4%/)).toBeInTheDocument();
        expect(screen.getByText(/this is not a complete total/)).toBeInTheDocument();
        expect(screen.getByText(/known subtotal \(2 full turns\)/)).toBeInTheDocument();

        // Inspector shows first row by default and updates when clicking supervisor row.
        expect(screen.getByLabelText('Usage evidence inspector')).toHaveTextContent('smp_118');
        expect(screen.getByRole('link', { name: 'open in agent console →' })).toHaveAttribute(
            'href',
            '/agents',
        );

        fireEvent.click(screen.getByText('assess repeated failure'));
        expect(screen.getByLabelText('Usage evidence inspector')).toHaveTextContent('pmt_08');

        // Filter by status updates query params.
        fireEvent.change(screen.getByLabelText('usage status'), {
            target: { value: 'partial' },
        });
        await waitFor(() => {
            expect(
                requestedUrls.some(
                    (u) => u.startsWith('/api/v1/usage/prompts') && u.includes('status=partial'),
                ),
            ).toBe(true);
        });

        // Export CSV calls /api/v1/usage/export?format=csv.
        fireEvent.click(screen.getByRole('button', { name: '[ export csv ]' }));
        await waitFor(() => {
            expect(
                requestedUrls.some(
                    (u) => u.startsWith('/api/v1/usage/export') && u.includes('format=csv'),
                ),
            ).toBe(true);
        });
        expect(await screen.findByText(/exported usage-export\.csv/)).toBeInTheDocument();
    });
});
