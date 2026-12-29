import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { type AnalyticsResponse } from '../lib/types';
import {
    buildHealthFixture,
    buildRuntimeFixture,
    extractRequestUrl,
    jsonResponse,
    renderWithProviders,
} from '../TestUtils';
import { AnalyticsPage } from './AnalyticsPage';

const ANALYTICS_FIXTURE: AnalyticsResponse = {
    window: 'today',
    timezone: 'Asia/Bangkok',
    scopeLabel: 'run_01',
    turnBars: [
        {
            turnId: 'trn_07',
            promptId: 'pmt_07',
            label: '#7 tester',
            agentLabel: 'tester',
            turnKind: 'managed',
            turnStatus: 'FAILED',
            usageStatus: 'final',
            cachedInputTokens: '50000',
            uncachedInputTokens: '8000',
            outputTokens: '3500',
            reasoningOutputTokens: null,
            totalTokens: '61500',
            cacheHitRate: 0.862,
            lowCacheHit: false,
        },
        {
            turnId: 'trn_08',
            promptId: 'pmt_08',
            label: '#8 supervisor',
            agentLabel: 'supervisor',
            turnKind: 'supervisor',
            turnStatus: 'COMPLETED',
            usageStatus: 'final',
            cachedInputTokens: '2100',
            uncachedInputTokens: '16300',
            outputTokens: '900',
            reasoningOutputTokens: null,
            totalTokens: '19300',
            cacheHitRate: 0.114,
            lowCacheHit: true,
        },
    ],
    excludedPartialCount: 1,
    excludedUnknownCount: 1,
    byAgent: [
        {
            groupKey: 'agt_01',
            groupLabel: 'backend-worker',
            turnsCount: 3,
            liveTurnsCount: 1,
            partialTurnsCount: 0,
            unknownTurnsCount: 0,
            totals: {
                turnCount: 3,
                inputTokens: '108920',
                cachedInputTokens: '82600',
                uncachedInputTokens: '26320',
                cacheWriteInputTokens: null,
                outputTokens: '9500',
                reasoningOutputTokens: null,
                totalTokens: '118420',
                weightedCacheHitRate: 0.758,
            },
            coverageLabel: 'full (1 live)',
        },
    ],
    byRole: [
        {
            groupKey: 'supervisor',
            groupLabel: 'supervisor',
            turnsCount: 1,
            liveTurnsCount: 0,
            partialTurnsCount: 0,
            unknownTurnsCount: 0,
            totals: {
                turnCount: 1,
                inputTokens: '18400',
                cachedInputTokens: '2100',
                uncachedInputTokens: '16300',
                cacheWriteInputTokens: null,
                outputTokens: '900',
                reasoningOutputTokens: null,
                totalTokens: '19300',
                weightedCacheHitRate: 0.114,
            },
            coverageLabel: 'full',
        },
    ],
    byTask: [],
    byRun: [],
    byProject: [],
    coverage: {
        totalPrompts: 9,
        totalTurns: 8,
        fullTurns: 5,
        liveTurns: 1,
        partialTurns: 1,
        unknownTurns: 1,
        notApplicablePrompts: 1,
        unknownOverlapTurns: 0,
        isCompleteTotal: false,
        coverageLabel: 'partial',
        reasons: [],
    },
    processMetrics: {
        queueWaitP50Ms: 42000,
        queueWaitP95Ms: 190000,
        approvalWaitMedianMs: 14000,
        approvalWaitMaxMs: 400000,
        approvalLoad: {
            requestsCount: 24,
            decidedCount: 24,
            allowCount: 23,
            denyCount: 1,
            allowRate: 0.958,
            medianWaitMs: 1800,
            maxWaitMs: 4000,
            requestsPerRun: 12,
            policyReviewSuggested: true,
            policyReviewReason: '23/24 approvals allowed within <3s median wait',
        },
        retriesCount: 2,
        gatePassRate: {
            numerator: 13,
            denominator: 16,
            rate: 0.8125,
            label: 'gate pass rate',
        },
        integrationConflictRate: {
            numerator: 0,
            denominator: 0,
            rate: null,
            label: 'integration conflicts',
        },
        acceptedRatio: {
            numerator: 3,
            denominator: 3,
            rate: 1,
            label: 'accepted ratio',
        },
        rateLimitFiveHourUsedPercent: 38,
        rateLimitFreshnessSeconds: 12,
    },
};

describe('AnalyticsPage', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('renders stacked token bars, dimension breakdown, process metrics with denominators, and advisory policy review banner', async () => {
        const analyticsUrls: string[] = [];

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
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                if (url === '/api/v1/projects') {
                    return Promise.resolve(jsonResponse({ projects: [] }));
                }
                if (url === '/api/v1/runs') {
                    return Promise.resolve(jsonResponse({ runs: [] }));
                }
                if (url.startsWith('/api/v1/analytics')) {
                    analyticsUrls.push(url);
                    return Promise.resolve(jsonResponse(ANALYTICS_FIXTURE));
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<AnalyticsPage />, '/analytics');

        expect(await screen.findByText(/reasoning ⊂ output, not stacked/)).toBeInTheDocument();
        expect(screen.getByText(/excluded: 1 partial, 1 unknown/)).toBeInTheDocument();
        expect(screen.getByText('backend-worker')).toBeInTheDocument();
        expect(screen.getByText('75.8%')).toBeInTheDocument();
        expect(screen.getByText('13/16 · 81%')).toBeInTheDocument();
        expect(screen.getByText('0/0 snapshots')).toBeInTheDocument();
        expect(
            screen.getByText('token counts are not a ranking of agent quality'),
        ).toBeInTheDocument();
        expect(screen.getByText('[POLICY REVIEW SUGGESTED]')).toBeInTheDocument();
        expect(
            screen.getByText(/advisory only — no automatic policy change was applied/),
        ).toBeInTheDocument();

        // Switch breakdown dimension to role.
        fireEvent.click(screen.getByRole('button', { name: 'role' }));
        expect(await screen.findByText('11.4%')).toBeInTheDocument();

        // Switch time window to 7d.
        fireEvent.click(screen.getByRole('button', { name: '7d' }));
        await waitFor(() => {
            expect(analyticsUrls.some((u) => u.includes('window=7d'))).toBe(true);
        });
    });
});
