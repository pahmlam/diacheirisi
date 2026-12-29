import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { UsageCard } from './UsageCard';

describe('UsageCard', () => {
    it('formats token counts with thousands separators, displays N/A for missing numbers, and marks shared_turn_usage', () => {
        render(
            <UsageCard
                usage={{
                    id: 'usg_01',
                    threadId: 'thr_01',
                    turnId: 'trn_03',
                    promptId: 'pmt_03',
                    counterEpoch: 0,
                    revision: 2,
                    baselineSampleId: 'smp_01',
                    endSampleId: 'smp_02',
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
                    status: 'live',
                    source: 'app_server_cumulative_delta',
                    sharedTurnUsage: true,
                    usageScope: 'self_only',
                    coverageReason: null,
                    observedAt: '2026-12-22T09:42:31Z',
                    finalizedAt: null,
                }}
            />,
        );

        expect(screen.getByText('41,920')).toBeInTheDocument();
        expect(screen.getByText('35,600')).toBeInTheDocument();
        expect(screen.getByText('6,320')).toBeInTheDocument();
        expect(screen.getByText('1,000')).toBeInTheDocument();
        expect(screen.getByText('42,920')).toBeInTheDocument();
        expect(screen.getByText('84.9%')).toBeInTheDocument();
        expect(screen.getByText('N/A ¹')).toBeInTheDocument();
        expect(screen.queryByText('0')).not.toBeInTheDocument();
        expect(screen.getByText(/shared_turn_usage/)).toBeInTheDocument();
    });
});
