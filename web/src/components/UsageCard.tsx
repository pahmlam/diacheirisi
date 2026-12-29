import { type ReactElement } from 'react';

import { formatCacheHit, formatTokenCount } from '../lib/format';
import { type TurnUsageRecord } from '../lib/types';

export interface UsageCardProps {
    usage: TurnUsageRecord;
    reasoningFootnoteIndex?: string;
}

// Renders the 7-column per-turn token usage card directly beneath each turn per AgentConsole.dc.html.
export function UsageCard({ usage, reasoningFootnoteIndex = '¹' }: UsageCardProps): ReactElement {
    const isLive = usage.status === 'live' || usage.status === 'pending';
    const cardClass = isLive ? 'dc-usage-card dc-usage-card-live' : 'dc-usage-card';
    const { breakdown } = usage;

    const reasoningLabel =
        breakdown.reasoningOutputTokens === null || breakdown.reasoningOutputTokens === undefined
            ? `N/A ${reasoningFootnoteIndex}`
            : formatTokenCount(breakdown.reasoningOutputTokens);

    const sharedLabel = usage.sharedTurnUsage ? ' · shared_turn_usage' : '';
    const coverageLabel = usage.coverageReason ? ` · ${usage.coverageReason}` : '';

    return (
        <div>
            <div className={cardClass} aria-label="Turn usage">
                <span className="dc-dim">input</span>
                <span className="dc-dim">cached</span>
                <span className="dc-dim">uncached</span>
                <span className="dc-dim">output</span>
                <span className="dc-dim">reasoning</span>
                <span className="dc-dim">total</span>
                <span className="dc-dim">cache hit</span>

                <span>{formatTokenCount(breakdown.inputTokens)}</span>
                <span>{formatTokenCount(breakdown.cachedInputTokens)}</span>
                <span>{formatTokenCount(breakdown.uncachedInputTokens)}</span>
                <span>{formatTokenCount(breakdown.outputTokens)}</span>
                <span
                    className={
                        breakdown.reasoningOutputTokens === null ||
                        breakdown.reasoningOutputTokens === undefined
                            ? 'dc-dim'
                            : undefined
                    }
                >
                    {reasoningLabel}
                </span>
                <span>
                    <b>{formatTokenCount(breakdown.totalTokens)}</b>
                </span>
                <span>{formatCacheHit(breakdown.cacheHitRate)}</span>
            </div>
            <div className="dc-usage-meta">
                usage ·{' '}
                <span className={isLive ? undefined : 'dc-dim'}>
                    {isLive ? 'live (provisional)' : usage.status}
                </span>{' '}
                · {usage.source} · rev {String(usage.revision)}
                {sharedLabel}
                {coverageLabel}
            </div>
        </div>
    );
}
