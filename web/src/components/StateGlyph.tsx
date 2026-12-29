import { type ReactElement } from 'react';

import {
    type AttemptState,
    type GateResult,
    type RunStatus,
    type TaskStatus,
    type TurnStatus,
} from '../lib/types';

export interface StateGlyphProps {
    state:
        | RunStatus
        | TaskStatus
        | AttemptState
        | TurnStatus
        | 'ok'
        | 'degraded'
        | 'setup_required'
        | 'disconnected'
        | 'IDLE'
        | 'PAUSED';
    label?: string;
}

// Maps a domain, attempt, turn, or runtime state to its canonical monochrome glyph per Style.dc.html.
function getGlyphForState(state: StateGlyphProps['state']): string {
    switch (state) {
        case 'COMPLETED':
        case 'ACCEPTED':
        case 'VALIDATED':
        case 'ok':
            return '✓';
        case 'RUNNING':
        case 'IN_PROGRESS':
        case 'ACTIVE':
        case 'DISPATCHING':
        case 'VALIDATING':
        case 'REVIEWING':
            return '●';
        case 'RECONCILING':
        case 'STOP_REQUESTED':
        case 'INTERRUPT_REQUESTED':
        case 'CANCELLING':
        case 'AWAITING_ACCEPTANCE':
        case 'AWAITING_PLAN_APPROVAL':
        case 'PAUSING':
        case 'RETRY_WAIT':
        case 'RESERVED':
        case 'degraded':
            return '◌';
        case 'DRAFT':
        case 'PENDING':
        case 'READY':
        case 'CREATED':
        case 'START_REQUESTED':
        case 'EXECUTION_ENDED':
        case 'IDLE':
        case 'UNKNOWN':
        case 'setup_required':
            return '○';
        case 'PAUSED':
        case 'STALE':
        case 'SKIPPED':
            return '‖';
        case 'FAILED':
        case 'CANCELLED':
        case 'INTERRUPTED':
        case 'QUARANTINED':
        case 'disconnected':
            return '✕';
    }
}

// Renders a monochrome state glyph alongside an optional plain-text label.
export function StateGlyph({ state, label }: StateGlyphProps): ReactElement {
    const glyph = getGlyphForState(state);
    const isAccent =
        state === 'RUNNING' || state === 'IN_PROGRESS' || state === 'ACTIVE' || state === 'ok';

    return (
        <span>
            <span aria-hidden="true" className={isAccent ? 'dc-accent' : undefined}>
                {glyph}
            </span>{' '}
            <span>{label ?? state}</span>
        </span>
    );
}

export interface StatusBadgeProps {
    badge: GateResult | 'STALE';
}

// Renders a bracketed status badge, applying dimmed strikethrough styling for STALE.
export function StatusBadge({ badge }: StatusBadgeProps): ReactElement {
    return <span className={badge === 'STALE' ? 'dc-stale' : undefined}>[{badge}]</span>;
}
