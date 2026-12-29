import { useQuery } from '@tanstack/react-query';
import { type ReactElement, useEffect } from 'react';

import { fetchArtifact } from '../lib/api-client';
import { formatDurationMs, formatTokenCount } from '../lib/format';
import { type GateRunView } from '../lib/types';
import { StatusBadge } from './StateGlyph';

export interface ReviewEvidenceDrawerProps {
    gate: GateRunView | null;
    onClose: () => void;
}

// Renders a plain-text artifact evidence drawer for a selected gate run on /review.
export function ReviewEvidenceDrawer({
    gate,
    onClose,
}: ReviewEvidenceDrawerProps): ReactElement | null {
    const artifactId = gate?.evidenceArtifactId ?? null;
    const artifactQuery = useQuery({
        queryKey: ['artifact', artifactId ?? 'none'],
        queryFn: () => fetchArtifact(artifactId ?? ''),
        enabled: gate !== null && artifactId !== null,
    });

    useEffect(() => {
        if (gate === null) {
            return;
        }
        // Closes the evidence drawer on Escape.
        function handleKeyDown(event: KeyboardEvent): void {
            if (event.key === 'Escape') {
                onClose();
            }
        }
        window.addEventListener('keydown', handleKeyDown);
        return () => {
            window.removeEventListener('keydown', handleKeyDown);
        };
    }, [gate, onClose]);

    if (gate === null) {
        return null;
    }

    return (
        <div className="dc-drawer-backdrop" role="presentation">
            <div
                className="dc-drawer"
                role="dialog"
                aria-modal="true"
                aria-label={`Evidence for gate ${gate.gateId}`}
            >
                <div className="dc-flex-between dc-gap-8">
                    <div>
                        <b>
                            gate {gate.gateId} ·{' '}
                            <StatusBadge badge={gate.stale ? 'STALE' : gate.result} />
                        </b>
                    </div>
                    <button type="button" className="dc-btn-secondary" onClick={onClose}>
                        [ close ]
                    </button>
                </div>

                <div className="dc-kv-130">
                    <span className="dc-dim">executor</span>
                    <span>{gate.executor}</span>
                    <span className="dc-dim">exit code</span>
                    <span>
                        {gate.exitCode !== null && gate.exitCode !== undefined
                            ? String(gate.exitCode)
                            : 'N/A'}
                    </span>
                    <span className="dc-dim">duration</span>
                    <span>{formatDurationMs(gate.durationMs)}</span>
                    <span className="dc-dim">candidate sha</span>
                    <span>{gate.candidateSha ?? 'N/A'}</span>
                    <span className="dc-dim">artifact id</span>
                    <span>{artifactId ?? 'none'}</span>
                </div>

                {gate.reason ? <div className="dc-box">{gate.reason}</div> : null}

                {artifactId === null ? (
                    <div className="dc-box dc-dim">no artifact log attached to this gate run.</div>
                ) : artifactQuery.isLoading ? (
                    <div className="dc-dim">loading redacted artifact {artifactId}...</div>
                ) : artifactQuery.isError ? (
                    <div className="dc-alert-inverse" role="alert">
                        <b>[ARTIFACT ERROR]</b>{' '}
                        {artifactQuery.error instanceof Error
                            ? artifactQuery.error.message
                            : 'Failed to load artifact.'}
                    </div>
                ) : (
                    <>
                        <div className="dc-dim">
                            sha256 {artifactQuery.data?.artifact.sha256.slice(0, 12)} ·{' '}
                            {formatTokenCount(artifactQuery.data?.artifact.sizeBytes)} bytes
                        </div>
                        {/* Plain-text pre output; never dangerouslySetInnerHTML (SEC-02). */}
                        <pre className="dc-pre">
                            {artifactQuery.data?.content ?? '(empty artifact)'}
                        </pre>
                    </>
                )}
            </div>
        </div>
    );
}
