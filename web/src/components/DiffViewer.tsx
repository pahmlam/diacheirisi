import { type ReactElement, useState } from 'react';

import { formatTokenCount } from '../lib/format';
import { type DiffFileEntry } from '../lib/types';

export interface DiffViewerProps {
    files: DiffFileEntry[];
}

// Splits a unified diff string into left (removed/context) and right (added/context) plain-text columns.
function buildSideBySideColumns(unifiedDiff: string): { left: string; right: string } {
    const leftLines: string[] = [];
    const rightLines: string[] = [];

    for (const line of unifiedDiff.split('\n')) {
        if (line.startsWith('---') || line.startsWith('+++') || line.startsWith('@@')) {
            leftLines.push(line);
            rightLines.push(line);
        } else if (line.startsWith('-')) {
            leftLines.push(line);
            rightLines.push('');
        } else if (line.startsWith('+')) {
            leftLines.push('');
            rightLines.push(line);
        } else {
            leftLines.push(line);
            rightLines.push(line);
        }
    }

    return {
        left: leftLines.join('\n'),
        right: rightLines.join('\n'),
    };
}

// Renders plain-text unified or side-by-side diffs with metadata-only handling for binary files.
export function DiffViewer({ files }: DiffViewerProps): ReactElement {
    const [mode, setMode] = useState<'unified' | 'side-by-side'>('unified');

    // Switches between unified and side-by-side diff modes.
    function handleModeChange(nextMode: 'unified' | 'side-by-side'): void {
        setMode(nextMode);
    }

    if (files.length === 0) {
        return <div className="dc-dim">no diff changes recorded for this attempt.</div>;
    }

    return (
        <div className="dc-flex-col dc-gap-12">
            <div className="dc-flex-row dc-gap-8">
                <span className="dc-dim">view:</span>
                <button
                    type="button"
                    className={mode === 'unified' ? 'dc-btn-primary' : 'dc-btn-secondary'}
                    onClick={() => {
                        handleModeChange('unified');
                    }}
                >
                    unified
                </button>
                <button
                    type="button"
                    className={mode === 'side-by-side' ? 'dc-btn-primary' : 'dc-btn-secondary'}
                    onClick={() => {
                        handleModeChange('side-by-side');
                    }}
                >
                    side-by-side
                </button>
            </div>

            {files.map((file) => {
                if (file.isBinary) {
                    const sizeText =
                        file.byteSize !== null && file.byteSize !== undefined
                            ? `${formatTokenCount(file.byteSize)} bytes`
                            : 'N/A';
                    return (
                        <div key={file.path} className="dc-box">
                            <div>
                                [{file.status}] {file.path}
                            </div>
                            <div className="dc-dim">
                                binary file ({sizeText}) — diff content omitted
                            </div>
                        </div>
                    );
                }

                if (mode === 'side-by-side') {
                    const columns = buildSideBySideColumns(file.unifiedDiff);
                    return (
                        <div key={file.path}>
                            <div className="dc-dim">
                                [{file.status}] {file.path} (
                                {file.inScope ? 'in scope' : 'OUTSIDE scope'})
                            </div>
                            <div className="dc-diff-grid">
                                <pre className="dc-diff-col">{columns.left}</pre>
                                <pre className="dc-diff-col">{columns.right}</pre>
                            </div>
                        </div>
                    );
                }

                return (
                    <div key={file.path}>
                        <div className="dc-dim">
                            [{file.status}] {file.path} (
                            {file.inScope ? 'in scope' : 'OUTSIDE scope'})
                        </div>
                        <pre className="dc-pre">{file.unifiedDiff}</pre>
                    </div>
                );
            })}
        </div>
    );
}
