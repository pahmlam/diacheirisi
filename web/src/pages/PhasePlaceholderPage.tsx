import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { type ReactElement } from 'react';

import { DisabledControl } from '../components/DisabledControl';
import { TerminalShell, type TerminalShellProps } from '../components/TerminalShell';
import { fetchHealth, fetchRuntimeStatus } from '../lib/api-client';

export interface PhasePlaceholderPageProps {
    routePath: string;
    activeNav: TerminalShellProps['activeNav'];
    title: string;
    targetPhase: string;
    description: string;
}

// Renders a clean monochrome placeholder for P2-P4 routes with explicit unsupported phase status.
export function PhasePlaceholderPage({
    routePath,
    activeNav,
    title,
    targetPhase,
    description,
}: PhasePlaceholderPageProps): ReactElement {
    const queryClient = useQueryClient();
    const healthQuery = useQuery({ queryKey: ['health'], queryFn: fetchHealth });
    const runtimeQuery = useQuery({ queryKey: ['runtime'], queryFn: fetchRuntimeStatus });

    return (
        <TerminalShell
            routePath={routePath}
            activeNav={activeNav}
            health={healthQuery.data}
            runtime={runtimeQuery.data}
            modeLabel={title.toUpperCase()}
            onEmergencyStopComplete={() => {
                void queryClient.invalidateQueries({ queryKey: ['health'] });
            }}
        >
            <div className="dc-rule-title">── {title} ──</div>
            <div className="dc-box dc-flex-col dc-gap-10">
                <div>
                    <b>[UNSUPPORTED IN CURRENT PHASE]</b> · activates in {targetPhase}
                </div>
                <div className="dc-output">{description}</div>
                <div>
                    <DisabledControl
                        label={`[ open ${title} ]`}
                        reason={`disabled: ${title} requires ${targetPhase} backend endpoints`}
                    />
                </div>
                <div className="dc-dim">
                    Phase 1 active screens:{' '}
                    <Link to="/overview" className="dc-underline">
                        01 overview
                    </Link>
                    ,{' '}
                    <Link to="/agents" className="dc-underline">
                        03 agents
                    </Link>
                    ,{' '}
                    <Link to="/approvals" className="dc-underline">
                        04 approvals
                    </Link>
                    ,{' '}
                    <Link to="/setup" className="dc-underline">
                        09 setup
                    </Link>
                    ,{' '}
                    <Link to="/projects" className="dc-underline">
                        projects
                    </Link>
                    ,{' '}
                    <Link to="/settings" className="dc-underline">
                        10 settings
                    </Link>
                </div>
            </div>
        </TerminalShell>
    );
}
