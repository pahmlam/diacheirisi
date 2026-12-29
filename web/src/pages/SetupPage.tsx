import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';
import { type ReactElement, useMemo, useState } from 'react';

import { ConfirmDialog } from '../components/ConfirmDialog';
import { TerminalShell } from '../components/TerminalShell';
import {
    fetchHealth,
    fetchProjects,
    fetchRuntimeStatus,
    reconnectRuntime,
    trustProject,
} from '../lib/api-client';
import { type Project } from '../lib/types';

// Renders Screen 09 Setup & Runtime matching Setup.dc.html and GET /api/v1/runtime.
export function SetupPage(): ReactElement {
    const queryClient = useQueryClient();
    const healthQuery = useQuery({ queryKey: ['health'], queryFn: fetchHealth });
    const runtimeQuery = useQuery({ queryKey: ['runtime'], queryFn: fetchRuntimeStatus });
    const projectsQuery = useQuery({ queryKey: ['projects'], queryFn: fetchProjects });

    const [reconnectOpen, setReconnectOpen] = useState(false);
    const [reconnectPending, setReconnectPending] = useState(false);
    const [trustCandidate, setTrustCandidate] = useState<Project | null>(null);
    const [trustPending, setTrustPending] = useState(false);
    const [actionMessage, setActionMessage] = useState<string | null>(null);
    const [actionError, setActionError] = useState<string | null>(null);

    // Refreshes runtime, health, and project trust diagnostics.
    async function handleRerunDoctor(): Promise<void> {
        setActionMessage(null);
        setActionError(null);
        await queryClient.invalidateQueries({ queryKey: ['runtime'] });
        await queryClient.invalidateQueries({ queryKey: ['health'] });
        await queryClient.invalidateQueries({ queryKey: ['projects'] });
    }

    // Reconnects the Codex runtime host after explicit user confirmation.
    async function handleConfirmReconnect(): Promise<void> {
        setReconnectPending(true);
        setActionError(null);
        setActionMessage(null);
        try {
            const refreshed = await reconnectRuntime();
            setReconnectOpen(false);
            setActionMessage(
                `runtime reconnected · generation ${String(refreshed.connectionGeneration)}`,
            );
            await queryClient.invalidateQueries({ queryKey: ['runtime'] });
            await queryClient.invalidateQueries({ queryKey: ['health'] });
        } catch (err) {
            setReconnectOpen(false);
            setActionError(err instanceof Error ? err.message : 'Runtime reconnect failed.');
        } finally {
            setReconnectPending(false);
        }
    }

    // Explicitly grants repository trust for a registered project.
    async function handleConfirmTrust(): Promise<void> {
        if (trustCandidate === null) {
            return;
        }
        setTrustPending(true);
        setActionError(null);
        setActionMessage(null);
        try {
            await trustProject(
                trustCandidate.id,
                {
                    trustStatus: 'trusted',
                    reason: 'Explicitly trusted via Setup UI',
                },
                trustCandidate.revision,
            );
            setActionMessage(`trusted project ${trustCandidate.name}`);
            setTrustCandidate(null);
            await queryClient.invalidateQueries({ queryKey: ['projects'] });
        } catch (err) {
            setTrustCandidate(null);
            setActionError(err instanceof Error ? err.message : 'Failed to trust project.');
        } finally {
            setTrustPending(false);
        }
    }

    const health = healthQuery.data;
    const runtime = runtimeQuery.data;
    const projects = projectsQuery.data ?? [];
    const capabilities = useMemo(() => {
        const capabilitiesMap = runtime?.capabilities ?? {};
        const orderedKeys = [
            'protocol.schemaMatch',
            'host.detachedSocket',
            'sessions.imported',
            'sessions.observed',
            'nativeDelegation.enforceLimits',
            'notifications.os',
        ];
        const seen = new Set<string>();
        const list = [];
        for (const key of orderedKeys) {
            const entry = capabilitiesMap[key];
            if (entry !== undefined) {
                list.push({ key, entry });
                seen.add(key);
            }
        }
        for (const [key, entry] of Object.entries(capabilitiesMap)) {
            if (!seen.has(key)) {
                list.push({ key, entry });
            }
        }
        return list;
    }, [runtime?.capabilities]);

    const doctorLines: string[] = [];
    if (health && runtime) {
        doctorLines.push(
            `[${runtime.connected ? 'OK  ' : 'FAIL'}] codex runtime     ${runtime.runtimeVersion ?? 'N/A'}`,
        );
        doctorLines.push(
            `[${runtime.schemaFingerprint ? 'OK  ' : 'WARN'}] protocol fp       ${runtime.schemaFingerprint ?? 'unknown'}`,
        );
        doctorLines.push(
            `[${runtime.accountType ? 'OK  ' : 'WARN'}] auth              ${runtime.accountType ?? 'unauthenticated'} · plan ${runtime.planType ?? 'N/A'} · scope ${runtime.accountScope ?? 'N/A'}`,
        );
        doctorLines.push(
            runtime.hostMode === 'detached-socket'
                ? '[OK  ] host mode         detached-socket — agents survive daemon restart'
                : `[INFO] host mode         ${runtime.hostMode} — restart stops running agents`,
        );
        if (health.setupReason) {
            doctorLines.push(`[WARN] setup             ${health.setupReason}`);
        }
        doctorLines.push(`→ status ${health.status} · v${health.version}`);
    }

    return (
        <TerminalShell
            routePath="/setup"
            activeNav="setup"
            health={health}
            runtime={runtime}
            modeLabel="SETUP"
            footerCounters={health ? [`status ${health.status}`] : []}
            headerActions={
                <>
                    <button
                        type="button"
                        className="dc-btn-secondary"
                        onClick={() => {
                            void handleRerunDoctor();
                        }}
                    >
                        [ refresh runtime ]
                    </button>
                    <button
                        type="button"
                        className="dc-btn-secondary"
                        onClick={() => {
                            setReconnectOpen(true);
                        }}
                    >
                        [ reconnect runtime ]
                    </button>
                </>
            }
            onEmergencyStopComplete={() => {
                void queryClient.invalidateQueries({ queryKey: ['health'] });
            }}
        >
            {actionMessage !== null ? <div className="dc-box">{actionMessage}</div> : null}
            {actionError !== null ? (
                <div className="dc-alert-inverse" role="alert">
                    <b>[ERROR]</b> {actionError}
                </div>
            ) : null}

            {runtimeQuery.isLoading || healthQuery.isLoading ? (
                <div className="dc-dim">loading runtime diagnostics...</div>
            ) : runtimeQuery.isError ? (
                <div className="dc-alert-inverse" role="alert">
                    <b>[ERROR]</b>{' '}
                    {runtimeQuery.error instanceof Error
                        ? runtimeQuery.error.message
                        : 'Failed to load runtime diagnostics.'}
                </div>
            ) : runtime !== undefined ? (
                <>
                    <div className="dc-flex-row-start dc-gap-28">
                        <section className="dc-flex-panel-wide">
                            <div className="dc-dim">$ diacheirisi doctor</div>
                            <pre className="dc-pre dc-mt-6">{doctorLines.join('\n')}</pre>
                        </section>

                        <section className="dc-flex-panel dc-flex-col dc-gap-10">
                            <div className="dc-rule-title">── runtime host ──</div>
                            <div className="dc-kv-140">
                                <span className="dc-dim">mode</span>
                                <span>{runtime.hostMode}</span>
                                <span className="dc-dim">connected</span>
                                <span>{runtime.connected ? 'yes' : 'no'}</span>
                                <span className="dc-dim">generation</span>
                                <span>gen {String(runtime.connectionGeneration)}</span>
                                <span className="dc-dim">version</span>
                                <span>{runtime.runtimeVersion ?? 'N/A'}</span>
                                <span className="dc-dim">account</span>
                                <span>
                                    {runtime.accountType ?? 'N/A'} ({runtime.planType ?? 'N/A'})
                                </span>
                            </div>

                            <div className="dc-box-strong">
                                {runtime.restartWarning ??
                                    '! In stdio-child mode, restarting Diacheirisi stops running agents. Turns are reconciled on start.'}
                            </div>
                        </section>
                    </div>

                    <section>
                        <div className="dc-rule-title">
                            ── capability matrix ── this binary · this account · this OS
                        </div>
                        {capabilities.length === 0 ? (
                            <div className="dc-box dc-dim">no capability entries reported.</div>
                        ) : (
                            <div className="dc-table-wrap">
                                <table className="dc-table dc-table-wide">
                                    <thead>
                                        <tr>
                                            <th>CAPABILITY</th>
                                            <th>TIER</th>
                                            <th>STATUS</th>
                                            <th>REASON / EFFECT</th>
                                        </tr>
                                    </thead>
                                    <tbody>
                                        {capabilities.map(({ key, entry: cap }) => {
                                            const isOff = cap.state === 'off';
                                            return (
                                                <tr
                                                    key={key}
                                                    className={
                                                        cap.state === 'restricted'
                                                            ? 'dc-row-highlight'
                                                            : undefined
                                                    }
                                                >
                                                    <td>{cap.name}</td>
                                                    <td>{cap.experimental ? 'EXT' : 'CORE'}</td>
                                                    <td>
                                                        <span
                                                            className={isOff ? 'dc-dim' : undefined}
                                                        >
                                                            [{cap.state}]
                                                        </span>
                                                    </td>
                                                    <td className="dc-dim">
                                                        {cap.reason ?? '—'}
                                                        {isOff &&
                                                        (key === 'sessions.observed' ||
                                                            key === 'notifications.os') ? (
                                                            <>
                                                                {' · '}
                                                                <Link
                                                                    to="/settings"
                                                                    className="dc-underline"
                                                                >
                                                                    enable in settings
                                                                </Link>
                                                            </>
                                                        ) : null}
                                                    </td>
                                                </tr>
                                            );
                                        })}
                                    </tbody>
                                </table>
                            </div>
                        )}
                    </section>

                    <section>
                        <div className="dc-rule-title">── projects · trust ──</div>
                        {projects.length === 0 ? (
                            <div className="dc-dim">
                                no projects registered yet.{' '}
                                <Link to="/projects" className="dc-underline">
                                    register a project
                                </Link>
                            </div>
                        ) : (
                            <div className="dc-flex-col dc-gap-6">
                                {projects.map((project) => (
                                    <div key={project.id} className="dc-flex-row dc-gap-10">
                                        <span>
                                            [{project.trustStatus}] {project.name}
                                        </span>
                                        <span className="dc-dim">{project.canonicalRoot}</span>
                                        <span className="dc-dim">
                                            exec trust: {project.executionTrust}
                                        </span>
                                        {project.trustStatus !== 'trusted' ? (
                                            <button
                                                type="button"
                                                className="dc-btn-secondary"
                                                onClick={() => {
                                                    setTrustCandidate(project);
                                                }}
                                            >
                                                [ review config &amp; trust ]
                                            </button>
                                        ) : null}
                                    </div>
                                ))}
                            </div>
                        )}
                    </section>
                </>
            ) : null}

            <ConfirmDialog
                open={reconnectOpen}
                title="Reconnect runtime host?"
                scopeDetail="In stdio-child mode, restarting or reconnecting the runtime stops all currently running agents and marks active commands for reconciliation."
                confirmLabel="[ confirm reconnect ]"
                isPending={reconnectPending}
                onConfirm={() => {
                    void handleConfirmReconnect();
                }}
                onCancel={() => {
                    setReconnectOpen(false);
                }}
            />

            <ConfirmDialog
                open={trustCandidate !== null}
                title={`Trust project ${trustCandidate?.name ?? ''}?`}
                scopeDetail={`Root: ${trustCandidate?.canonicalRoot ?? ''}. Explicit trust enables creating isolated worktrees and running tasks under ${trustCandidate?.approvalProfile ?? 'strict'} approval profile.`}
                confirmLabel="[ confirm trust ]"
                isPending={trustPending}
                onConfirm={() => {
                    void handleConfirmTrust();
                }}
                onCancel={() => {
                    setTrustCandidate(null);
                }}
            />
        </TerminalShell>
    );
}
