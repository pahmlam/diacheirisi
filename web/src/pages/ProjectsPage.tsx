import { useQuery, useQueryClient } from '@tanstack/react-query';
import { type ReactElement, type SubmitEvent, useState } from 'react';

import { ConfirmDialog } from '../components/ConfirmDialog';
import { StateGlyph } from '../components/StateGlyph';
import { TerminalShell } from '../components/TerminalShell';
import {
    cleanupWorkspace,
    fetchHealth,
    fetchProjects,
    fetchRuntimeStatus,
    fetchWorkspaces,
    registerProject,
    trustProject,
} from '../lib/api-client';
import { type ApprovalProfile, type CleanupWorkspaceResponse, type Project } from '../lib/types';

// Renders the Projects registry and managed workspaces screen (Spec §20.1 & P1 WS-12).
export function ProjectsPage(): ReactElement {
    const queryClient = useQueryClient();
    const healthQuery = useQuery({ queryKey: ['health'], queryFn: fetchHealth });
    const runtimeQuery = useQuery({ queryKey: ['runtime'], queryFn: fetchRuntimeStatus });
    const projectsQuery = useQuery({ queryKey: ['projects'], queryFn: fetchProjects });
    const workspacesQuery = useQuery({
        queryKey: ['workspaces'],
        queryFn: () => fetchWorkspaces(),
    });

    const [name, setName] = useState('');
    const [repoPath, setRepoPath] = useState('');
    const [defaultBaseRef, setDefaultBaseRef] = useState('HEAD');
    const [approvalProfile, setApprovalProfile] = useState<ApprovalProfile>('strict');
    const [registerPending, setRegisterPending] = useState(false);
    const [formError, setFormError] = useState<string | null>(null);
    const [trustTarget, setTrustTarget] = useState<Project | null>(null);
    const [trustPending, setTrustPending] = useState(false);
    const [trustError, setTrustError] = useState<string | null>(null);
    const [cleanupPreview, setCleanupPreview] = useState<CleanupWorkspaceResponse | null>(null);
    const [cleanupConfirmOpen, setCleanupConfirmOpen] = useState(false);
    const [cleanupPending, setCleanupPending] = useState(false);
    const [cleanupMessage, setCleanupMessage] = useState<string | null>(null);
    const [cleanupError, setCleanupError] = useState<string | null>(null);

    // Registers a new Git repository path with Diacheirisi (initially untrusted).
    async function handleRegisterProject(event: SubmitEvent<HTMLFormElement>): Promise<void> {
        event.preventDefault();
        setFormError(null);
        setRegisterPending(true);
        try {
            await registerProject({
                path: repoPath.trim(),
                name: name.trim() || null,
                defaultBaseRef: defaultBaseRef.trim() || 'HEAD',
                approvalProfile,
                executionTrust: 'none',
            });
            setName('');
            setRepoPath('');
            await queryClient.invalidateQueries({ queryKey: ['projects'] });
        } catch (err) {
            setFormError(err instanceof Error ? err.message : 'Failed to register project.');
        } finally {
            setRegisterPending(false);
        }
    }

    // Confirms explicit trust on a registered project with optimistic revision check.
    async function handleConfirmTrust(): Promise<void> {
        if (trustTarget === null) {
            return;
        }
        setTrustPending(true);
        setTrustError(null);
        try {
            await trustProject(
                trustTarget.id,
                {
                    trustStatus: 'trusted',
                    reason: 'Explicitly trusted by operator on /projects',
                },
                trustTarget.revision,
            );
            setTrustTarget(null);
            await queryClient.invalidateQueries({ queryKey: ['projects'] });
        } catch (err) {
            setTrustTarget(null);
            setTrustError(err instanceof Error ? err.message : 'Failed to update project trust.');
        } finally {
            setTrustPending(false);
        }
    }

    // Runs a dry-run cleanup preview for a managed Git worktree workspace.
    async function handleCleanupPreview(workspaceId: string): Promise<void> {
        setCleanupPending(true);
        setCleanupError(null);
        setCleanupMessage(null);
        try {
            const preview = await cleanupWorkspace(workspaceId, {
                preview: true,
                confirmDirty: false,
                deleteBranch: false,
                reason: 'Workspace cleanup preview from Projects UI',
            });
            setCleanupPreview(preview);
        } catch (err) {
            setCleanupError(
                err instanceof Error ? err.message : 'Failed to preview workspace cleanup.',
            );
        } finally {
            setCleanupPending(false);
        }
    }

    // Executes ownership-verified workspace cleanup after explicit operator confirmation.
    async function handleConfirmCleanup(): Promise<void> {
        if (cleanupPreview === null) {
            return;
        }
        setCleanupPending(true);
        setCleanupError(null);
        try {
            const res = await cleanupWorkspace(cleanupPreview.workspaceId, {
                preview: false,
                confirmDirty: cleanupPreview.requiresForceConfirm,
                deleteBranch: true,
                reason: 'Operator confirmed workspace cleanup in Projects UI',
            });
            setCleanupConfirmOpen(false);
            setCleanupPreview(null);
            setCleanupMessage(`cleaned workspace ${res.workspaceId} (${res.state})`);
            await queryClient.invalidateQueries({ queryKey: ['workspaces'] });
            await queryClient.invalidateQueries({ queryKey: ['events'] });
        } catch (err) {
            setCleanupConfirmOpen(false);
            setCleanupError(err instanceof Error ? err.message : 'Workspace cleanup failed.');
        } finally {
            setCleanupPending(false);
        }
    }

    const projects = projectsQuery.data ?? [];
    const workspaces = workspacesQuery.data ?? [];

    return (
        <TerminalShell
            routePath="/projects"
            activeNav="projects"
            health={healthQuery.data}
            runtime={runtimeQuery.data}
            modeLabel="PROJECTS"
            footerCounters={[
                `${String(projects.length)} projects`,
                `${String(workspaces.length)} workspaces`,
            ]}
            onEmergencyStopComplete={() => {
                void queryClient.invalidateQueries({ queryKey: ['health'] });
            }}
        >
            <section>
                <div className="dc-rule-title">── register project ──</div>
                <form
                    onSubmit={(event) => {
                        void handleRegisterProject(event);
                    }}
                    className="dc-box dc-flex-col dc-gap-10"
                >
                    <div className="dc-col-2">
                        <label className="dc-flex-col dc-gap-4">
                            <span className="dc-dim">project name (optional)</span>
                            <input
                                type="text"
                                className="dc-input dc-input-sm"
                                placeholder="e.g. auth-service"
                                value={name}
                                onChange={(event) => {
                                    setName(event.target.value);
                                }}
                            />
                        </label>
                        <label className="dc-flex-col dc-gap-4">
                            <span className="dc-dim">default base ref</span>
                            <input
                                type="text"
                                className="dc-input dc-input-sm"
                                value={defaultBaseRef}
                                onChange={(event) => {
                                    setDefaultBaseRef(event.target.value);
                                }}
                            />
                        </label>
                    </div>
                    <div className="dc-col-2">
                        <label className="dc-flex-col dc-gap-4">
                            <span className="dc-dim">canonical repository path</span>
                            <input
                                type="text"
                                className="dc-input dc-input-sm"
                                placeholder="/path/to/local/git-repo"
                                value={repoPath}
                                onChange={(event) => {
                                    setRepoPath(event.target.value);
                                }}
                            />
                        </label>
                        <label className="dc-flex-col dc-gap-4">
                            <span className="dc-dim">approval profile</span>
                            <select
                                className="dc-select dc-input-sm"
                                value={approvalProfile}
                                onChange={(event) => {
                                    const val = event.target.value;
                                    if (
                                        val === 'strict' ||
                                        val === 'balanced' ||
                                        val === 'autonomous-readonly'
                                    ) {
                                        setApprovalProfile(val);
                                    }
                                }}
                            >
                                <option value="strict">strict</option>
                                <option value="balanced">balanced</option>
                                <option value="autonomous-readonly">autonomous-readonly</option>
                            </select>
                        </label>
                    </div>
                    <div>
                        <button
                            type="submit"
                            className="dc-btn-primary"
                            disabled={registerPending || repoPath.trim().length === 0}
                        >
                            {registerPending ? '[ registering... ]' : '[ register project ]'}
                        </button>
                    </div>
                    {formError !== null ? (
                        <div className="dc-alert-inverse" role="alert">
                            <b>[ERROR]</b> {formError}
                        </div>
                    ) : null}
                </form>
            </section>

            <section>
                <div className="dc-rule-title">── registered projects ──</div>
                {trustError !== null ? (
                    <div className="dc-alert-inverse dc-mb-8" role="alert">
                        <b>[ERROR]</b> {trustError}
                    </div>
                ) : null}
                {projectsQuery.isLoading ? (
                    <div className="dc-dim">loading projects...</div>
                ) : projects.length === 0 ? (
                    <div className="dc-box dc-dim">no projects registered.</div>
                ) : (
                    <div className="dc-table-wrap">
                        <table className="dc-table">
                            <thead>
                                <tr>
                                    <th>PROJECT</th>
                                    <th>CANONICAL ROOT</th>
                                    <th>BASE REF</th>
                                    <th>PROFILE</th>
                                    <th>EXEC TRUST</th>
                                    <th>TRUST STATUS</th>
                                </tr>
                            </thead>
                            <tbody>
                                {projects.map((project) => (
                                    <tr key={project.id}>
                                        <td>{project.name}</td>
                                        <td className="dc-dim">{project.canonicalRoot}</td>
                                        <td>{project.defaultBaseRef}</td>
                                        <td>{project.approvalProfile}</td>
                                        <td>{project.executionTrust}</td>
                                        <td>
                                            {project.trustStatus === 'trusted' ? (
                                                <StateGlyph state="COMPLETED" label="TRUSTED" />
                                            ) : (
                                                <button
                                                    type="button"
                                                    className="dc-btn-secondary"
                                                    onClick={() => {
                                                        setTrustTarget(project);
                                                    }}
                                                >
                                                    [ trust project ]
                                                </button>
                                            )}
                                        </td>
                                    </tr>
                                ))}
                            </tbody>
                        </table>
                    </div>
                )}
            </section>

            <section>
                <div className="dc-rule-title">── managed worktrees ──</div>
                {cleanupMessage !== null ? (
                    <div className="dc-box dc-mb-8">{cleanupMessage}</div>
                ) : null}
                {cleanupError !== null ? (
                    <div className="dc-alert-inverse dc-mb-8" role="alert">
                        <b>[CLEANUP ERROR]</b> {cleanupError}
                    </div>
                ) : null}
                {cleanupPreview !== null ? (
                    <div className="dc-box dc-flex-col dc-gap-8 dc-mb-8">
                        <div>
                            <b>cleanup preview: {cleanupPreview.workspaceId}</b> · state{' '}
                            {cleanupPreview.state}
                        </div>
                        <div className="dc-dim">
                            dirty files: {String(cleanupPreview.dirtyPaths.length)} · unmerged
                            commits: {String(cleanupPreview.unmergedCommitsCount)} · force confirm:{' '}
                            {cleanupPreview.requiresForceConfirm ? 'required' : 'no'}
                        </div>
                        {cleanupPreview.dirtyPaths.length > 0 ? (
                            <pre className="dc-pre-plain">
                                {cleanupPreview.dirtyPaths.join('\n')}
                            </pre>
                        ) : null}
                        {cleanupPreview.blockedReason ? (
                            <div className="dc-accent">{cleanupPreview.blockedReason}</div>
                        ) : null}
                        <div className="dc-flex-row dc-gap-8">
                            <button
                                type="button"
                                className="dc-btn-primary"
                                disabled={cleanupPending}
                                onClick={() => {
                                    setCleanupConfirmOpen(true);
                                }}
                            >
                                [ confirm cleanup ]
                            </button>
                            <button
                                type="button"
                                className="dc-btn-secondary"
                                onClick={() => {
                                    setCleanupPreview(null);
                                }}
                            >
                                [ dismiss ]
                            </button>
                        </div>
                    </div>
                ) : null}
                {workspacesQuery.isLoading ? (
                    <div className="dc-dim">loading workspaces...</div>
                ) : workspaces.length === 0 ? (
                    <div className="dc-box dc-dim">no managed worktrees created yet.</div>
                ) : (
                    <div className="dc-table-wrap">
                        <table className="dc-table">
                            <thead>
                                <tr>
                                    <th>WORKSPACE</th>
                                    <th>BRANCH</th>
                                    <th>BASE SHA</th>
                                    <th>PATH</th>
                                    <th>STATE</th>
                                    <th>ACTIONS</th>
                                </tr>
                            </thead>
                            <tbody>
                                {workspaces.map((ws) => (
                                    <tr key={ws.id}>
                                        <td>{ws.id}</td>
                                        <td>{ws.branchRef}</td>
                                        <td>{ws.baseSha.slice(0, 7)}</td>
                                        <td className="dc-dim">{ws.canonicalPath}</td>
                                        <td>
                                            {ws.state === 'QUARANTINED' ? (
                                                <span className="dc-alert-inverse">
                                                    [QUARANTINED]
                                                </span>
                                            ) : (
                                                <span>{ws.state}</span>
                                            )}
                                        </td>
                                        <td>
                                            {ws.state !== 'REMOVED' ? (
                                                <button
                                                    type="button"
                                                    className="dc-btn-secondary dc-btn-sm"
                                                    disabled={cleanupPending}
                                                    onClick={() => {
                                                        void handleCleanupPreview(ws.id);
                                                    }}
                                                >
                                                    [ cleanup preview ]
                                                </button>
                                            ) : (
                                                <span className="dc-dim">—</span>
                                            )}
                                        </td>
                                    </tr>
                                ))}
                            </tbody>
                        </table>
                    </div>
                )}
            </section>

            <ConfirmDialog
                open={cleanupConfirmOpen}
                title={`Remove workspace ${cleanupPreview?.workspaceId ?? ''}?`}
                scopeDetail={`Dirty paths: ${String(cleanupPreview?.dirtyPaths.length ?? 0)}, unmerged commits: ${String(cleanupPreview?.unmergedCommitsCount ?? 0)}. Ownership-verified cleanup removes the worktree and branch.`}
                confirmLabel="[ confirm cleanup ]"
                isPending={cleanupPending}
                onConfirm={() => {
                    void handleConfirmCleanup();
                }}
                onCancel={() => {
                    setCleanupConfirmOpen(false);
                }}
            />

            <ConfirmDialog
                open={trustTarget !== null}
                title={`Grant explicit trust to ${trustTarget?.name ?? ''}?`}
                scopeDetail={`Path: ${trustTarget?.canonicalRoot ?? ''}. Required before Diacheirisi creates isolated worktrees or reads repo configuration.`}
                confirmLabel="[ confirm trust ]"
                isPending={trustPending}
                onConfirm={() => {
                    void handleConfirmTrust();
                }}
                onCancel={() => {
                    setTrustTarget(null);
                }}
            />
        </TerminalShell>
    );
}
