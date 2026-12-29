import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { type Project, type WorkspaceSummary } from '../lib/types';
import {
    buildHealthFixture,
    buildRuntimeFixture,
    extractRequestUrl,
    jsonResponse,
    renderWithProviders,
} from '../TestUtils';
import { ProjectsPage } from './ProjectsPage';

const WORKSPACE_FIXTURE: WorkspaceSummary = {
    id: 'ws_01',
    projectId: 'proj_01',
    ownerAttemptId: 'att_01',
    ownerRunId: 'run_01',
    kind: 'git-worktree',
    canonicalPath: '/tmp/worktrees/ws_01',
    branchRef: 'diacheirisi/run_01/task_01',
    baseSha: 'a4f9e2100000',
    candidateSha: 'e51b7c900000',
    state: 'CANDIDATE',
    createdAt: '2026-12-22T09:00:00Z',
    updatedAt: '2026-12-22T09:10:00Z',
};
const UNTRUSTED_PROJECT: Project = {
    id: 'proj_01',
    repoIdentity: 'repo_01',
    canonicalRoot: '/tmp/repo',
    name: 'auth-service',
    trustStatus: 'untrusted',
    executionTrust: 'none',
    approvalProfile: 'strict',
    defaultBaseRef: 'main',
    revision: 1,
    createdAt: '2026-12-22T09:00:00Z',
    updatedAt: '2026-12-22T09:00:00Z',
};

describe('ProjectsPage', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('closes ConfirmDialog and displays error alert when trust fails with 409 STALE_VERSION', async () => {
        vi.stubGlobal(
            'fetch',
            vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
                const url = extractRequestUrl(input);
                if (url === '/api/v1/health') {
                    return Promise.resolve(jsonResponse(buildHealthFixture()));
                }
                if (url === '/api/v1/runtime') {
                    return Promise.resolve(jsonResponse(buildRuntimeFixture()));
                }
                if (url === '/api/v1/projects') {
                    return Promise.resolve(jsonResponse({ projects: [UNTRUSTED_PROJECT] }));
                }
                if (url === '/api/v1/workspaces') {
                    return Promise.resolve(jsonResponse({ workspaces: [] }));
                }
                if (url === '/api/v1/projects/proj_01/trust' && init?.method === 'POST') {
                    return Promise.resolve(
                        jsonResponse(
                            {
                                error: {
                                    code: 'STALE_VERSION',
                                    message: 'Project revision changed (STALE_VERSION)',
                                    correlationId: 'cor_1',
                                    retryable: false,
                                    details: {},
                                },
                            },
                            409,
                        ),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<ProjectsPage />, '/projects');

        fireEvent.click(await screen.findByRole('button', { name: '[ trust project ]' }));
        expect(
            screen.getByRole('dialog', { name: 'Grant explicit trust to auth-service?' }),
        ).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: '[ confirm trust ]' }));

        await waitFor(() => {
            expect(
                screen.queryByRole('dialog', { name: 'Grant explicit trust to auth-service?' }),
            ).not.toBeInTheDocument();
        });
        expect(await screen.findByRole('alert')).toHaveTextContent(
            'Project revision changed (STALE_VERSION)',
        );
    });

    it('previews dirty/unmerged workspace cleanup and requires explicit confirmation before deleting (AC-15)', async () => {
        const cleanupCalls: Array<{
            preview: boolean;
            confirmDirty: boolean;
            deleteBranch: boolean;
        }> = [];

        vi.stubGlobal(
            'fetch',
            vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
                const url = extractRequestUrl(input);
                if (url === '/api/v1/health') {
                    return Promise.resolve(jsonResponse(buildHealthFixture()));
                }
                if (url === '/api/v1/runtime') {
                    return Promise.resolve(jsonResponse(buildRuntimeFixture()));
                }
                if (url === '/api/v1/projects') {
                    return Promise.resolve(
                        jsonResponse({
                            projects: [{ ...UNTRUSTED_PROJECT, trustStatus: 'trusted' }],
                        }),
                    );
                }
                if (url === '/api/v1/workspaces') {
                    return Promise.resolve(jsonResponse({ workspaces: [WORKSPACE_FIXTURE] }));
                }
                if (url === '/api/v1/workspaces/ws_01/cleanup' && init?.method === 'POST') {
                    const parsed = JSON.parse(typeof init.body === 'string' ? init.body : '{}') as {
                        preview: boolean;
                        confirmDirty: boolean;
                        deleteBranch: boolean;
                    };
                    cleanupCalls.push(parsed);
                    if (parsed.preview) {
                        return Promise.resolve(
                            jsonResponse({
                                workspaceId: 'ws_01',
                                preview: true,
                                cleaned: false,
                                dirtyPaths: ['src/uncommitted.ts'],
                                unmergedCommitsCount: 1,
                                wouldRemoveBranch: true,
                                requiresForceConfirm: true,
                                blockedReason:
                                    'Dirty files or unmerged commits require confirmation.',
                                state: 'CANDIDATE',
                            }),
                        );
                    }
                    return Promise.resolve(
                        jsonResponse({
                            workspaceId: 'ws_01',
                            preview: false,
                            cleaned: true,
                            dirtyPaths: ['src/uncommitted.ts'],
                            unmergedCommitsCount: 1,
                            wouldRemoveBranch: true,
                            requiresForceConfirm: true,
                            blockedReason: null,
                            state: 'REMOVED',
                        }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<ProjectsPage />, '/projects');

        fireEvent.click(await screen.findByRole('button', { name: '[ cleanup preview ]' }));
        expect(await screen.findByText('cleanup preview: ws_01')).toBeInTheDocument();
        expect(screen.getByText('src/uncommitted.ts')).toBeInTheDocument();
        expect(
            screen.getByText('Dirty files or unmerged commits require confirmation.'),
        ).toBeInTheDocument();

        fireEvent.click(screen.getByRole('button', { name: '[ confirm cleanup ]' }));
        expect(screen.getByRole('dialog', { name: 'Remove workspace ws_01?' })).toBeInTheDocument();

        const dialogButtons = screen.getAllByRole('button', { name: '[ confirm cleanup ]' });
        const confirmBtn = dialogButtons[dialogButtons.length - 1];
        if (confirmBtn === undefined) {
            throw new Error('Expected confirm cleanup button in dialog');
        }
        fireEvent.click(confirmBtn);

        await waitFor(() => {
            expect(cleanupCalls).toEqual([
                {
                    preview: true,
                    confirmDirty: false,
                    deleteBranch: false,
                    reason: 'Workspace cleanup preview from Projects UI',
                },
                {
                    preview: false,
                    confirmDirty: true,
                    deleteBranch: true,
                    reason: 'Operator confirmed workspace cleanup in Projects UI',
                },
            ]);
        });
        expect(await screen.findByText('cleaned workspace ws_01 (REMOVED)')).toBeInTheDocument();
    });
});
