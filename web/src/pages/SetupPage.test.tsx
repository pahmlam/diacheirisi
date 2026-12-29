import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { type Project } from '../lib/types';
import {
    buildHealthFixture,
    buildRuntimeFixture,
    extractRequestUrl,
    jsonResponse,
    renderWithProviders,
} from '../TestUtils';
import { SetupPage } from './SetupPage';

const PROJECTS_FIXTURE: Project[] = [
    {
        id: 'proj_01',
        repoIdentity: 'repo_01',
        canonicalRoot: '/tmp/web-client',
        name: 'web-client',
        trustStatus: 'untrusted',
        executionTrust: 'none',
        approvalProfile: 'strict',
        defaultBaseRef: 'main',
        revision: 1,
        createdAt: '2026-12-22T09:00:00Z',
        updatedAt: '2026-12-22T09:00:00Z',
    },
];

describe('SetupPage', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('renders doctor output, stdio-child restart warning, capability matrix, and untrusted project action', async () => {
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
                if (url === '/api/v1/projects') {
                    return Promise.resolve(jsonResponse({ projects: PROJECTS_FIXTURE }));
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<SetupPage />, '/setup');

        expect(await screen.findByText(/codex runtime/)).toBeInTheDocument();
        expect(
            screen.getByText(
                '! In stdio-child mode, restarting Diacheirisi stops running agents. Turns are reconciled on start.',
            ),
        ).toBeInTheDocument();
        expect(screen.getByText('native subagent events')).toBeInTheDocument();
        expect(screen.getByText('[unsupported]')).toBeInTheDocument();
        expect(screen.getByRole('button', { name: '[ review config & trust ]' })).toBeEnabled();
    });

    it('closes ConfirmDialog and displays error alert when trust fails with 403 POLICY_DENIED', async () => {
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
                    return Promise.resolve(jsonResponse({ projects: PROJECTS_FIXTURE }));
                }
                if (url === '/api/v1/projects/proj_01/trust' && init?.method === 'POST') {
                    return Promise.resolve(
                        jsonResponse(
                            {
                                error: {
                                    code: 'POLICY_DENIED',
                                    message: 'Trust change denied by policy',
                                    correlationId: 'cor_1',
                                    retryable: false,
                                    details: {},
                                },
                            },
                            403,
                        ),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<SetupPage />, '/setup');

        fireEvent.click(await screen.findByRole('button', { name: '[ review config & trust ]' }));
        expect(
            screen.getByRole('dialog', { name: 'Trust project web-client?' }),
        ).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: '[ confirm trust ]' }));

        await waitFor(() => {
            expect(
                screen.queryByRole('dialog', { name: 'Trust project web-client?' }),
            ).not.toBeInTheDocument();
        });
        expect(await screen.findByRole('alert')).toHaveTextContent('Trust change denied by policy');
    });

    it('renders Phase 4 capabilities including [off] state with settings link and detached-socket doctor status', async () => {
        vi.stubGlobal(
            'fetch',
            vi.fn((input: RequestInfo | URL) => {
                const url = extractRequestUrl(input);
                if (url === '/api/v1/health') {
                    return Promise.resolve(jsonResponse(buildHealthFixture()));
                }
                if (url === '/api/v1/runtime') {
                    return Promise.resolve(
                        jsonResponse(
                            buildRuntimeFixture({
                                hostMode: 'detached-socket',
                                capabilities: {
                                    'host.detachedSocket': {
                                        name: 'detached runtime host',
                                        state: 'supported',
                                        reason: 'RFC 6455 UDS on Linux',
                                        experimental: true,
                                    },
                                    'sessions.imported': {
                                        name: 'imported sessions',
                                        state: 'supported',
                                        reason: 'thread/list + thread/read',
                                        experimental: false,
                                    },
                                    'sessions.observed': {
                                        name: 'observed sessions',
                                        state: 'off',
                                        reason: 'log watcher (opt-in)',
                                        experimental: true,
                                    },
                                    'nativeDelegation.enforceLimits': {
                                        name: 'native delegation limits',
                                        state: 'supported',
                                        reason: 'agents.max_depth',
                                        experimental: false,
                                    },
                                    'notifications.os': {
                                        name: 'os notifications',
                                        state: 'off',
                                        reason: 'opt-in disabled',
                                        experimental: false,
                                    },
                                },
                            }),
                        ),
                    );
                }
                if (url === '/api/v1/projects') {
                    return Promise.resolve(jsonResponse({ projects: [] }));
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<SetupPage />, '/setup');

        expect(
            await screen.findByText(/detached-socket — agents survive daemon restart/),
        ).toBeInTheDocument();
        expect(screen.getByText('detached runtime host')).toBeInTheDocument();
        expect(screen.getByText('imported sessions')).toBeInTheDocument();
        expect(screen.getByText('observed sessions')).toBeInTheDocument();
        expect(screen.getByText('native delegation limits')).toBeInTheDocument();
        expect(screen.getByText('os notifications')).toBeInTheDocument();
        expect(screen.getAllByText('[off]').length).toBeGreaterThanOrEqual(2);
        expect(
            screen.getAllByRole('link', { name: 'enable in settings' }).length,
        ).toBeGreaterThanOrEqual(2);
    });
});
