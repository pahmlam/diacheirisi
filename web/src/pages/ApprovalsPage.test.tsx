import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { type ApprovalRecord } from '../lib/types';
import {
    buildHealthFixture,
    buildRuntimeFixture,
    extractRequestUrl,
    jsonResponse,
    renderWithProviders,
} from '../TestUtils';
import { ApprovalsPage } from './ApprovalsPage';

const APPROVALS_FIXTURE: ApprovalRecord[] = [
    {
        id: 'apr_01',
        connectionGeneration: 2,
        nativeRequestId: 'req_01',
        occurrenceId: 'occ_01',
        threadId: 'thr_01',
        turnId: 'trn_03',
        itemId: 'itm_01',
        method: 'item/commandExecution/requestApproval',
        command: 'npm install jsonwebtoken',
        cwd: '/managed/worktrees/task-api-a1',
        availableDecisions: ['allow_once', 'deny'],
        state: 'PENDING',
        decision: null,
        policyDecisionId: 'pol_01',
        reason: null,
        expiresAt: null,
        createdAt: '2026-12-22T09:42:00Z',
        resolvedAt: null,
    },
    {
        id: 'apr_02',
        connectionGeneration: 2,
        nativeRequestId: 'req_02',
        occurrenceId: 'occ_02',
        threadId: 'thr_02',
        turnId: 'trn_01',
        itemId: 'itm_02',
        method: 'item/fileChange/requestApproval',
        command: '004_users.sql',
        cwd: '/managed/worktrees/task-db-a1',
        availableDecisions: ['allow_once', 'deny'],
        state: 'PENDING',
        decision: null,
        policyDecisionId: 'pol_02',
        reason: null,
        expiresAt: null,
        createdAt: '2026-12-22T09:38:00Z',
        resolvedAt: null,
    },
    {
        id: 'apr_00',
        connectionGeneration: 2,
        nativeRequestId: 'req_00',
        occurrenceId: 'occ_00',
        threadId: 'thr_01',
        turnId: 'trn_02',
        itemId: 'itm_00',
        method: 'item/commandExecution/requestApproval',
        command: 'pnpm test auth',
        cwd: '/managed/worktrees/task-api-a1',
        availableDecisions: ['allow_once', 'deny'],
        state: 'RESOLVED',
        decision: 'allow_once',
        policyDecisionId: 'pol_00',
        reason: 'ok',
        expiresAt: null,
        createdAt: '2026-12-22T09:20:00Z',
        resolvedAt: '2026-12-22T09:20:05Z',
    },
];

describe('ApprovalsPage', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('renders disabled session grant with reason and supports j/k navigation and a/d shortcuts', async () => {
        const decisionCalls: Array<{ url: string; body: string }> = [];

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
                if (url === '/api/v1/approvals') {
                    return Promise.resolve(jsonResponse({ approvals: APPROVALS_FIXTURE }));
                }
                if (url.startsWith('/api/v1/events')) {
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 18204, nextCursor: null, events: [] }),
                    );
                }
                if (url.endsWith('/decision') && init?.method === 'POST') {
                    decisionCalls.push({
                        url,
                        body: typeof init.body === 'string' ? init.body : '',
                    });
                    return Promise.resolve(
                        jsonResponse({
                            approval: {
                                ...APPROVALS_FIXTURE[0],
                                state: 'RESOLVED',
                                decision: 'deny',
                            },
                        }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<ApprovalsPage />, '/approvals');

        expect(await screen.findByText('$ npm install jsonwebtoken')).toBeInTheDocument();
        expect(screen.getByRole('button', { name: 'allow for session' })).toBeDisabled();
        expect(
            screen.getByText('session grant disabled: allowPersistentPermissionGrant = false'),
        ).toBeInTheDocument();

        // Press 'j' to move selection to second pending approval.
        fireEvent.keyDown(window, { key: 'j' });
        expect(
            await screen.findByText('approval apr_02 · item/fileChange/requestApproval'),
        ).toBeInTheDocument();

        // Press 'k' to return to first pending approval, then 'd' to deny.
        fireEvent.keyDown(window, { key: 'k' });
        expect(await screen.findByText('$ npm install jsonwebtoken')).toBeInTheDocument();

        fireEvent.keyDown(window, { key: 'd' });

        await waitFor(() => {
            expect(decisionCalls).toHaveLength(1);
        });
        expect(decisionCalls[0]?.url).toBe('/api/v1/approvals/apr_01/decision');
        expect(JSON.parse(decisionCalls[0]?.body ?? '{}')).toEqual({
            decision: 'deny',
            reason: '',
        });
    });

    it('does not trigger allow_once on Ctrl+a, Cmd+a, Alt+a, or contentEditable targets', async () => {
        const decisionCalls: string[] = [];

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
                if (url === '/api/v1/approvals') {
                    return Promise.resolve(jsonResponse({ approvals: APPROVALS_FIXTURE }));
                }
                if (url.startsWith('/api/v1/events')) {
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 18204, nextCursor: null, events: [] }),
                    );
                }
                if (url.endsWith('/decision') && init?.method === 'POST') {
                    decisionCalls.push(url);
                    return Promise.resolve(jsonResponse({ approval: APPROVALS_FIXTURE[0] }));
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<ApprovalsPage />, '/approvals');
        expect(await screen.findByText('$ npm install jsonwebtoken')).toBeInTheDocument();

        fireEvent.keyDown(window, { key: 'a', ctrlKey: true });
        fireEvent.keyDown(window, { key: 'a', metaKey: true });
        fireEvent.keyDown(window, { key: 'a', altKey: true });

        const editable = document.createElement('div');
        editable.contentEditable = 'true';
        Object.defineProperty(editable, 'isContentEditable', { value: true });
        document.body.appendChild(editable);
        fireEvent.keyDown(editable, { key: 'a' });
        editable.remove();

        expect(decisionCalls).toHaveLength(0);
    });

    it('renders approvalLoad summary and advisory policy review notice without automatic changes', async () => {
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
                if (url === '/api/v1/approvals') {
                    return Promise.resolve(jsonResponse({ approvals: APPROVALS_FIXTURE }));
                }
                if (url.startsWith('/api/v1/analytics')) {
                    return Promise.resolve(
                        jsonResponse({
                            window: 'today',
                            timezone: 'UTC',
                            scopeLabel: 'all',
                            turnBars: [],
                            excludedPartialCount: 0,
                            excludedUnknownCount: 0,
                            byAgent: [],
                            byRole: [],
                            byTask: [],
                            byRun: [],
                            byProject: [],
                            coverage: {
                                totalPrompts: 0,
                                totalTurns: 0,
                                fullTurns: 0,
                                liveTurns: 0,
                                partialTurns: 0,
                                unknownTurns: 0,
                                notApplicablePrompts: 0,
                                unknownOverlapTurns: 0,
                                isCompleteTotal: true,
                                coverageLabel: 'full',
                                reasons: [],
                            },
                            processMetrics: {
                                queueWaitP50Ms: null,
                                queueWaitP95Ms: null,
                                approvalWaitMedianMs: 1400,
                                approvalWaitMaxMs: 2800,
                                approvalLoad: {
                                    requestsCount: 22,
                                    decidedCount: 22,
                                    allowCount: 21,
                                    denyCount: 1,
                                    allowRate: 0.955,
                                    medianWaitMs: 1400,
                                    maxWaitMs: 2800,
                                    requestsPerRun: 11,
                                    policyReviewSuggested: true,
                                    policyReviewReason: '21/22 approvals allowed under 3s',
                                },
                                retriesCount: 0,
                                gatePassRate: {
                                    numerator: 0,
                                    denominator: 0,
                                    rate: null,
                                    label: 'gate pass rate',
                                },
                                integrationConflictRate: {
                                    numerator: 0,
                                    denominator: 0,
                                    rate: null,
                                    label: 'integration conflicts',
                                },
                                acceptedRatio: {
                                    numerator: 0,
                                    denominator: 0,
                                    rate: null,
                                    label: 'accepted ratio',
                                },
                                rateLimitFiveHourUsedPercent: null,
                                rateLimitFreshnessSeconds: null,
                            },
                        }),
                    );
                }
                if (url.startsWith('/api/v1/events')) {
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 18204, nextCursor: null, events: [] }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<ApprovalsPage />, '/approvals');

        expect(
            await screen.findByText(/load: 22 requests · median 1s · allow 95\.5%/),
        ).toBeInTheDocument();
        expect(screen.getByText('[POLICY REVIEW SUGGESTED]')).toBeInTheDocument();
        expect(screen.getByText(/21\/22 approvals allowed under 3s/)).toBeInTheDocument();
    });

    it('exposes accessible list semantics, keyboard legend, 44px action buttons, and aria-live announcements', async () => {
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
                if (url === '/api/v1/approvals') {
                    return Promise.resolve(jsonResponse({ approvals: APPROVALS_FIXTURE }));
                }
                if (url.startsWith('/api/v1/events')) {
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 18204, nextCursor: null, events: [] }),
                    );
                }
                if (url.endsWith('/decision') && init?.method === 'POST') {
                    return Promise.resolve(
                        jsonResponse({
                            approval: {
                                ...APPROVALS_FIXTURE[1],
                                state: 'RESOLVED',
                                decision: 'allow_once',
                            },
                        }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<ApprovalsPage />, '/approvals');

        expect(
            await screen.findByText('keys: j/k move · a allow once · d deny'),
        ).toBeInTheDocument();
        const list = screen.getByRole('list', { name: 'Pending approval requests' });
        expect(list.querySelectorAll('li')).toHaveLength(2);

        const firstButton = screen.getByRole('button', { name: /npm install jsonwebtoken/ });
        const secondButton = screen.getByRole('button', { name: /004_users\.sql/ });
        expect(firstButton).toHaveAttribute('aria-pressed', 'true');
        expect(firstButton).toHaveAttribute('aria-current', 'true');
        expect(secondButton).toHaveAttribute('aria-pressed', 'false');
        expect(secondButton).not.toHaveAttribute('aria-current');

        const allowButton = screen.getByRole('button', { name: '[a] allow once' });
        const denyButton = screen.getByRole('button', { name: '[d] deny' });
        expect(allowButton).toHaveClass('dc-btn-lg');
        expect(denyButton).toHaveClass('dc-btn-lg');
        expect(allowButton).toHaveAttribute('aria-keyshortcuts', 'a');
        expect(denyButton).toHaveAttribute('aria-keyshortcuts', 'd');

        const liveStatus = screen.getByRole('status');
        expect(liveStatus).toHaveAttribute('aria-live', 'polite');
        expect(liveStatus).toHaveTextContent('selected approval apr_01: npm install jsonwebtoken');

        fireEvent.keyDown(window, { key: 'j' });
        expect(secondButton).toHaveAttribute('aria-current', 'true');
        expect(liveStatus).toHaveTextContent('selected approval apr_02: 004_users.sql');

        fireEvent.click(allowButton);
        await waitFor(() => {
            expect(liveStatus).toHaveTextContent(
                'decision allow_once recorded for apr_02 · state RESOLVED',
            );
        });
    });
});
