import { fireEvent, screen, waitFor } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import {
    buildHealthFixture,
    buildRuntimeFixture,
    jsonResponse,
    renderWithProviders,
} from '../TestUtils';
import { DisabledControl } from './DisabledControl';
import { TerminalShell } from './TerminalShell';

describe('TerminalShell', () => {
    it('always shows E-STOP button, renders disabled control reasons, and cycles accent theme', async () => {
        renderWithProviders(
            <TerminalShell
                routePath="/overview"
                activeNav="overview"
                health={buildHealthFixture()}
                runtime={buildRuntimeFixture()}
                pendingApprovalCount={2}
                latestSeq={18204}
                modeLabel="NORMAL"
            >
                <DisabledControl
                    label="[ disabled action ]"
                    reason="disabled: backend endpoint unavailable in test"
                />
            </TerminalShell>,
            '/overview',
        );

        const estopButton = await screen.findByRole('button', { name: '[ E-STOP ]' });
        expect(estopButton).toBeEnabled();

        const disabledButton = screen.getByRole('button', { name: '[ disabled action ]' });
        expect(disabledButton).toBeDisabled();
        expect(
            screen.getByText('disabled: backend endpoint unavailable in test'),
        ).toBeInTheDocument();

        const themeButton = screen.getByRole('button', { name: 'Switch terminal accent theme' });
        expect(themeButton).toHaveTextContent('[ theme: mono ]');
        fireEvent.click(themeButton);
        expect(themeButton).toHaveTextContent('[ theme: phosphor ]');
        expect(document.documentElement.dataset.accent).toBe('phosphor');
    });

    it('opens confirmation modal before triggering E-STOP', async () => {
        const fetchMock = vi.fn().mockResolvedValue(
            jsonResponse({
                emergencyStopActive: true,
                updatedAt: '2026-12-22T09:45:00Z',
                reason: 'Operator pressed E-STOP in web console',
            }),
        );
        vi.stubGlobal('fetch', fetchMock);

        renderWithProviders(
            <TerminalShell
                routePath="/overview"
                activeNav="overview"
                health={buildHealthFixture()}
                runtime={buildRuntimeFixture()}
                modeLabel="NORMAL"
            >
                <div>content</div>
            </TerminalShell>,
            '/overview',
        );

        const estopButton = await screen.findByRole('button', { name: '[ E-STOP ]' });
        fireEvent.click(estopButton);

        expect(
            screen.getByRole('dialog', { name: 'Trigger global Emergency Stop (E-STOP)?' }),
        ).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: '[ confirm E-STOP ]' }));

        await waitFor(() => {
            expect(fetchMock).toHaveBeenCalledWith(
                '/api/v1/control/emergency-stop',
                expect.objectContaining({ method: 'POST' }),
            );
        });
        await waitFor(() => {
            expect(
                screen.queryByRole('dialog', {
                    name: 'Trigger global Emergency Stop (E-STOP)?',
                }),
            ).not.toBeInTheDocument();
        });
        vi.unstubAllGlobals();
    });

    it('renders persistent [CRITICAL N] inverse header badge even when OS notifications are snoozed', async () => {
        const futureIso = new Date(Date.now() + 30 * 60_000).toISOString();
        vi.stubGlobal(
            'fetch',
            vi.fn((input: RequestInfo | URL) => {
                const url =
                    typeof input === 'string'
                        ? input
                        : input instanceof URL
                          ? input.href
                          : input.url;
                if (url === '/api/v1/notifications') {
                    return Promise.resolve(
                        jsonResponse({
                            osNotificationsEnabled: true,
                            capabilityState: 'supported',
                            snoozedUntil: futureIso,
                            openCriticalCount: 2,
                            recentNotifications: [],
                        }),
                    );
                }
                if (url.startsWith('/api/v1/alerts')) {
                    return Promise.resolve(
                        jsonResponse({
                            alerts: [],
                            riskScore: {
                                score: 45,
                                ruleVersion: 'risk-v1',
                                breakdown: [],
                                unknownCoverage: false,
                                unknownCoverageReasons: [],
                            },
                            openCriticalCount: 2,
                        }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(
            <TerminalShell
                routePath="/overview"
                activeNav="overview"
                health={buildHealthFixture()}
                runtime={buildRuntimeFixture()}
                modeLabel="NORMAL"
            >
                <div>content</div>
            </TerminalShell>,
            '/overview',
        );

        expect(await screen.findByText('[CRITICAL 2]')).toBeInTheDocument();
        expect(screen.getByText('[snoozed]')).toBeInTheDocument();
        vi.unstubAllGlobals();
    });

    it('renders skip-to-main link, sets aria-current="page", and restores focus from E-STOP dialog on Escape', async () => {
        renderWithProviders(
            <TerminalShell
                routePath="/overview"
                activeNav="overview"
                health={buildHealthFixture()}
                runtime={buildRuntimeFixture()}
                modeLabel="NORMAL"
            >
                <div>overview content</div>
            </TerminalShell>,
            '/overview',
        );

        const skipLink = await screen.findByRole('link', { name: 'skip to main content' });
        expect(skipLink).toHaveAttribute('href', '#main-content');
        expect(screen.getByRole('main')).toHaveAttribute('id', 'main-content');

        const activeLink = screen.getByRole('link', { name: />\s*01 overview/ });
        expect(activeLink).toHaveAttribute('aria-current', 'page');
        const inactiveLink = screen.getByRole('link', { name: /04 approvals/ });
        expect(inactiveLink).not.toHaveAttribute('aria-current');

        const estopButton = screen.getByRole('button', { name: '[ E-STOP ]' });
        estopButton.focus();
        fireEvent.click(estopButton);

        const dialog = screen.getByRole('dialog', {
            name: 'Trigger global Emergency Stop (E-STOP)?',
        });
        expect(dialog.contains(document.activeElement)).toBe(true);

        fireEvent.keyDown(window, { key: 'Escape' });
        expect(
            screen.queryByRole('dialog', { name: 'Trigger global Emergency Stop (E-STOP)?' }),
        ).not.toBeInTheDocument();
        expect(document.activeElement).toBe(estopButton);
    });
});
