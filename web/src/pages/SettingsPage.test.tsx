import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import {
    buildHealthFixture,
    buildRuntimeFixture,
    extractRequestUrl,
    jsonResponse,
    renderWithProviders,
} from '../TestUtils';
import { SettingsPage } from './SettingsPage';

function buildSettingsFixture(): Record<string, unknown> {
    return {
        revision: 3,
        config: {
            runtime: {
                binary: 'codex',
                hostMode: 'stdio-child',
                allowObservedSessions: true,
            },
            scheduler: {
                maxActiveManagedAttempts: 3,
                maxActivePerProject: 2,
                leaseTtlSeconds: 60,
            },
            policy: {
                approvalProfile: 'strict',
                defaultExecutionTrust: 'none',
            },
            budget: {
                warnPercent: 80,
                defaultMaxAttempts: 3,
                defaultMaxTurnsPerAttempt: 5,
                defaultMaxWallTimeSeconds: 1800,
                defaultSoftTokenLimit: '80000',
                admissionHeadroomPercent: 10,
            },
            storage: {
                database: 'diacheirisi.sqlite',
                diagnosticsRetentionDays: 7,
                eventRetentionDays: 30,
                auditRetentionDays: 90,
            },
        },
    };
}

describe('SettingsPage', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('strips commas from softTokenLimit before validating and closes ConfirmDialog on 409 error', async () => {
        const validateBodies: Array<Record<string, unknown>> = [];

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
                if (url === '/api/v1/settings' && (init?.method ?? 'GET') === 'GET') {
                    return Promise.resolve(jsonResponse(buildSettingsFixture()));
                }
                if (url === '/api/v1/settings/validate' && init?.method === 'POST') {
                    const parsed = JSON.parse(typeof init.body === 'string' ? init.body : '{}') as {
                        config: Record<string, unknown>;
                    };
                    validateBodies.push(parsed.config);
                    return Promise.resolve(jsonResponse({ valid: true, errors: [], diffs: [] }));
                }
                if (url === '/api/v1/settings' && init?.method === 'PATCH') {
                    return Promise.resolve(
                        jsonResponse(
                            {
                                error: {
                                    code: 'STALE_VERSION',
                                    message: 'Revision mismatch (STALE_VERSION)',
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

        renderWithProviders(<SettingsPage />, '/settings');

        const limitInput = await screen.findByLabelText(/soft token limit \/ task/);
        fireEvent.change(limitInput, { target: { value: '120,000' } });
        fireEvent.click(screen.getByRole('button', { name: '[ validate ]' }));

        await waitFor(() => {
            expect(validateBodies).toHaveLength(1);
        });
        expect(validateBodies[0]?.['budget']).toMatchObject({
            defaultSoftTokenLimit: '120000',
        });

        fireEvent.click(screen.getByRole('button', { name: '[ apply ]' }));
        expect(screen.getByRole('dialog', { name: 'Apply global settings?' })).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: '[ confirm apply ]' }));

        await waitFor(() => {
            expect(
                screen.queryByRole('dialog', { name: 'Apply global settings?' }),
            ).not.toBeInTheDocument();
        });
        expect(await screen.findByRole('alert')).toHaveTextContent(
            'Revision mismatch (STALE_VERSION)',
        );
    });

    it('supports Phase 4 hostMode, allowObservedSessions, osNotificationsEnabled, multiAgent.defaultMode, and snooze toggle', async () => {
        const validateBodies: Array<Record<string, unknown>> = [];
        const snoozeCalls: number[] = [];

        vi.stubGlobal(
            'fetch',
            vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
                const url = extractRequestUrl(input);
                if (url === '/api/v1/health') {
                    return Promise.resolve(jsonResponse(buildHealthFixture()));
                }
                if (url === '/api/v1/runtime') {
                    return Promise.resolve(
                        jsonResponse(
                            buildRuntimeFixture({
                                capabilities: {
                                    'host.detachedSocket': {
                                        name: 'detached runtime host',
                                        state: 'supported',
                                        reason: 'Linux UDS supported',
                                        experimental: true,
                                    },
                                },
                            }),
                        ),
                    );
                }
                if (url === '/api/v1/notifications') {
                    return Promise.resolve(
                        jsonResponse({
                            osNotificationsEnabled: false,
                            capabilityState: 'off',
                            snoozedUntil: null,
                            openCriticalCount: 0,
                            recentNotifications: [],
                        }),
                    );
                }
                if (url === '/api/v1/notifications/snooze' && init?.method === 'POST') {
                    const parsed = JSON.parse(typeof init.body === 'string' ? init.body : '{}') as {
                        minutes: number;
                    };
                    snoozeCalls.push(parsed.minutes);
                    return Promise.resolve(
                        jsonResponse({
                            osNotificationsEnabled: true,
                            capabilityState: 'supported',
                            snoozedUntil: '2026-12-28T11:00:00Z',
                            openCriticalCount: 0,
                            recentNotifications: [],
                        }),
                    );
                }
                if (url === '/api/v1/settings' && (init?.method ?? 'GET') === 'GET') {
                    return Promise.resolve(
                        jsonResponse({
                            revision: 4,
                            config: {
                                ...(buildSettingsFixture()['config'] as Record<string, unknown>),
                                monitoring: { osNotificationsEnabled: false },
                                multiAgent: {
                                    defaultMode: 'external',
                                    nativeDelegationDefault: false,
                                    maxNativeConcurrentThreadsPerSession: 2,
                                    maxNativeDepth: 1,
                                },
                            },
                        }),
                    );
                }
                if (url === '/api/v1/settings/validate' && init?.method === 'POST') {
                    const parsed = JSON.parse(typeof init.body === 'string' ? init.body : '{}') as {
                        config: Record<string, unknown>;
                    };
                    validateBodies.push(parsed.config);
                    return Promise.resolve(jsonResponse({ valid: true, errors: [], diffs: [] }));
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<SettingsPage />, '/settings');

        const hostModeSelect = await screen.findByLabelText('host mode');
        fireEvent.change(hostModeSelect, { target: { value: 'detached-socket' } });
        fireEvent.change(screen.getByLabelText('observed sessions'), {
            target: { value: 'off' },
        });
        fireEvent.change(screen.getByLabelText('multi-agent default'), {
            target: { value: 'hybrid' },
        });
        fireEvent.change(screen.getByLabelText('os notifications'), {
            target: { value: 'enabled' },
        });

        fireEvent.click(screen.getByRole('button', { name: '[ validate ]' }));
        await waitFor(() => {
            expect(validateBodies).toHaveLength(1);
        });
        expect(validateBodies[0]).toMatchObject({
            runtime: {
                hostMode: 'detached-socket',
                allowObservedSessions: false,
            },
            monitoring: {
                osNotificationsEnabled: true,
            },
            multiAgent: {
                defaultMode: 'hybrid',
            },
        });

        fireEvent.click(screen.getByRole('button', { name: '[ snooze 60m ]' }));
        await waitFor(() => {
            expect(snoozeCalls).toEqual([60]);
        });
    });

    it('lists backups, creates backup via POST /api/v1/backups, previews/confirms retention prune, and keeps restore disabled', async () => {
        const backupRequests: Array<{ headers: HeadersInit | undefined }> = [];
        const prunePayloads: Array<{ dryRun: boolean }> = [];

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
                if (url === '/api/v1/settings' && (init?.method ?? 'GET') === 'GET') {
                    return Promise.resolve(jsonResponse(buildSettingsFixture()));
                }
                if (url.startsWith('/api/v1/backups') && (init?.method ?? 'GET') === 'GET') {
                    return Promise.resolve(
                        jsonResponse({
                            backups: [
                                {
                                    id: 'bkp_01',
                                    backupPath: '/tmp/data/backups/backup-old',
                                    manifestSha256: 'sha_old',
                                    dbSha256: 'db_old',
                                    schemaVersion: 5,
                                    artifactCount: 2,
                                    totalBytes: 2048,
                                    createdBy: 'cli',
                                    createdAt: '2026-12-28T09:00:00Z',
                                },
                            ],
                        }),
                    );
                }
                if (url === '/api/v1/backups' && init?.method === 'POST') {
                    backupRequests.push({ headers: init.headers });
                    return Promise.resolve(
                        jsonResponse(
                            {
                                id: 'bkp_02',
                                backupPath: '/tmp/data/backups/backup-new',
                                manifestSha256: 'sha256_manifest_new',
                                dbSha256: 'sha256_db_new',
                                schemaVersion: 5,
                                artifactCount: 4,
                                totalBytes: 4096,
                                createdBy: 'web-operator',
                                createdAt: '2026-12-29T03:00:00Z',
                            },
                            201,
                        ),
                    );
                }
                if (url === '/api/v1/retention/prune' && init?.method === 'POST') {
                    const parsed = JSON.parse(typeof init.body === 'string' ? init.body : '{}') as {
                        dryRun: boolean;
                    };
                    prunePayloads.push({ dryRun: parsed.dryRun });
                    return Promise.resolve(
                        jsonResponse({
                            exportPath: parsed.dryRun ? null : '/tmp/data/exports/prune-01.json',
                            exportSha256: parsed.dryRun ? null : 'sha256_export_01',
                            prunedEvents: 12,
                            prunedItems: 3,
                            prunedDiagnostics: 2,
                            prunedAuditEntries: 4,
                            prunedArtifacts: 1,
                            preservedActiveCount: 5,
                            minRetainedSeq: 100,
                            dryRun: parsed.dryRun,
                        }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        renderWithProviders(<SettingsPage />, '/settings');

        expect(await screen.findByText('/tmp/data/backups/backup-old')).toBeInTheDocument();

        const restoreButton = screen.getByRole('button', { name: 'restore...' });
        expect(restoreButton).toBeDisabled();
        expect(
            screen.getByText('restore requires offline CLI: diacheirisi restore <backup_dir>'),
        ).toBeInTheDocument();

        fireEvent.click(screen.getByRole('button', { name: '[ backup now ]' }));
        await waitFor(() => {
            expect(backupRequests).toHaveLength(1);
        });
        const reqHeaders = backupRequests[0]?.headers as Record<string, string> | undefined;
        expect(reqHeaders?.['Idempotency-Key']).toBeTruthy();
        expect(await screen.findByText(/\[BACKUP CREATED\]/)).toBeInTheDocument();
        expect(screen.getByText(/path: \/tmp\/data\/backups\/backup-new/)).toBeInTheDocument();
        expect(screen.getByText(/manifest sha256: sha256_manifest_new/)).toBeInTheDocument();

        fireEvent.click(screen.getByRole('button', { name: '[ preview prune ]' }));
        await waitFor(() => {
            expect(prunePayloads).toEqual([{ dryRun: true }]);
        });
        expect(await screen.findByText(/\[PRUNE PREVIEW\]/)).toBeInTheDocument();
        expect(
            screen.getByText(/events 12 · items 3 · diagnostics 2 · audit 4 · artifacts 1/),
        ).toBeInTheDocument();

        fireEvent.click(screen.getByRole('button', { name: '[ prune now ]' }));
        expect(
            screen.getByRole('dialog', { name: 'Execute retention prune?' }),
        ).toBeInTheDocument();
        fireEvent.click(screen.getByRole('button', { name: '[ confirm prune ]' }));

        await waitFor(() => {
            expect(prunePayloads).toEqual([{ dryRun: true }, { dryRun: false }]);
        });
        expect(await screen.findByText(/\[PRUNE COMPLETED\]/)).toBeInTheDocument();
        expect(
            screen.getByText(/export: \/tmp\/data\/exports\/prune-01\.json/),
        ).toBeInTheDocument();
    });
});
