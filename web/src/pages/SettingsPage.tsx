import { useQuery, useQueryClient } from '@tanstack/react-query';
import { type ReactElement, useEffect, useState } from 'react';

import { ConfirmDialog } from '../components/ConfirmDialog';
import { DisabledControl } from '../components/DisabledControl';
import { TerminalShell } from '../components/TerminalShell';
import {
    applySettings,
    createBackup,
    fetchHealth,
    fetchNotificationsState,
    fetchRuntimeStatus,
    fetchSettings,
    listBackups,
    pruneRetention,
    snoozeNotifications,
    validateSettings,
} from '../lib/api-client';
import { formatEventTime, formatTokenCount } from '../lib/format';
import {
    type BackupRecordView,
    type ConfigDiffItem,
    type RetentionSummaryView,
    type RuntimeHostMode,
} from '../lib/types';

// Renders Screen 10 Settings matching Settings.dc.html and GET/POST/PATCH /api/v1/settings.
export function SettingsPage(): ReactElement {
    const queryClient = useQueryClient();

    const healthQuery = useQuery({ queryKey: ['health'], queryFn: fetchHealth });
    const runtimeQuery = useQuery({ queryKey: ['runtime'], queryFn: fetchRuntimeStatus });
    const settingsQuery = useQuery({ queryKey: ['settings'], queryFn: fetchSettings });
    const notificationsQuery = useQuery({
        queryKey: ['notifications'],
        queryFn: fetchNotificationsState,
        retry: false,
    });
    const backupsQuery = useQuery({
        queryKey: ['backups'],
        queryFn: () => listBackups(10),
        retry: false,
    });

    const settings = settingsQuery.data;
    const cfg = settings?.config;

    const [draft, setDraft] = useState<{
        binary?: string;
        hostMode?: RuntimeHostMode;
        allowObservedSessions?: boolean;
        maxAttempts?: string;
        maxPerProject?: string;
        leaseTtl?: string;
        softTokenLimit?: string;
        warnPercent?: string;
        headroomPercent?: string;
        osNotificationsEnabled?: boolean;
        multiAgentMode?: 'external' | 'native' | 'hybrid';
    }>({});
    const [validationOutput, setValidationOutput] = useState<string | null>(null);
    const [diffs, setDiffs] = useState<ConfigDiffItem[]>([]);
    const [applyConfirmOpen, setApplyConfirmOpen] = useState(false);
    const [applyPending, setApplyPending] = useState(false);
    const [snoozePending, setSnoozePending] = useState(false);
    const [backupPending, setBackupPending] = useState(false);
    const [backupReceipt, setBackupReceipt] = useState<BackupRecordView | null>(null);
    const [pruneConfirmOpen, setPruneConfirmOpen] = useState(false);
    const [prunePending, setPrunePending] = useState(false);
    const [pruneSummary, setPruneSummary] = useState<RetentionSummaryView | null>(null);
    const [actionError, setActionError] = useState<string | null>(null);
    const [nowMs, setNowMs] = useState<number>(() => Date.now());

    useEffect(() => {
        const timer = window.setInterval(() => {
            setNowMs(Date.now());
        }, 15_000);
        return () => {
            window.clearInterval(timer);
        };
    }, []);

    const binary = draft.binary ?? cfg?.runtime?.binary ?? 'codex';
    const hostMode = draft.hostMode ?? cfg?.runtime?.hostMode ?? 'stdio-child';
    const allowObservedSessions =
        draft.allowObservedSessions ?? cfg?.runtime?.allowObservedSessions ?? false;
    const maxAttempts = draft.maxAttempts ?? String(cfg?.scheduler?.maxActiveManagedAttempts ?? 3);
    const maxPerProject = draft.maxPerProject ?? String(cfg?.scheduler?.maxActivePerProject ?? 2);
    const leaseTtl = draft.leaseTtl ?? String(cfg?.scheduler?.leaseTtlSeconds ?? 60);
    const softTokenLimit = draft.softTokenLimit ?? cfg?.budget?.defaultSoftTokenLimit ?? '';
    const warnPercent = draft.warnPercent ?? String(cfg?.budget?.warnPercent ?? 80);
    const headroomPercent =
        draft.headroomPercent ?? String(cfg?.budget?.admissionHeadroomPercent ?? 10);
    const osNotificationsEnabled =
        draft.osNotificationsEnabled ?? cfg?.monitoring?.osNotificationsEnabled ?? false;
    const multiAgentMode = draft.multiAgentMode ?? cfg?.multiAgent?.defaultMode ?? 'external';

    const detachedCapability = runtimeQuery.data?.capabilities?.['host.detachedSocket'];
    const isDetachedSupported = detachedCapability?.state === 'supported';
    const snoozedUntil = notificationsQuery.data?.snoozedUntil ?? null;
    const isSnoozed =
        snoozedUntil !== null &&
        !Number.isNaN(Date.parse(snoozedUntil)) &&
        Date.parse(snoozedUntil) > nowMs;

    // Strips thousands-separator commas and surrounding whitespace from numeric inputs.
    function normalizeNumericInput(raw: string): string {
        return raw.replace(/,/g, '').trim();
    }

    // Builds a nested DiacheirisiConfig patch object matching the backend schema.
    function buildConfigPatch(): Record<string, unknown> {
        const patch: Record<string, unknown> = {
            runtime: {
                binary: binary.trim(),
                hostMode,
                allowObservedSessions,
            },
            scheduler: {
                maxActiveManagedAttempts: Number(normalizeNumericInput(maxAttempts)),
                maxActivePerProject: Number(normalizeNumericInput(maxPerProject)),
                leaseTtlSeconds: Number(normalizeNumericInput(leaseTtl)),
            },
            budget: {
                defaultSoftTokenLimit: normalizeNumericInput(softTokenLimit) || null,
                warnPercent: Number(normalizeNumericInput(warnPercent)),
                admissionHeadroomPercent: Number(normalizeNumericInput(headroomPercent)),
            },
        };
        if (draft.osNotificationsEnabled !== undefined || cfg?.monitoring !== undefined) {
            patch['monitoring'] = {
                osNotificationsEnabled,
            };
        }
        if (draft.multiAgentMode !== undefined || cfg?.multiAgent !== undefined) {
            patch['multiAgent'] = {
                defaultMode: multiAgentMode,
                nativeDelegationDefault:
                    multiAgentMode === 'external'
                        ? false
                        : (cfg?.multiAgent?.nativeDelegationDefault ?? false),
            };
        }
        return patch;
    }

    // Toggles or clears OS notification snooze via POST /api/v1/notifications/snooze.
    async function handleToggleSnooze(): Promise<void> {
        setSnoozePending(true);
        setActionError(null);
        try {
            const nextMinutes = isSnoozed ? 0 : 60;
            const res = await snoozeNotifications(nextMinutes);
            setNowMs(Date.now());
            setValidationOutput(
                res.snoozedUntil
                    ? `[OK] non-critical OS notifications snoozed until ${res.snoozedUntil}`
                    : '[OK] OS notification snooze cleared',
            );
            await queryClient.invalidateQueries({ queryKey: ['notifications'] });
        } catch (err) {
            setActionError(err instanceof Error ? err.message : 'Failed to update snooze.');
        } finally {
            setSnoozePending(false);
        }
    }

    // Runs side-effect-free validation and diff classification via POST /api/v1/settings/validate.
    async function handleValidate(): Promise<void> {
        setActionError(null);
        setValidationOutput(null);
        try {
            const res = await validateSettings(buildConfigPatch());
            setDiffs(res.diffs);
            setValidationOutput(
                res.valid
                    ? `[OK] valid · ${String(res.diffs.length)} pending diffs`
                    : `[INVALID] ${JSON.stringify(res.errors)}`,
            );
        } catch (err) {
            setActionError(err instanceof Error ? err.message : 'Validation request failed.');
        }
    }

    // Applies validated settings with If-Match optimistic revision lock.
    async function handleConfirmApply(): Promise<void> {
        if (settings === undefined) {
            return;
        }
        setApplyPending(true);
        setActionError(null);
        try {
            const saved = await applySettings(
                settings.revision,
                buildConfigPatch(),
                'Updated settings in web console',
            );
            setDraft({});
            setDiffs([]);
            setApplyConfirmOpen(false);
            setValidationOutput(`[OK] applied settings revision ${String(saved.revision)}`);
            await queryClient.invalidateQueries({ queryKey: ['settings'] });
            await queryClient.invalidateQueries({ queryKey: ['health'] });
            await queryClient.invalidateQueries({ queryKey: ['runtime'] });
            await queryClient.invalidateQueries({ queryKey: ['notifications'] });
        } catch (err) {
            setApplyConfirmOpen(false);
            setActionError(err instanceof Error ? err.message : 'Failed to apply settings.');
        } finally {
            setApplyPending(false);
        }
    }

    // Creates a credential-free SQLite + artifact backup bundle via POST /api/v1/backups.
    async function handleCreateBackup(): Promise<void> {
        setBackupPending(true);
        setActionError(null);
        try {
            const record = await createBackup({});
            setBackupReceipt(record);
            await queryClient.invalidateQueries({ queryKey: ['backups'] });
        } catch (err) {
            setActionError(err instanceof Error ? err.message : 'Backup creation failed.');
        } finally {
            setBackupPending(false);
        }
    }

    // Runs a non-destructive retention prune dry-run preview via POST /api/v1/retention/prune.
    async function handlePreviewPrune(): Promise<void> {
        setPrunePending(true);
        setActionError(null);
        try {
            const summary = await pruneRetention({ dryRun: true });
            setPruneSummary(summary);
        } catch (err) {
            setActionError(err instanceof Error ? err.message : 'Retention preview failed.');
        } finally {
            setPrunePending(false);
        }
    }

    // Executes export-before-prune retention cleanup via POST /api/v1/retention/prune.
    async function handleConfirmPrune(): Promise<void> {
        setPrunePending(true);
        setActionError(null);
        try {
            const summary = await pruneRetention({ dryRun: false });
            setPruneSummary(summary);
            setPruneConfirmOpen(false);
            await queryClient.invalidateQueries({ queryKey: ['events'] });
            await queryClient.invalidateQueries({ queryKey: ['analytics'] });
        } catch (err) {
            setPruneConfirmOpen(false);
            setActionError(err instanceof Error ? err.message : 'Retention prune failed.');
        } finally {
            setPrunePending(false);
        }
    }

    return (
        <TerminalShell
            routePath="/settings"
            activeNav="settings"
            health={healthQuery.data}
            runtime={runtimeQuery.data}
            modeLabel="SETTINGS"
            footerCounters={['scope global', cfg?.storage?.database ?? 'diacheirisi.sqlite']}
            contextHeading="# scope"
            contextItems={[{ label: '> global', selected: true }]}
            headerActions={
                <>
                    <span className="dc-dim">
                        config rev {settings ? String(settings.revision) : '—'}
                    </span>
                    <button
                        type="button"
                        className="dc-btn-secondary"
                        disabled={settings === undefined}
                        onClick={() => {
                            void handleValidate();
                        }}
                    >
                        [ validate ]
                    </button>
                    <button
                        type="button"
                        className="dc-btn-primary"
                        disabled={settings === undefined}
                        onClick={() => {
                            setApplyConfirmOpen(true);
                        }}
                    >
                        [ apply ]
                    </button>
                </>
            }
            onEmergencyStopComplete={() => {
                void queryClient.invalidateQueries({ queryKey: ['health'] });
            }}
        >
            <div className="dc-dim">
                tags: <span className="dc-fg">[hot]</span> applies now ·{' '}
                <span className="dc-fg">[drain]</span> applies after active runs settle ·{' '}
                <span className="dc-fg">[locked]</span> invariant, not configurable
            </div>

            {validationOutput !== null ? <div className="dc-box">{validationOutput}</div> : null}
            {actionError !== null ? (
                <div className="dc-alert-inverse" role="alert">
                    <b>[SETTINGS ERROR]</b> {actionError}
                </div>
            ) : null}

            {settingsQuery.isLoading ? (
                <div className="dc-dim">loading settings...</div>
            ) : settingsQuery.isError ? (
                <div className="dc-alert-inverse" role="alert">
                    <b>[ERROR]</b>{' '}
                    {settingsQuery.error instanceof Error
                        ? settingsQuery.error.message
                        : 'Failed to load settings.'}
                </div>
            ) : cfg !== undefined ? (
                <>
                    <div className="dc-col-2">
                        <section className="dc-flex-col dc-gap-8">
                            <div className="dc-dim">── runtime ──</div>
                            <label className="dc-setting-row">
                                <span>binary path</span>
                                <input
                                    type="text"
                                    className="dc-input dc-input-sm"
                                    value={binary}
                                    onChange={(event) => {
                                        setDraft((prev) => ({
                                            ...prev,
                                            binary: event.target.value,
                                        }));
                                    }}
                                />
                                <span className="dc-dim">[drain]</span>
                            </label>
                            <label className="dc-setting-row">
                                <span>host mode</span>
                                <select
                                    aria-label="host mode"
                                    className="dc-select dc-input-sm"
                                    value={hostMode}
                                    onChange={(event) => {
                                        setDraft((prev) => ({
                                            ...prev,
                                            hostMode: event.target.value as RuntimeHostMode,
                                        }));
                                    }}
                                >
                                    <option value="stdio-child">stdio-child</option>
                                    <option value="detached-socket" disabled={!isDetachedSupported}>
                                        {isDetachedSupported
                                            ? 'detached-socket'
                                            : `detached-socket (${detachedCapability?.state ?? 'unsupported'})`}
                                    </option>
                                </select>
                                <span className="dc-dim">
                                    {isDetachedSupported ? '[drain]' : '[locked]'}
                                </span>
                            </label>
                            <label className="dc-setting-row">
                                <span>observed sessions</span>
                                <select
                                    aria-label="observed sessions"
                                    className="dc-select dc-input-sm"
                                    value={allowObservedSessions ? 'read-only' : 'off'}
                                    onChange={(event) => {
                                        setDraft((prev) => ({
                                            ...prev,
                                            allowObservedSessions:
                                                event.target.value === 'read-only',
                                        }));
                                    }}
                                >
                                    <option value="off">off</option>
                                    <option value="read-only">read-only log watcher</option>
                                </select>
                                <span className="dc-dim">[hot]</span>
                            </label>
                            <label className="dc-setting-row">
                                <span>multi-agent default</span>
                                <select
                                    aria-label="multi-agent default"
                                    className="dc-select dc-input-sm"
                                    value={multiAgentMode}
                                    onChange={(event) => {
                                        setDraft((prev) => ({
                                            ...prev,
                                            multiAgentMode: event.target.value as
                                                'external' | 'native' | 'hybrid',
                                        }));
                                    }}
                                >
                                    <option value="external">external</option>
                                    <option value="native">native</option>
                                    <option value="hybrid">hybrid</option>
                                </select>
                                <span className="dc-dim">[drain]</span>
                            </label>
                        </section>

                        <section className="dc-flex-col dc-gap-8">
                            <div className="dc-dim">── scheduler ──</div>
                            <label className="dc-setting-row">
                                <span>max active attempts</span>
                                <input
                                    type="number"
                                    className="dc-input dc-input-sm"
                                    value={maxAttempts}
                                    onChange={(event) => {
                                        setDraft((prev) => ({
                                            ...prev,
                                            maxAttempts: event.target.value,
                                        }));
                                    }}
                                />
                                <span className="dc-dim">[drain]</span>
                            </label>
                            <label className="dc-setting-row">
                                <span>max per project</span>
                                <input
                                    type="number"
                                    className="dc-input dc-input-sm"
                                    value={maxPerProject}
                                    onChange={(event) => {
                                        setDraft((prev) => ({
                                            ...prev,
                                            maxPerProject: event.target.value,
                                        }));
                                    }}
                                />
                                <span className="dc-dim">[drain]</span>
                            </label>
                            <label className="dc-setting-row">
                                <span>lease ttl (s)</span>
                                <input
                                    type="number"
                                    className="dc-input dc-input-sm"
                                    value={leaseTtl}
                                    onChange={(event) => {
                                        setDraft((prev) => ({
                                            ...prev,
                                            leaseTtl: event.target.value,
                                        }));
                                    }}
                                />
                                <span className="dc-dim">[drain]</span>
                            </label>
                        </section>

                        <section className="dc-flex-col dc-gap-8">
                            <div className="dc-dim">── policy ──</div>
                            <div className="dc-setting-row">
                                <span>approval profile</span>
                                <span>{cfg.policy?.approvalProfile ?? 'balanced'}</span>
                                <span className="dc-dim">[hot]</span>
                            </div>
                            <div className="dc-setting-row">
                                <span>default exec trust</span>
                                <span>{cfg.policy?.defaultExecutionTrust ?? 'none'}</span>
                                <span className="dc-dim">[hot]</span>
                            </div>
                            <div className="dc-setting-row dc-dim">
                                <span>persistent grants</span>
                                <span>off — per-project only</span>
                                <span>[locked]</span>
                            </div>
                            <div className="dc-setting-row dc-dim">
                                <span>auto-push / auth fallback</span>
                                <span>never</span>
                                <span>[locked]</span>
                            </div>
                        </section>

                        <section className="dc-flex-col dc-gap-8">
                            <div className="dc-dim">── budget ──</div>
                            <label className="dc-setting-row">
                                <span>soft token limit / task</span>
                                <input
                                    type="text"
                                    className="dc-input dc-input-sm"
                                    placeholder="null"
                                    value={softTokenLimit}
                                    onChange={(event) => {
                                        setDraft((prev) => ({
                                            ...prev,
                                            softTokenLimit: event.target.value,
                                        }));
                                    }}
                                />
                                <span className="dc-dim">[hot]</span>
                            </label>
                            <label className="dc-setting-row">
                                <span>warn at (%)</span>
                                <input
                                    type="number"
                                    className="dc-input dc-input-sm"
                                    value={warnPercent}
                                    onChange={(event) => {
                                        setDraft((prev) => ({
                                            ...prev,
                                            warnPercent: event.target.value,
                                        }));
                                    }}
                                />
                                <span className="dc-dim">[hot]</span>
                            </label>
                            <label className="dc-setting-row">
                                <span>admission headroom (%)</span>
                                <input
                                    type="number"
                                    className="dc-input dc-input-sm"
                                    value={headroomPercent}
                                    onChange={(event) => {
                                        setDraft((prev) => ({
                                            ...prev,
                                            headroomPercent: event.target.value,
                                        }));
                                    }}
                                />
                                <span className="dc-dim">[hot]</span>
                            </label>
                        </section>

                        <section className="dc-flex-col dc-gap-8">
                            <div className="dc-dim">── monitoring &amp; notifications ──</div>
                            <label className="dc-setting-row">
                                <span>os notifications</span>
                                <select
                                    aria-label="os notifications"
                                    className="dc-select dc-input-sm"
                                    value={osNotificationsEnabled ? 'enabled' : 'off'}
                                    onChange={(event) => {
                                        setDraft((prev) => ({
                                            ...prev,
                                            osNotificationsEnabled:
                                                event.target.value === 'enabled',
                                        }));
                                    }}
                                >
                                    <option value="off">off</option>
                                    <option value="enabled">enabled (opt-in)</option>
                                </select>
                                <span className="dc-dim">[hot]</span>
                            </label>
                            <div className="dc-setting-row">
                                <span>non-critical snooze</span>
                                <button
                                    type="button"
                                    className="dc-btn-secondary dc-btn-sm"
                                    disabled={snoozePending}
                                    onClick={() => {
                                        void handleToggleSnooze();
                                    }}
                                >
                                    {isSnoozed ? '[ unsnooze ]' : '[ snooze 60m ]'}
                                </button>
                                <span className="dc-dim">{isSnoozed ? 'active' : 'off'}</span>
                            </div>
                        </section>

                        <section className="dc-flex-col dc-gap-8">
                            <div className="dc-dim">── retention ──</div>
                            <div className="dc-kv-200">
                                <span>raw diagnostics</span>
                                <span>{String(cfg.storage?.diagnosticsRetentionDays ?? 7)}d</span>
                                <span>timeline / output</span>
                                <span>{String(cfg.storage?.eventRetentionDays ?? 30)}d</span>
                                <span>audit · gates · usage</span>
                                <span>{String(cfg.storage?.auditRetentionDays ?? 90)}d</span>
                            </div>
                            <div className="dc-dim">
                                referenced artifacts and active baselines are never pruned
                            </div>
                            <div className="dc-flex-row dc-gap-8">
                                <button
                                    type="button"
                                    className="dc-btn-secondary dc-btn-sm"
                                    disabled={prunePending}
                                    onClick={() => {
                                        void handlePreviewPrune();
                                    }}
                                >
                                    {prunePending ? '[ pruning... ]' : '[ preview prune ]'}
                                </button>
                                <button
                                    type="button"
                                    className="dc-btn-primary dc-btn-sm"
                                    disabled={prunePending}
                                    onClick={() => {
                                        setPruneConfirmOpen(true);
                                    }}
                                >
                                    [ prune now ]
                                </button>
                            </div>
                            {pruneSummary !== null ? (
                                <div
                                    className="dc-box dc-text-12 dc-wrap-anywhere"
                                    role="status"
                                    aria-live="polite"
                                >
                                    <div>
                                        <b>
                                            {pruneSummary.dryRun
                                                ? '[PRUNE PREVIEW]'
                                                : '[PRUNE COMPLETED]'}
                                        </b>{' '}
                                        events {String(pruneSummary.prunedEvents)} · items{' '}
                                        {String(pruneSummary.prunedItems)} · diagnostics{' '}
                                        {String(pruneSummary.prunedDiagnostics)} · audit{' '}
                                        {String(pruneSummary.prunedAuditEntries)} · artifacts{' '}
                                        {String(pruneSummary.prunedArtifacts)} · preserved{' '}
                                        {String(pruneSummary.preservedActiveCount)}
                                    </div>
                                    {pruneSummary.exportPath ? (
                                        <div className="dc-dim">
                                            export: {pruneSummary.exportPath}
                                        </div>
                                    ) : null}
                                </div>
                            ) : null}
                        </section>

                        <section className="dc-flex-col dc-gap-8">
                            <div className="dc-dim">── backup ──</div>
                            <div className="dc-flex-row-start dc-gap-8">
                                <button
                                    type="button"
                                    className="dc-btn-primary dc-btn-sm"
                                    disabled={backupPending}
                                    onClick={() => {
                                        void handleCreateBackup();
                                    }}
                                >
                                    {backupPending ? '[ backing up... ]' : '[ backup now ]'}
                                </button>
                                <DisabledControl
                                    label="restore..."
                                    reason="restore requires offline CLI: diacheirisi restore <backup_dir>"
                                />
                            </div>
                            {backupReceipt !== null ? (
                                <div
                                    className="dc-box dc-text-12 dc-wrap-anywhere"
                                    role="status"
                                    aria-live="polite"
                                >
                                    <div>
                                        <b>[BACKUP CREATED]</b> schema v
                                        {String(backupReceipt.schemaVersion)} ·{' '}
                                        {String(backupReceipt.artifactCount)} artifacts
                                    </div>
                                    <div>path: {backupReceipt.backupPath}</div>
                                    <div className="dc-dim">
                                        manifest sha256: {backupReceipt.manifestSha256}
                                    </div>
                                </div>
                            ) : null}
                            {(backupsQuery.data ?? []).length > 0 ? (
                                <div className="dc-flex-col dc-gap-4">
                                    <div className="dc-dim dc-text-12">recent backups</div>
                                    {(backupsQuery.data ?? []).slice(0, 5).map((entry) => (
                                        <div
                                            key={entry.id}
                                            className="dc-box-subtle dc-text-12 dc-wrap-anywhere"
                                        >
                                            <div>
                                                {entry.id} · v{String(entry.schemaVersion)} ·{' '}
                                                {formatEventTime(entry.createdAt)}
                                            </div>
                                            <div className="dc-dim">{entry.backupPath}</div>
                                        </div>
                                    ))}
                                </div>
                            ) : null}
                        </section>
                    </div>

                    <section>
                        <div className="dc-dim">$ diacheirisi config diff</div>
                        <pre className="dc-pre dc-mt-6">
                            {diffs.length === 0
                                ? `press [ validate ] to preview diffs (soft token limit: ${formatTokenCount(cfg.budget?.defaultSoftTokenLimit ?? null)})`
                                : diffs
                                      .map(
                                          (entry) =>
                                              `${entry.path} [${entry.reloadMode}]:\n- ${JSON.stringify(entry.oldValue)}\n+ ${JSON.stringify(entry.newValue)}`,
                                      )
                                      .join('\n')}
                        </pre>
                    </section>
                </>
            ) : null}

            <ConfirmDialog
                open={applyConfirmOpen}
                title="Apply global settings?"
                scopeDetail="In stdio-child mode, restarting the daemon or runtime host stops running agents. [drain] settings take effect after active runs settle."
                confirmLabel="[ confirm apply ]"
                isPending={applyPending}
                onConfirm={() => {
                    void handleConfirmApply();
                }}
                onCancel={() => {
                    setApplyConfirmOpen(false);
                }}
            />

            <ConfirmDialog
                open={pruneConfirmOpen}
                title="Execute retention prune?"
                scopeDetail="Exports eligible expired records before deletion. Referenced artifacts and active task or usage baselines are preserved."
                confirmLabel="[ confirm prune ]"
                isPending={prunePending}
                onConfirm={() => {
                    void handleConfirmPrune();
                }}
                onCancel={() => {
                    setPruneConfirmOpen(false);
                }}
            />
        </TerminalShell>
    );
}
