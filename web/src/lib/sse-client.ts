import { useQueryClient } from '@tanstack/react-query';
import { useEffect, useRef, useState } from 'react';

import { fetchEvents } from './api-client';
import { type EventEnvelope } from './types';

export type StreamConnectionState = 'connected' | 'reconnecting' | 'polling' | 'disconnected';

export interface EventStreamStatus {
    connectionState: StreamConnectionState;
    lastSeq: number;
    gapDetected: boolean;
}

// Invalidates relevant TanStack Query caches based on incoming event namespace.
function invalidateForEventType(
    queryClient: ReturnType<typeof useQueryClient>,
    eventType: string,
): void {
    // NFR-01/NFR-06: skip refetch storms on high-frequency streaming delta frames.
    if (eventType.endsWith('.delta')) {
        return;
    }

    if (eventType === 'stream.gap') {
        void queryClient.invalidateQueries();
        return;
    }

    if (eventType.startsWith('backup.') || eventType.startsWith('retention.')) {
        void queryClient.invalidateQueries({ queryKey: ['backups'] });
        void queryClient.invalidateQueries({ queryKey: ['events'] });
        void queryClient.invalidateQueries({ queryKey: ['analytics'] });
    }

    if (eventType.startsWith('approval.')) {
        void queryClient.invalidateQueries({ queryKey: ['approvals'] });
        void queryClient.invalidateQueries({ queryKey: ['health'] });
        void queryClient.invalidateQueries({ queryKey: ['tasks'] });
        void queryClient.invalidateQueries({ queryKey: ['analytics'] });
    }

    if (
        eventType.startsWith('alert.') ||
        eventType.startsWith('recommendation.') ||
        eventType.startsWith('supervisor.') ||
        eventType.startsWith('notification.')
    ) {
        void queryClient.invalidateQueries({ queryKey: ['alerts'] });
        void queryClient.invalidateQueries({ queryKey: ['recommendations'] });
        void queryClient.invalidateQueries({ queryKey: ['notifications'] });
        void queryClient.invalidateQueries({ queryKey: ['runs'] });
        void queryClient.invalidateQueries({ queryKey: ['tasks'] });
        void queryClient.invalidateQueries({ queryKey: ['events'] });
    }

    if (
        eventType.startsWith('runtime.turn.') ||
        eventType.startsWith('runtime.item.') ||
        eventType.startsWith('runtime.usage.') ||
        eventType.startsWith('runtime.subagent.') ||
        eventType.startsWith('attempt.') ||
        eventType.startsWith('task.') ||
        eventType.startsWith('gate.') ||
        eventType.startsWith('workspace.') ||
        eventType.startsWith('workflow.') ||
        eventType.startsWith('run.') ||
        eventType.startsWith('dependency.') ||
        eventType.startsWith('integration.') ||
        eventType.startsWith('candidate.') ||
        eventType.startsWith('budget.') ||
        eventType.startsWith('lease.') ||
        eventType.startsWith('plan.') ||
        eventType.startsWith('replan.') ||
        eventType.startsWith('snapshot.') ||
        eventType.startsWith('message.')
    ) {
        void queryClient.invalidateQueries({ queryKey: ['agents'] });
        void queryClient.invalidateQueries({ queryKey: ['tasks'] });
        void queryClient.invalidateQueries({ queryKey: ['attempts'] });
        void queryClient.invalidateQueries({ queryKey: ['workspaces'] });
        void queryClient.invalidateQueries({ queryKey: ['runs'] });
        void queryClient.invalidateQueries({ queryKey: ['workflows'] });
        void queryClient.invalidateQueries({ queryKey: ['gates'] });
        void queryClient.invalidateQueries({ queryKey: ['candidate'] });
        void queryClient.invalidateQueries({ queryKey: ['plans'] });
        void queryClient.invalidateQueries({ queryKey: ['messages'] });
        void queryClient.invalidateQueries({ queryKey: ['snapshots'] });
        void queryClient.invalidateQueries({ queryKey: ['usage'] });
        void queryClient.invalidateQueries({ queryKey: ['analytics'] });
        void queryClient.invalidateQueries({ queryKey: ['thread-tree'] });
        void queryClient.invalidateQueries({ queryKey: ['external-sessions'] });
        void queryClient.invalidateQueries({ queryKey: ['events'] });
    }

    if (
        eventType.startsWith('runtime.connection.') ||
        eventType === 'runtime.quota.cleared' ||
        eventType.startsWith('runtime.quota.') ||
        eventType.startsWith('policy.') ||
        eventType.startsWith('control.') ||
        eventType.startsWith('project.')
    ) {
        void queryClient.invalidateQueries({ queryKey: ['runtime'] });
        void queryClient.invalidateQueries({ queryKey: ['health'] });
        void queryClient.invalidateQueries({ queryKey: ['projects'] });
        void queryClient.invalidateQueries({ queryKey: ['control'] });
        void queryClient.invalidateQueries({ queryKey: ['runs'] });
        void queryClient.invalidateQueries({ queryKey: ['tasks'] });
    }
}

// Parses complete SSE frames from a text buffer, returning parsed event payloads and remainder.
function parseSseBuffer(buffer: string): {
    frames: Array<{ eventName: string; id: string | null; data: string }>;
    remainder: string;
} {
    const normalized = buffer.replace(/\r\n/g, '\n');
    const chunks = normalized.split('\n\n');
    const remainder = chunks.pop() ?? '';
    const frames: Array<{ eventName: string; id: string | null; data: string }> = [];

    for (const chunk of chunks) {
        if (chunk.trim().length === 0) {
            continue;
        }
        let eventName = 'message';
        let id: string | null = null;
        const dataLines: string[] = [];
        for (const line of chunk.split('\n')) {
            if (line.startsWith(':')) {
                continue;
            }
            if (line.startsWith('event:')) {
                eventName = line.slice(6).trim();
            } else if (line.startsWith('id:')) {
                id = line.slice(3).trim();
            } else if (line.startsWith('data:')) {
                dataLines.push(line.slice(5).trimStart());
            }
        }
        if (dataLines.length > 0) {
            frames.push({ eventName, id, data: dataLines.join('\n') });
        }
    }

    return { frames, remainder };
}

// Subscribes to /api/v1/events/stream via fetch SSE (named events + Last-Event-ID) with polling fallback.
export function useEventStream(enabled = true): EventStreamStatus {
    const queryClient = useQueryClient();
    const lastSeqRef = useRef<number>(0);
    const [status, setStatus] = useState<EventStreamStatus>({
        connectionState: enabled ? 'reconnecting' : 'disconnected',
        lastSeq: 0,
        gapDetected: false,
    });

    useEffect(() => {
        if (!enabled) {
            return;
        }

        let disposed = false;
        let pollTimer: number | null = null;
        let reconnectTimer: number | null = null;
        let reconnectAttempt = 0;
        let activeController: AbortController | null = null;

        // Returns whether this effect subscription has been cleaned up.
        function isDisposed(): boolean {
            return disposed;
        }

        // Applies a parsed EventEnvelope if its sequence is strictly newer than lastSeqRef.
        function applyEnvelope(envelope: EventEnvelope): void {
            if (envelope.type === 'stream.gap') {
                setStatus({
                    connectionState: 'reconnecting',
                    lastSeq: lastSeqRef.current,
                    gapDetected: true,
                });
                invalidateForEventType(queryClient, 'stream.gap');
                return;
            }

            if (envelope.seq <= lastSeqRef.current) {
                return;
            }

            lastSeqRef.current = envelope.seq;
            setStatus((prev) => ({
                ...prev,
                lastSeq: envelope.seq,
                gapDetected: false,
            }));

            queryClient.setQueryData<EventEnvelope[]>(['events', 'tail'], (existing) => {
                const base = existing ?? [];
                return [envelope, ...base].slice(0, 100);
            });
            invalidateForEventType(queryClient, envelope.type);
        }

        // Stops interval polling fallback once SSE is connected or disposed.
        function stopPollingFallback(): void {
            if (pollTimer !== null) {
                window.clearInterval(pollTimer);
                pollTimer = null;
            }
        }

        // Schedules the next SSE connection attempt after delayMs milliseconds.
        function scheduleReconnect(delayMs: number): void {
            if (isDisposed()) {
                return;
            }
            if (reconnectTimer !== null) {
                window.clearTimeout(reconnectTimer);
            }
            reconnectTimer = window.setTimeout(() => {
                reconnectTimer = null;
                void connectStream();
            }, delayMs);
        }

        // Polls /api/v1/events transiently while SSE is unavailable or backing off.
        async function pollOnce(): Promise<void> {
            try {
                const page = await fetchEvents(
                    lastSeqRef.current,
                    100,
                    lastSeqRef.current === 0 ? { tail: true } : {},
                );
                if (isDisposed()) {
                    return;
                }
                for (const item of page.events) {
                    applyEnvelope(item);
                }
                if (page.asOfSeq > lastSeqRef.current) {
                    lastSeqRef.current = page.asOfSeq;
                    setStatus((prev) => ({ ...prev, lastSeq: page.asOfSeq }));
                }
            } catch {
                // Keep polling quietly when daemon is offline or unauthenticated.
            }
        }

        // Starts transient interval polling fallback while SSE reconnects.
        function startPollingFallback(): void {
            if (pollTimer !== null || isDisposed()) {
                return;
            }
            setStatus((prev) => ({ ...prev, connectionState: 'polling' }));
            void pollOnce();
            pollTimer = window.setInterval(() => {
                void pollOnce();
            }, 3000);
        }

        // Fetches latest snapshot watermark and tail events after stream.gap before reconnecting SSE.
        async function resyncAfterGap(): Promise<boolean> {
            try {
                const page = await fetchEvents(0, 100, { tail: true });
                if (isDisposed()) {
                    return false;
                }
                if (page.asOfSeq > lastSeqRef.current) {
                    lastSeqRef.current = page.asOfSeq;
                }
                queryClient.setQueryData<EventEnvelope[]>(
                    ['events', 'tail'],
                    [...page.events].reverse().slice(0, 100),
                );
                setStatus({
                    connectionState: 'reconnecting',
                    lastSeq: lastSeqRef.current,
                    gapDetected: true,
                });
                invalidateForEventType(queryClient, 'stream.gap');
                return true;
            } catch {
                return false;
            }
        }

        // Opens a streaming fetch connection to /api/v1/events/stream to receive named SSE events.
        async function connectStream(): Promise<void> {
            if (isDisposed()) {
                return;
            }
            const controller = new AbortController();
            activeController = controller;
            let sawGap = false;

            try {
                const headers: Record<string, string> = {
                    Accept: 'text/event-stream',
                };
                if (lastSeqRef.current > 0) {
                    headers['Last-Event-ID'] = String(lastSeqRef.current);
                }
                const query =
                    lastSeqRef.current > 0 ? `?lastEventId=${String(lastSeqRef.current)}` : '';
                const response = await fetch(`/api/v1/events/stream${query}`, {
                    credentials: 'same-origin',
                    headers,
                    signal: controller.signal,
                });

                if (!response.ok || response.body === null) {
                    if (!isDisposed()) {
                        startPollingFallback();
                        const delayMs = Math.min(10000, 1000 * 2 ** Math.min(reconnectAttempt, 4));
                        reconnectAttempt += 1;
                        scheduleReconnect(delayMs);
                    }
                    return;
                }

                if (!isDisposed()) {
                    stopPollingFallback();
                    reconnectAttempt = 0;
                    setStatus((prev) => ({
                        ...prev,
                        connectionState: 'connected',
                        gapDetected: false,
                    }));
                }

                const reader = response.body.getReader();
                const decoder = new TextDecoder();
                let buffer = '';

                while (!isDisposed()) {
                    const chunk = await reader.read();
                    if (chunk.done) {
                        break;
                    }
                    buffer += decoder.decode(chunk.value, { stream: true });
                    const parsed = parseSseBuffer(buffer);
                    buffer = parsed.remainder;
                    for (const frame of parsed.frames) {
                        if (frame.eventName === 'ping') {
                            continue;
                        }
                        try {
                            const envelope = JSON.parse(frame.data) as EventEnvelope;
                            if (envelope.type === 'stream.gap') {
                                sawGap = true;
                                applyEnvelope(envelope);
                                break;
                            }
                            applyEnvelope(envelope);
                        } catch {
                            // Ignore malformed SSE JSON frames without dropping the stream.
                        }
                    }
                    if (sawGap) {
                        void reader.cancel();
                        break;
                    }
                }
            } catch {
                // Fall back to transient polling + scheduled reconnect if stream fetch aborts or fails.
            }

            if (isDisposed()) {
                return;
            }

            if (sawGap) {
                const resynced = await resyncAfterGap();
                if (isDisposed()) {
                    return;
                }
                if (resynced) {
                    reconnectAttempt = 0;
                    scheduleReconnect(0);
                    return;
                }
            }

            startPollingFallback();
            const delayMs = Math.min(10000, 1000 * 2 ** Math.min(reconnectAttempt, 4));
            reconnectAttempt += 1;
            scheduleReconnect(delayMs);
        }

        void connectStream();

        return () => {
            disposed = true;
            activeController?.abort();
            stopPollingFallback();
            if (reconnectTimer !== null) {
                window.clearTimeout(reconnectTimer);
            }
        };
    }, [enabled, queryClient]);

    return status;
}
