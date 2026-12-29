import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, waitFor } from '@testing-library/react';
import { type ReactElement } from 'react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { extractRequestUrl } from '../TestUtils';
import { useEventStream } from './sse-client';

function StreamHarness(): ReactElement {
    const status = useEventStream(true);
    return (
        <div>
            <span data-testid="conn-state">{status.connectionState}</span>
            <span data-testid="last-seq">{String(status.lastSeq)}</span>
            <span data-testid="gap-flag">{status.gapDetected ? 'gap' : 'ok'}</span>
        </div>
    );
}

function makeSseStream(chunks: string[]): ReadableStream<Uint8Array> {
    const encoder = new TextEncoder();
    return new ReadableStream<Uint8Array>({
        start(controller) {
            for (const text of chunks) {
                controller.enqueue(encoder.encode(text));
            }
            controller.close();
        },
    });
}

describe('useEventStream', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('resyncs latest asOfSeq via tail=true and reconnects SSE after stream.gap', async () => {
        const streamUrls: string[] = [];
        const eventsUrls: string[] = [];
        let streamAttempt = 0;

        vi.stubGlobal(
            'fetch',
            vi.fn((input: RequestInfo | URL) => {
                const url = extractRequestUrl(input);
                if (url.startsWith('/api/v1/events/stream')) {
                    streamUrls.push(url);
                    streamAttempt += 1;
                    if (streamAttempt === 1) {
                        const gapPayload = JSON.stringify({
                            schemaVersion: 1,
                            seq: 500,
                            eventId: 'evt_gap',
                            type: 'stream.gap',
                            source: 'server.sse',
                            occurredAt: '2026-12-22T09:00:00Z',
                            receivedAt: '2026-12-22T09:00:00Z',
                            scope: {},
                            severity: 'warning',
                            provenance: {
                                method: 'sse_broker',
                                confidence: 'authoritative',
                                redacted: true,
                            },
                            payload: { reason: 'subscriber_queue_overflow', asOfSeq: 500 },
                        });
                        return Promise.resolve(
                            new Response(
                                makeSseStream([
                                    `event: stream.gap\nid: 500\ndata: ${gapPayload}\n\n`,
                                ]),
                                {
                                    status: 200,
                                    headers: { 'Content-Type': 'text/event-stream' },
                                },
                            ),
                        );
                    }
                    const nextEvent = JSON.stringify({
                        schemaVersion: 1,
                        seq: 501,
                        eventId: 'evt_501',
                        type: 'task.updated',
                        source: 'orchestrator',
                        occurredAt: '2026-12-22T09:01:00Z',
                        receivedAt: '2026-12-22T09:01:00Z',
                        scope: {},
                        severity: 'info',
                        provenance: {
                            method: 'orchestrator',
                            confidence: 'authoritative',
                            redacted: true,
                        },
                        payload: {},
                    });
                    return Promise.resolve(
                        new Response(
                            new ReadableStream<Uint8Array>({
                                start(controller) {
                                    controller.enqueue(
                                        new TextEncoder().encode(
                                            `event: task.updated\nid: 501\ndata: ${nextEvent}\n\n`,
                                        ),
                                    );
                                },
                            }),
                            {
                                status: 200,
                                headers: { 'Content-Type': 'text/event-stream' },
                            },
                        ),
                    );
                }
                if (url.startsWith('/api/v1/events')) {
                    eventsUrls.push(url);
                    return Promise.resolve(
                        new Response(
                            JSON.stringify({ asOfSeq: 500, nextCursor: null, events: [] }),
                            {
                                status: 200,
                                headers: { 'Content-Type': 'application/json' },
                            },
                        ),
                    );
                }
                return Promise.resolve(new Response('{}', { status: 404 }));
            }),
        );

        const queryClient = new QueryClient({
            defaultOptions: { queries: { retry: false } },
        });
        render(
            <QueryClientProvider client={queryClient}>
                <StreamHarness />
            </QueryClientProvider>,
        );

        await waitFor(() => {
            expect(streamUrls.length).toBeGreaterThanOrEqual(2);
        });
        expect(eventsUrls.some((u) => u.includes('tail=true'))).toBe(true);
        expect(streamUrls[1]).toContain('lastEventId=500');
        expect(await screen.findByTestId('last-seq')).toHaveTextContent('501');
        expect(screen.getByTestId('conn-state')).toHaveTextContent('connected');
        expect(screen.getByTestId('gap-flag')).toHaveTextContent('ok');
    });

    it('invalidates plans, messages, snapshots, and runs caches on P3 plan/replan/snapshot/message events', async () => {
        const makeEvt = (seq: number, type: string) =>
            JSON.stringify({
                schemaVersion: 1,
                seq,
                eventId: `evt_${String(seq)}`,
                type,
                source: 'orchestrator',
                occurredAt: '2026-12-23T09:00:00Z',
                receivedAt: '2026-12-23T09:00:00Z',
                scope: {},
                severity: 'info',
                provenance: {
                    method: 'orchestrator',
                    confidence: 'authoritative',
                    redacted: true,
                },
                payload: {},
            });

        vi.stubGlobal(
            'fetch',
            vi.fn((input: RequestInfo | URL) => {
                const url = extractRequestUrl(input);
                if (url.startsWith('/api/v1/events/stream')) {
                    return Promise.resolve(
                        new Response(
                            new ReadableStream<Uint8Array>({
                                start(controller) {
                                    const enc = new TextEncoder();
                                    controller.enqueue(
                                        enc.encode(
                                            `event: plan.generated\nid: 10\ndata: ${makeEvt(10, 'plan.generated')}\n\n` +
                                                `event: snapshot.ready\nid: 11\ndata: ${makeEvt(11, 'snapshot.ready')}\n\n` +
                                                `event: message.created\nid: 12\ndata: ${makeEvt(12, 'message.created')}\n\n` +
                                                `event: replan.proposed\nid: 13\ndata: ${makeEvt(13, 'replan.proposed')}\n\n`,
                                        ),
                                    );
                                },
                            }),
                            {
                                status: 200,
                                headers: { 'Content-Type': 'text/event-stream' },
                            },
                        ),
                    );
                }
                return Promise.resolve(new Response('{}', { status: 404 }));
            }),
        );

        const queryClient = new QueryClient({
            defaultOptions: { queries: { retry: false } },
        });
        const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries');

        render(
            <QueryClientProvider client={queryClient}>
                <StreamHarness />
            </QueryClientProvider>,
        );

        await waitFor(() => {
            expect(screen.getByTestId('last-seq')).toHaveTextContent('13');
        });

        const invalidatedKeys = invalidateSpy.mock.calls.map((c) =>
            JSON.stringify((c[0] as { queryKey?: unknown } | undefined)?.queryKey),
        );
        expect(invalidatedKeys).toContain('["plans"]');
        expect(invalidatedKeys).toContain('["snapshots"]');
        expect(invalidatedKeys).toContain('["messages"]');
        expect(invalidatedKeys).toContain('["runs"]');
    });

    it('invalidates alerts, recommendations, notifications, runtime, and thread-tree on Phase 4 SSE events', async () => {
        const makeEvt = (seq: number, type: string) =>
            JSON.stringify({
                schemaVersion: 1,
                seq,
                eventId: `evt_${String(seq)}`,
                type,
                source: 'orchestrator',
                occurredAt: '2026-12-28T09:00:00Z',
                receivedAt: '2026-12-28T09:00:00Z',
                scope: {},
                severity: 'info',
                provenance: {
                    method: 'orchestrator',
                    confidence: 'authoritative',
                    redacted: true,
                },
                payload: {},
            });

        vi.stubGlobal(
            'fetch',
            vi.fn((input: RequestInfo | URL) => {
                const url = extractRequestUrl(input);
                if (url.startsWith('/api/v1/events/stream')) {
                    return Promise.resolve(
                        new Response(
                            new ReadableStream<Uint8Array>({
                                start(controller) {
                                    const enc = new TextEncoder();
                                    controller.enqueue(
                                        enc.encode(
                                            `event: alert.opened\nid: 20\ndata: ${makeEvt(20, 'alert.opened')}\n\n` +
                                                `event: recommendation.created\nid: 21\ndata: ${makeEvt(21, 'recommendation.created')}\n\n` +
                                                `event: runtime.quota.cleared\nid: 22\ndata: ${makeEvt(22, 'runtime.quota.cleared')}\n\n` +
                                                `event: runtime.subagent.started\nid: 23\ndata: ${makeEvt(23, 'runtime.subagent.started')}\n\n`,
                                        ),
                                    );
                                },
                            }),
                            {
                                status: 200,
                                headers: { 'Content-Type': 'text/event-stream' },
                            },
                        ),
                    );
                }
                return Promise.resolve(new Response('{}', { status: 404 }));
            }),
        );

        const queryClient = new QueryClient({
            defaultOptions: { queries: { retry: false } },
        });
        const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries');

        render(
            <QueryClientProvider client={queryClient}>
                <StreamHarness />
            </QueryClientProvider>,
        );

        await waitFor(() => {
            expect(screen.getByTestId('last-seq')).toHaveTextContent('23');
        });

        const invalidatedKeys = invalidateSpy.mock.calls.map((c) =>
            JSON.stringify((c[0] as { queryKey?: unknown } | undefined)?.queryKey),
        );
        expect(invalidatedKeys).toContain('["alerts"]');
        expect(invalidatedKeys).toContain('["recommendations"]');
        expect(invalidatedKeys).toContain('["notifications"]');
        expect(invalidatedKeys).toContain('["runtime"]');
        expect(invalidatedKeys).toContain('["thread-tree"]');
    });
});
