import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import {
    createMemoryHistory,
    createRootRoute,
    createRoute,
    createRouter,
    RouterProvider,
} from '@tanstack/react-router';
import { render, type RenderResult } from '@testing-library/react';
import { type ReactElement } from 'react';

import { type HealthResponse, type RuntimeStatusResponse } from './lib/types';

// Builds a standard healthy P1 HealthResponse fixture matching OpenAPI schema.
export function buildHealthFixture(overrides: Partial<HealthResponse> = {}): HealthResponse {
    return {
        status: 'ok',
        version: '0.1.0',
        emergencyStopActive: false,
        runtimeConnected: true,
        setupReason: null,
        ...overrides,
    };
}

// Builds a standard RuntimeStatusResponse fixture matching OpenAPI schema.
export function buildRuntimeFixture(
    overrides: Partial<RuntimeStatusResponse> = {},
): RuntimeStatusResponse {
    return {
        hostMode: 'stdio-child',
        runtimeVersion: '0.179.0',
        schemaFingerprint: '3e9a_b17',
        connectionGeneration: 2,
        connected: true,
        accountType: 'chatgpt',
        planType: 'pro',
        accountScope: 'acct_01',
        capabilities: {
            threads: {
                name: 'threads + turns',
                state: 'supported',
                reason: 'thread/start · turn/start',
                experimental: false,
            },
            nativeSubagents: {
                name: 'native subagent events',
                state: 'unsupported',
                reason: 'native mode hidden',
                experimental: true,
            },
        },
        restartWarning:
            '! In stdio-child mode, restarting Diacheirisi stops running agents. Turns are reconciled on start.',
        ...overrides,
    };
}

// Renders a component inside TanStack Query + TanStack Memory Router for isolated unit tests.
export function renderWithProviders(element: ReactElement, initialPath = '/'): RenderResult {
    const queryClient = new QueryClient({
        defaultOptions: {
            queries: { retry: false },
        },
    });
    const rootRoute = createRootRoute({
        component: () => element,
    });
    const catchAllRoute = createRoute({
        getParentRoute: () => rootRoute,
        path: '$',
        component: () => element,
    });
    const indexRoute = createRoute({
        getParentRoute: () => rootRoute,
        path: '/',
        component: () => element,
    });
    const router = createRouter({
        routeTree: rootRoute.addChildren([indexRoute, catchAllRoute]),
        history: createMemoryHistory({ initialEntries: [initialPath] }),
    });

    return render(
        <QueryClientProvider client={queryClient}>
            <RouterProvider router={router} />
        </QueryClientProvider>,
    );
}

// Extracts a string URL from a fetch RequestInfo | URL argument.
export function extractRequestUrl(input: RequestInfo | URL): string {
    if (typeof input === 'string') {
        return input;
    }
    if (input instanceof URL) {
        return input.href;
    }
    return input.url;
}

// Creates a JSON Response object compatible with fetch mocks in Vitest.
export function jsonResponse(data: unknown, status = 200): Response {
    return new Response(JSON.stringify(data), {
        status,
        headers: { 'Content-Type': 'application/json' },
    });
}
