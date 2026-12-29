import { render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { App } from './App';
import {
    buildHealthFixture,
    buildRuntimeFixture,
    extractRequestUrl,
    jsonResponse,
} from './TestUtils';

describe('App', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('renders the Overview route with terminal header, navigation, and E-STOP control', async () => {
        const eventUrls: string[] = [];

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
                    return Promise.resolve(jsonResponse({ projects: [] }));
                }
                if (url.startsWith('/api/v1/approvals')) {
                    return Promise.resolve(jsonResponse({ approvals: [] }));
                }
                if (url === '/api/v1/agents') {
                    return Promise.resolve(jsonResponse({ agents: [] }));
                }
                if (url.startsWith('/api/v1/events/stream')) {
                    return Promise.resolve(jsonResponse({}, 404));
                }
                if (url.startsWith('/api/v1/events')) {
                    eventUrls.push(url);
                    return Promise.resolve(
                        jsonResponse({ asOfSeq: 18204, nextCursor: null, events: [] }),
                    );
                }
                return Promise.resolve(jsonResponse({}, 404));
            }),
        );

        render(<App initialPath="/overview" />);

        expect(await screen.findByText('$ diacheirisi status')).toBeInTheDocument();
        expect(screen.getByRole('button', { name: '[ E-STOP ]' })).toBeEnabled();
        expect(screen.getByRole('link', { name: /> 01 overview/ })).toBeInTheDocument();
        expect(screen.getByRole('link', { name: /09 setup/ })).toBeInTheDocument();
        expect(await screen.findByText('seq 18,204')).toBeInTheDocument();
        expect(eventUrls.some((u) => u.includes('tail=true'))).toBe(true);
    });
});
