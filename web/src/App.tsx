import { QueryClientProvider } from '@tanstack/react-query';
import { RouterProvider } from '@tanstack/react-router';
import { type ReactElement, useMemo } from 'react';

import { createAppQueryClient } from './lib/query-client';
import { createAppRouter, createTestRouter } from './router';

export interface AppProps {
    initialPath?: string;
}

// Renders the root Diacheirisi application with TanStack Query and TanStack Router providers.
export function App({ initialPath }: AppProps): ReactElement {
    const queryClient = useMemo(() => createAppQueryClient(), []);
    const router = useMemo(
        () => (initialPath !== undefined ? createTestRouter(initialPath) : createAppRouter()),
        [initialPath],
    );

    return (
        <QueryClientProvider client={queryClient}>
            <RouterProvider router={router} />
        </QueryClientProvider>
    );
}
