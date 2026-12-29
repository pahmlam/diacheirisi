import { QueryClient } from '@tanstack/react-query';

// Creates the shared TanStack Query client with conservative local-control-plane defaults.
export function createAppQueryClient(): QueryClient {
    return new QueryClient({
        defaultOptions: {
            queries: {
                retry: 1,
                staleTime: 2_000,
                refetchOnWindowFocus: false,
            },
        },
    });
}
