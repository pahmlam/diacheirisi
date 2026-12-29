import {
    createMemoryHistory,
    createRootRoute,
    createRoute,
    createRouter,
    Outlet,
    type RouterHistory,
} from '@tanstack/react-router';
import { type ReactElement } from 'react';

import { AgentConsolePage } from './pages/AgentConsolePage';
import { AnalyticsPage } from './pages/AnalyticsPage';
import { ApprovalsPage } from './pages/ApprovalsPage';
import { OverviewPage } from './pages/OverviewPage';
import { PairPage } from './pages/PairPage';
import { PlanEditorPage } from './pages/PlanEditorPage';
import { ProjectsPage } from './pages/ProjectsPage';
import { ReviewPage } from './pages/ReviewPage';
import { RunControlRoomPage } from './pages/RunControlRoomPage';
import { SettingsPage } from './pages/SettingsPage';
import { SetupPage } from './pages/SetupPage';
import { UsageHistoryPage } from './pages/UsageHistoryPage';

// Renders either PairPage when a #token= bootstrap fragment is present, or OverviewPage.
function RootLandingRoute(): ReactElement {
    if (window.location.hash.includes('token=')) {
        return <PairPage />;
    }
    return <OverviewPage />;
}

// Renders the root outlet for TanStack Router routes.
function RootLayout(): ReactElement {
    return <Outlet />;
}

const rootRoute = createRootRoute({
    component: RootLayout,
});

const indexRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/',
    component: RootLandingRoute,
});

const pairRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/pair',
    component: PairPage,
});

const overviewRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/overview',
    component: OverviewPage,
});

const runsRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/runs',
    validateSearch: (search: Record<string, unknown>): { runId?: string } => ({
        ...(typeof search['runId'] === 'string' ? { runId: search['runId'] } : {}),
    }),
    component: RunControlRoomPage,
});

const agentsRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/agents',
    component: AgentConsolePage,
});

const approvalsRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/approvals',
    component: ApprovalsPage,
});

const planRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/plan',
    validateSearch: (search: Record<string, unknown>): { runId?: string } => ({
        ...(typeof search['runId'] === 'string' ? { runId: search['runId'] } : {}),
    }),
    component: PlanEditorPage,
});

const reviewRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/review',
    validateSearch: (search: Record<string, unknown>): { runId?: string } => ({
        ...(typeof search['runId'] === 'string' ? { runId: search['runId'] } : {}),
    }),
    component: ReviewPage,
});

const usageRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/usage',
    component: UsageHistoryPage,
});

const analyticsRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/analytics',
    component: AnalyticsPage,
});

const setupRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/setup',
    component: SetupPage,
});

const projectsRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/projects',
    component: ProjectsPage,
});

const settingsRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/settings',
    component: SettingsPage,
});

const routeTree = rootRoute.addChildren([
    indexRoute,
    pairRoute,
    overviewRoute,
    runsRoute,
    agentsRoute,
    approvalsRoute,
    planRoute,
    reviewRoute,
    usageRoute,
    analyticsRoute,
    setupRoute,
    projectsRoute,
    settingsRoute,
]);

// Creates the application router, supporting optional memory history for Vitest tests.
export function createAppRouter(history?: RouterHistory) {
    return createRouter({
        routeTree,
        ...(history !== undefined ? { history } : {}),
    });
}

// Creates an in-memory router initialized at the requested path for unit tests.
export function createTestRouter(initialPath: string) {
    const history = createMemoryHistory({ initialEntries: [initialPath] });
    return createAppRouter(history);
}
