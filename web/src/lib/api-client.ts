import {
    type AcceptCandidateRequest,
    type AgentProfileSummary,
    type AgentSummary,
    type AgentsListResponse,
    type AlertActionRequest,
    type AlertResponse,
    type AlertSeverity,
    type AlertState,
    type AlertView,
    type AlertsListResponse,
    type AnalyticsResponse,
    type ApplyCandidateRequest,
    type ApprovalDecisionRequest,
    type ApprovalRecord,
    type ApprovalResponse,
    type ApprovalsListResponse,
    type ApprovalState,
    type ApprovePlanRequest,
    type ArtifactGetResponse,
    type AttemptResponse,
    type BackupListResponse,
    type BackupRecordView,
    type BuildCandidateRequest,
    type CandidateDetailResponse,
    type CleanupWorkspaceRequest,
    type CleanupWorkspaceResponse,
    type ControlStateResponse,
    type CreateBackupRequest,
    type CreateDraftRunRequest,
    type CreateGateDefinitionRequest,
    type CreateProjectRequest,
    type CreateReplanRequest,
    type CreateRunRequest,
    type CreateTaskRequest,
    type CreateWorkflowRequest,
    type DataExportRequest,
    type DataExportResponse,
    type DecideReplanRequest,
    type ErrorEnvelope,
    type EventListResponse,
    type ExportPatchRequest,
    type ExportPatchResponse,
    type ExportTemplateResponse,
    type ExternalSessionDetailResponse,
    type ExternalSessionOrigin,
    type ExternalSessionSummary,
    type ExternalSessionsListResponse,
    type FollowUpTurnRequest,
    type GateDefinitionResponse,
    type GateDefinitionView,
    type GateRunResponse,
    type GateRunView,
    type GateRunsListResponse,
    type GeneratePlanRequest,
    type HandoffBundleResponse,
    type HandoffTaskRequest,
    type HealthResponse,
    type ImportTemplateRequest,
    type ImportThreadsRequest,
    type IntegrationSnapshotView,
    type InterruptTurnRequest,
    type ManualGateEvidenceRequest,
    type MessageDeliveryState,
    type MessageResponse,
    type MessagesListResponse,
    type MessageType,
    type MessageView,
    type NotificationsStateResponse,
    type ObservedStatusResponse,
    type OperationStatusResponse,
    type PairResponse,
    type PlanRevisionResponse,
    type PlanRevisionsListResponse,
    type PlanRevisionView,
    type ProfilesListResponse,
    type Project,
    type ProjectResponse,
    type ProjectsListResponse,
    type ProjectTasksListResponse,
    type PromptUsageHistoryResponse,
    type RecommendationActionResponse,
    type RecommendationResponse,
    type RecommendationStatus,
    type RecommendationView,
    type RecommendationsListResponse,
    type ReplanProposalResponse,
    type ReplanProposalView,
    type RerunGateRequest,
    type ResolveStaleTaskRequest,
    type RetentionPruneRequest,
    type RetentionSummaryView,
    type RevisePlanRequest,
    type RunActionRequest,
    type RunDetailResponse,
    type RunStatus,
    type RunSummary,
    type RunsListResponse,
    type RuntimeStatusResponse,
    type SatisfyManualDepRequest,
    type SendMessageRequest,
    type SettingsResponse,
    type SetupStatusResponse,
    type SnapshotResponse,
    type SnapshotsListResponse,
    type SteerTurnRequest,
    type TaskActionRequest,
    type TaskAttemptsListResponse,
    type TaskDiffResponse,
    type TaskResponse,
    type TemplateCategory,
    type ThreadTreeResponse,
    type TrustProjectRequest,
    type TurnUsageListResponse,
    type TurnUsageRecord,
    type UpdateProjectRequest,
    type UsageAggregatesResponse,
    type ValidateSettingsResponse,
    type ValidateWorkflowRequest,
    type WaiveGateRequest,
    type WorkflowDefinitionRecord,
    type WorkflowDefinitionResponse,
    type WorkflowDefinitionsListResponse,
    type WorkflowTemplateResponse,
    type WorkflowTemplatesListResponse,
    type WorkflowTemplateView,
    type WorkflowValidationResponse,
    type WorkspacesListResponse,
    type WorkspaceSummary,
} from './types';

export class ApiClientError extends Error {
    public readonly status: number;
    public readonly code: string;
    public readonly correlationId: string;
    public readonly retryable: boolean;
    public readonly details: Record<string, unknown>;

    // Constructs a typed error from the structured backend ErrorEnvelope.
    constructor(
        status: number,
        code: string,
        message: string,
        correlationId: string,
        retryable: boolean,
        details: Record<string, unknown>,
    ) {
        super(message);
        this.name = 'ApiClientError';
        this.status = status;
        this.code = code;
        this.correlationId = correlationId;
        this.retryable = retryable;
        this.details = details;
    }
}

export interface ApiRequestOptions {
    method?: 'GET' | 'POST' | 'PATCH' | 'DELETE';
    body?: unknown;
    idempotencyKey?: string;
    expectedVersion?: number | string;
    signal?: AbortSignal;
}

// Generates a UUID v4 idempotency key for mutating API requests.
function createIdempotencyKey(): string {
    if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
        return crypto.randomUUID();
    }
    return `idem-${String(Date.now())}-${String(Math.random()).slice(2)}`;
}

// Type guard that verifies whether an unknown JSON value matches ErrorEnvelope.
function isErrorEnvelope(value: unknown): value is ErrorEnvelope {
    if (typeof value !== 'object' || value === null || !('error' in value)) {
        return false;
    }
    const errObj = value.error;
    return (
        typeof errObj === 'object' &&
        errObj !== null &&
        'code' in errObj &&
        typeof errObj.code === 'string' &&
        'message' in errObj &&
        typeof errObj.message === 'string'
    );
}

// Sends a typed request to /api/v1 with session cookies, Idempotency-Key, and If-Match headers.
export async function apiRequest<T>(path: string, options: ApiRequestOptions = {}): Promise<T> {
    const method = options.method ?? 'GET';
    const headers: Record<string, string> = {};

    if (options.body !== undefined) {
        headers['Content-Type'] = 'application/json';
    }

    if (method === 'POST' || method === 'PATCH' || method === 'DELETE') {
        headers['Idempotency-Key'] = options.idempotencyKey ?? createIdempotencyKey();
    }

    if (options.expectedVersion !== undefined) {
        headers['If-Match'] = String(options.expectedVersion);
    }

    const init: RequestInit = {
        method,
        headers,
        credentials: 'same-origin',
    };
    if (options.body !== undefined) {
        init.body = JSON.stringify(options.body);
    }
    if (options.signal !== undefined) {
        init.signal = options.signal;
    }

    const response = await fetch(`/api/v1${path}`, init);

    if (!response.ok) {
        let parsed: unknown;
        try {
            parsed = await response.json();
        } catch {
            parsed = null;
        }
        if (isErrorEnvelope(parsed)) {
            throw new ApiClientError(
                response.status,
                parsed.error.code,
                parsed.error.message,
                parsed.error.correlationId,
                parsed.error.retryable,
                parsed.error.details,
            );
        }
        throw new ApiClientError(
            response.status,
            'HTTP_ERROR',
            `Request failed with status ${String(response.status)}`,
            '',
            false,
            {},
        );
    }

    if (response.status === 204) {
        return undefined as T;
    }

    return (await response.json()) as T;
}

// Pairs the browser session with a one-time bootstrap token extracted from URL fragment.
export async function pairSession(token: string): Promise<PairResponse> {
    return apiRequest<PairResponse>('/auth/pair', {
        method: 'POST',
        body: { token },
    });
}

// Fetches daemon health and summary status.
export async function fetchHealth(): Promise<HealthResponse> {
    return apiRequest<HealthResponse>('/health');
}

// Fetches runtime host mode, auth account summary, capabilities, and restart warning.
export async function fetchRuntimeStatus(): Promise<RuntimeStatusResponse> {
    return apiRequest<RuntimeStatusResponse>('/runtime');
}

// Requests a manual runtime host reconnect.
export async function reconnectRuntime(): Promise<RuntimeStatusResponse> {
    return apiRequest<RuntimeStatusResponse>('/runtime/reconnect', { method: 'POST' });
}

// Fetches registered projects.
export async function fetchProjects(): Promise<Project[]> {
    const resp = await apiRequest<ProjectsListResponse>('/projects');
    return resp.projects;
}

// Registers a new canonical project root (initially untrusted).
export async function registerProject(input: CreateProjectRequest): Promise<Project> {
    const resp = await apiRequest<ProjectResponse>('/projects', {
        method: 'POST',
        body: input,
    });
    return resp.project;
}

// Updates project governance fields using If-Match optimistic concurrency.
export async function updateProject(
    projectId: string,
    input: UpdateProjectRequest,
    expectedRevision: number,
): Promise<Project> {
    const resp = await apiRequest<ProjectResponse>(`/projects/${encodeURIComponent(projectId)}`, {
        method: 'PATCH',
        expectedVersion: expectedRevision,
        body: input,
    });
    return resp.project;
}

// Explicitly sets trustStatus on a registered project using If-Match optimistic concurrency.
export async function trustProject(
    projectId: string,
    input: TrustProjectRequest,
    expectedRevision: number,
): Promise<Project> {
    const resp = await apiRequest<ProjectResponse>(
        `/projects/${encodeURIComponent(projectId)}/trust`,
        {
            method: 'POST',
            expectedVersion: expectedRevision,
            body: input,
        },
    );
    return resp.project;
}

// Fetches managed Git worktree workspaces optionally filtered by project ID.
export async function fetchWorkspaces(projectId?: string): Promise<WorkspaceSummary[]> {
    const query = projectId !== undefined ? `?project_id=${encodeURIComponent(projectId)}` : '';
    const resp = await apiRequest<WorkspacesListResponse>(`/workspaces${query}`);
    return resp.workspaces;
}

// Fetches tasks belonging to a project.
export async function fetchProjectTasks(projectId: string): Promise<TaskResponse[]> {
    const resp = await apiRequest<ProjectTasksListResponse>(
        `/projects/${encodeURIComponent(projectId)}/tasks`,
    );
    return resp.tasks;
}

// Creates a manual P1 task under a project.
export async function createManualTask(
    projectId: string,
    input: Partial<CreateTaskRequest> & Pick<CreateTaskRequest, 'title' | 'objective'>,
): Promise<TaskResponse> {
    return apiRequest<TaskResponse>(`/projects/${encodeURIComponent(projectId)}/tasks`, {
        method: 'POST',
        body: input,
    });
}

// Executes a task lifecycle action (dispatch|retry|cancel|revalidate|accept|skip) with If-Match.
export async function performTaskAction(
    taskId: string,
    input: TaskActionRequest,
    expectedVersion: number,
): Promise<TaskResponse> {
    return apiRequest<TaskResponse>(`/tasks/${encodeURIComponent(taskId)}/actions`, {
        method: 'POST',
        expectedVersion,
        body: input,
    });
}

// Fetches chronological attempts for a task.
export async function fetchTaskAttempts(taskId: string): Promise<AttemptResponse[]> {
    const resp = await apiRequest<TaskAttemptsListResponse>(
        `/tasks/${encodeURIComponent(taskId)}/attempts`,
    );
    return resp.attempts;
}

// Fetches a single attempt response.
export async function fetchAttempt(attemptId: string): Promise<AttemptResponse> {
    return apiRequest<AttemptResponse>(`/attempts/${encodeURIComponent(attemptId)}`);
}

// Fetches changed/untracked worktree files, unified diffs, and scope status for an attempt.
export async function fetchAttemptDiff(attemptId: string): Promise<TaskDiffResponse> {
    return apiRequest<TaskDiffResponse>(`/attempts/${encodeURIComponent(attemptId)}/diff`);
}

// Sends a steer instruction bound to expectedTurnId.
export async function steerAttempt(
    attemptId: string,
    input: SteerTurnRequest,
): Promise<AttemptResponse> {
    return apiRequest<AttemptResponse>(`/attempts/${encodeURIComponent(attemptId)}/steer`, {
        method: 'POST',
        body: input,
    });
}

// Sends a follow-up turn to an idle bound attempt.
export async function followUpAttempt(
    attemptId: string,
    input: FollowUpTurnRequest,
): Promise<AttemptResponse> {
    return apiRequest<AttemptResponse>(`/attempts/${encodeURIComponent(attemptId)}/follow-up`, {
        method: 'POST',
        body: input,
    });
}

// Requests interruption of an active attempt turn without workspace rollback.
export async function interruptAttempt(
    attemptId: string,
    input: InterruptTurnRequest,
): Promise<AttemptResponse> {
    return apiRequest<AttemptResponse>(`/attempts/${encodeURIComponent(attemptId)}/interrupt`, {
        method: 'POST',
        body: input,
    });
}

// Fetches logical agents registered across projects.
export async function fetchAgents(): Promise<AgentSummary[]> {
    const resp = await apiRequest<AgentsListResponse>('/agents');
    return resp.agents;
}

// Fetches approval requests, optionally filtered by state.
export async function fetchApprovals(state?: ApprovalState): Promise<ApprovalRecord[]> {
    const query = state !== undefined ? `?state=${encodeURIComponent(state)}` : '';
    const resp = await apiRequest<ApprovalsListResponse>(`/approvals${query}`);
    return resp.approvals;
}

// Submits a human decision (allow_once or deny) for a pending approval.
export async function decideApproval(
    approvalId: string,
    input: ApprovalDecisionRequest,
): Promise<ApprovalRecord> {
    const resp = await apiRequest<ApprovalResponse>(
        `/approvals/${encodeURIComponent(approvalId)}/decision`,
        {
            method: 'POST',
            body: input,
        },
    );
    return resp.approval;
}

// Fetches normalized per-turn usage records optionally filtered by internal threadId.
export async function fetchTurnUsage(threadId?: string): Promise<TurnUsageRecord[]> {
    const query = threadId !== undefined ? `?threadId=${encodeURIComponent(threadId)}` : '';
    const resp = await apiRequest<TurnUsageListResponse>(`/usage/turns${query}`);
    return resp.records;
}

export interface FetchEventsOptions {
    tail?: boolean;
    projectId?: string;
    taskId?: string;
    attemptId?: string;
    type?: string;
}

// Fetches cursor-paginated events after an optional monotonic sequence cursor.
export async function fetchEvents(
    afterSeq = 0,
    limit = 100,
    options: FetchEventsOptions = {},
): Promise<EventListResponse> {
    const params = new URLSearchParams({
        afterSeq: String(afterSeq),
        limit: String(limit),
    });
    if (options.tail) {
        params.set('tail', 'true');
    }
    if (options.projectId !== undefined) {
        params.set('projectId', options.projectId);
    }
    if (options.taskId !== undefined) {
        params.set('taskId', options.taskId);
    }
    if (options.attemptId !== undefined) {
        params.set('attemptId', options.attemptId);
    }
    if (options.type !== undefined) {
        params.set('type', options.type);
    }
    return apiRequest<EventListResponse>(`/events?${params.toString()}`);
}

// Fetches verified redacted artifact metadata and text content.
export async function fetchArtifact(artifactId: string): Promise<ArtifactGetResponse> {
    return apiRequest<ArtifactGetResponse>(`/artifacts/${encodeURIComponent(artifactId)}`);
}

// Fetches durable command operation status.
export async function fetchOperation(operationId: string): Promise<OperationStatusResponse> {
    return apiRequest<OperationStatusResponse>(`/operations/${encodeURIComponent(operationId)}`);
}

// Fetches current global emergency stop state.
export async function fetchControlState(): Promise<ControlStateResponse> {
    return apiRequest<ControlStateResponse>('/control/state');
}

// Triggers persistent global Emergency Stop.
export async function triggerEmergencyStop(reason: string): Promise<ControlStateResponse> {
    return apiRequest<ControlStateResponse>('/control/emergency-stop', {
        method: 'POST',
        body: { reason },
    });
}

// Re-enables admission after Emergency Stop with an audited reason.
export async function reenableControl(reason: string): Promise<ControlStateResponse> {
    return apiRequest<ControlStateResponse>('/control/re-enable', {
        method: 'POST',
        body: { reason },
    });
}

// Fetches effective global settings and optimistic revision.
export async function fetchSettings(): Promise<SettingsResponse> {
    return apiRequest<SettingsResponse>('/settings');
}

// Validates candidate global settings patch without persisting.
export async function validateSettings(
    config: Record<string, unknown>,
): Promise<ValidateSettingsResponse> {
    return apiRequest<ValidateSettingsResponse>('/settings/validate', {
        method: 'POST',
        body: { config },
    });
}

// Applies global settings patch with If-Match optimistic revision lock.
export async function applySettings(
    expectedRevision: number,
    config: Record<string, unknown>,
    reason: string,
): Promise<SettingsResponse> {
    return apiRequest<SettingsResponse>('/settings', {
        method: 'PATCH',
        expectedVersion: expectedRevision,
        body: { config, reason },
    });
}

// Validates a DAG workflow definition without DB or Git side effects (AC-06).
export async function validateWorkflow(
    input: ValidateWorkflowRequest,
    projectId?: string,
): Promise<WorkflowValidationResponse> {
    const query = projectId !== undefined ? `?projectId=${encodeURIComponent(projectId)}` : '';
    return apiRequest<WorkflowValidationResponse>(`/workflows/validate${query}`, {
        method: 'POST',
        body: input,
    });
}

// Fetches persisted workflow definitions optionally filtered by projectId.
export async function fetchWorkflows(projectId?: string): Promise<WorkflowDefinitionRecord[]> {
    const query = projectId !== undefined ? `?projectId=${encodeURIComponent(projectId)}` : '';
    const resp = await apiRequest<WorkflowDefinitionsListResponse>(`/workflows${query}`);
    return resp.workflows;
}

// Validates and persists an immutable versioned workflow definition.
export async function createWorkflow(
    input: CreateWorkflowRequest,
): Promise<WorkflowDefinitionRecord> {
    const resp = await apiRequest<WorkflowDefinitionResponse>('/workflows', {
        method: 'POST',
        body: input,
    });
    return resp.workflow;
}

// Fetches a persisted workflow definition by ID.
export async function fetchWorkflow(workflowId: string): Promise<WorkflowDefinitionRecord> {
    const resp = await apiRequest<WorkflowDefinitionResponse>(
        `/workflows/${encodeURIComponent(workflowId)}`,
    );
    return resp.workflow;
}

export interface FetchRunsOptions {
    projectId?: string;
    status?: RunStatus;
}

// Lists workflow runs with task summary counts, blocking reasons, and token totals.
export async function fetchRuns(options: FetchRunsOptions = {}): Promise<RunSummary[]> {
    const params = new URLSearchParams();
    if (options.projectId !== undefined) {
        params.set('projectId', options.projectId);
    }
    if (options.status !== undefined) {
        params.set('status', options.status);
    }
    const qs = params.toString();
    const resp = await apiRequest<RunsListResponse>(qs.length > 0 ? `/runs?${qs}` : '/runs');
    return resp.runs;
}

// Instantiates and optionally starts a DAG workflow run from a workflow definition.
export async function createRun(input: CreateRunRequest): Promise<RunDetailResponse> {
    return apiRequest<RunDetailResponse>('/runs', {
        method: 'POST',
        body: input,
    });
}

// Fetches full control-room detail for a workflow run.
export async function fetchRunDetail(runId: string): Promise<RunDetailResponse> {
    return apiRequest<RunDetailResponse>(`/runs/${encodeURIComponent(runId)}`);
}

// Executes a version-checked run control action (start|pause_admission|pause_interrupt|resume|cancel).
export async function performRunAction(
    runId: string,
    input: RunActionRequest,
    expectedVersion: number,
): Promise<RunDetailResponse> {
    return apiRequest<RunDetailResponse>(`/runs/${encodeURIComponent(runId)}/actions`, {
        method: 'POST',
        expectedVersion,
        body: input,
    });
}

// Marks a manual task dependency edge satisfied and wakes the scheduler.
export async function satisfyManualDependency(
    taskId: string,
    depId: string,
    input: SatisfyManualDepRequest,
): Promise<TaskResponse> {
    return apiRequest<TaskResponse>(
        `/tasks/${encodeURIComponent(taskId)}/dependencies/${encodeURIComponent(depId)}/satisfy`,
        {
            method: 'POST',
            body: input,
        },
    );
}

// Fetches integration candidate details, target divergence status, gates, and findings.
export async function fetchRunCandidate(runId: string): Promise<CandidateDetailResponse> {
    return apiRequest<CandidateDetailResponse>(`/runs/${encodeURIComponent(runId)}/candidate`);
}

// Builds or rebuilds the run integration candidate and executes candidate gates/review.
export async function buildRunCandidate(
    runId: string,
    input: BuildCandidateRequest = {},
): Promise<CandidateDetailResponse> {
    return apiRequest<CandidateDetailResponse>(
        `/runs/${encodeURIComponent(runId)}/candidate/build`,
        {
            method: 'POST',
            body: input,
        },
    );
}

// Explicitly accepts a verified integration candidate without pushing (AC-45).
export async function acceptRunCandidate(
    runId: string,
    input: AcceptCandidateRequest,
    expectedVersion?: number,
): Promise<CandidateDetailResponse> {
    return apiRequest<CandidateDetailResponse>(
        `/runs/${encodeURIComponent(runId)}/candidate/accept`,
        {
            method: 'POST',
            ...(expectedVersion !== undefined ? { expectedVersion } : {}),
            body: input,
        },
    );
}

// Explicitly applies an ACCEPTED candidate to the local target branch with divergence guards.
export async function applyRunCandidate(
    runId: string,
    input: ApplyCandidateRequest,
    expectedVersion?: number,
): Promise<CandidateDetailResponse> {
    return apiRequest<CandidateDetailResponse>(
        `/runs/${encodeURIComponent(runId)}/candidate/apply`,
        {
            method: 'POST',
            ...(expectedVersion !== undefined ? { expectedVersion } : {}),
            body: input,
        },
    );
}

// Generates and returns a unified diff patch artifact for the run integration candidate.
export async function exportRunCandidatePatch(
    runId: string,
    input: ExportPatchRequest = { reason: '' },
): Promise<ExportPatchResponse> {
    return apiRequest<ExportPatchResponse>(
        `/runs/${encodeURIComponent(runId)}/candidate/export-patch`,
        {
            method: 'POST',
            body: input,
        },
    );
}

export interface FetchGatesOptions {
    projectId?: string;
    runId?: string;
    taskId?: string;
    includeStale?: boolean;
}

// Lists project gate definitions and gate execution runs matching optional filters.
export async function fetchGates(options: FetchGatesOptions = {}): Promise<GateRunsListResponse> {
    const params = new URLSearchParams();
    if (options.projectId !== undefined) {
        params.set('projectId', options.projectId);
    }
    if (options.runId !== undefined) {
        params.set('runId', options.runId);
    }
    if (options.taskId !== undefined) {
        params.set('taskId', options.taskId);
    }
    if (options.includeStale !== undefined) {
        params.set('includeStale', String(options.includeStale));
    }
    const qs = params.toString();
    return apiRequest<GateRunsListResponse>(qs.length > 0 ? `/gates?${qs}` : '/gates');
}

// Re-executes a gate run against the current non-active candidate SHA.
export async function rerunGate(
    gateRunId: string,
    input: RerunGateRequest = { reason: '' },
): Promise<GateRunView> {
    const resp = await apiRequest<GateRunResponse>(
        `/gates/${encodeURIComponent(gateRunId)}/rerun`,
        {
            method: 'POST',
            body: input,
        },
    );
    return resp.gateRun;
}

// Attaches explicit manual verification evidence to a gate run (AC-43).
export async function recordManualGateEvidence(
    gateRunId: string,
    input: ManualGateEvidenceRequest,
): Promise<GateRunView> {
    const resp = await apiRequest<GateRunResponse>(
        `/gates/${encodeURIComponent(gateRunId)}/manual-evidence`,
        {
            method: 'POST',
            body: input,
        },
    );
    return resp.gateRun;
}

// Explicitly waives an allowed non-invariant gate run with an audited reason.
export async function waiveGate(gateRunId: string, input: WaiveGateRequest): Promise<GateRunView> {
    const resp = await apiRequest<GateRunResponse>(
        `/gates/${encodeURIComponent(gateRunId)}/waive`,
        {
            method: 'POST',
            body: input,
        },
    );
    return resp.gateRun;
}

// Registers and approves a command gate template (build/lint/tests) for a project.
export async function createProjectGateDefinition(
    projectId: string,
    input: CreateGateDefinitionRequest,
): Promise<GateDefinitionView> {
    const resp = await apiRequest<GateDefinitionResponse>(
        `/projects/${encodeURIComponent(projectId)}/gates`,
        {
            method: 'POST',
            body: input,
        },
    );
    return resp.gateDefinition;
}

// Previews or executes ownership-verified cleanup for a managed Git worktree workspace.
export async function cleanupWorkspace(
    workspaceId: string,
    input: CleanupWorkspaceRequest,
): Promise<CleanupWorkspaceResponse> {
    return apiRequest<CleanupWorkspaceResponse>(
        `/workspaces/${encodeURIComponent(workspaceId)}/cleanup`,
        {
            method: 'POST',
            body: input,
        },
    );
}

// Lists registered agent profiles.
export async function fetchProfiles(): Promise<AgentProfileSummary[]> {
    const resp = await apiRequest<ProfilesListResponse>('/profiles');
    return resp.profiles;
}

// Creates a DRAFT workflow run before read-only Codex planner generation.
export async function createDraftRun(input: CreateDraftRunRequest): Promise<RunDetailResponse> {
    return apiRequest<RunDetailResponse>('/runs/draft', {
        method: 'POST',
        body: input,
    });
}

// Runs the read-only Codex planner with bounded repair turns to generate a plan revision.
export async function generatePlan(
    runId: string,
    input: Partial<GeneratePlanRequest> = {},
): Promise<PlanRevisionResponse> {
    return apiRequest<PlanRevisionResponse>(`/runs/${encodeURIComponent(runId)}/plan/generate`, {
        method: 'POST',
        body: input,
    });
}

// Creates a new plan revision from user answers/instruction or direct definition edits.
export async function revisePlan(
    runId: string,
    input: Partial<RevisePlanRequest>,
): Promise<PlanRevisionResponse> {
    return apiRequest<PlanRevisionResponse>(`/runs/${encodeURIComponent(runId)}/plan/revise`, {
        method: 'POST',
        body: input,
    });
}

// Approves a validated plan revision matching expected revision and hash, starting execution.
export async function approvePlan(
    runId: string,
    input: ApprovePlanRequest,
): Promise<RunDetailResponse> {
    return apiRequest<RunDetailResponse>(`/runs/${encodeURIComponent(runId)}/approve-plan`, {
        method: 'POST',
        body: input,
    });
}

// Lists all plan revisions, diffs, and validation results for a run.
export async function listPlanRevisions(runId: string): Promise<PlanRevisionView[]> {
    const resp = await apiRequest<PlanRevisionsListResponse>(
        `/runs/${encodeURIComponent(runId)}/plan/revisions`,
    );
    return resp.revisions;
}

// Lists built-in and custom workflow templates optionally filtered by category.
export async function listTemplates(category?: TemplateCategory): Promise<WorkflowTemplateView[]> {
    const query = category !== undefined ? `?category=${encodeURIComponent(category)}` : '';
    const resp = await apiRequest<WorkflowTemplatesListResponse>(`/templates${query}`);
    return resp.templates;
}

// Safely parses, validates, and persists a workflow template.
export async function importTemplate(input: ImportTemplateRequest): Promise<WorkflowTemplateView> {
    const resp = await apiRequest<WorkflowTemplateResponse>('/templates', {
        method: 'POST',
        body: input,
    });
    return resp.template;
}

// Exports a persisted workflow template in deterministic JSON or YAML format.
export async function exportTemplate(
    templateId: string,
    format: 'json' | 'yaml' = 'yaml',
): Promise<ExportTemplateResponse> {
    return apiRequest<ExportTemplateResponse>(
        `/templates/${encodeURIComponent(templateId)}/export?format=${encodeURIComponent(format)}`,
    );
}

// Proposes a bounded replan for an active workflow run.
export async function createReplan(
    runId: string,
    input: CreateReplanRequest,
): Promise<ReplanProposalView> {
    const resp = await apiRequest<ReplanProposalResponse>(
        `/runs/${encodeURIComponent(runId)}/replan`,
        {
            method: 'POST',
            body: input,
        },
    );
    return resp.proposal;
}

// Approves a pending replan proposal and reconciles the active DAG in-place.
export async function approveReplan(
    runId: string,
    propId: string,
    input: Partial<DecideReplanRequest> = {},
): Promise<RunDetailResponse> {
    return apiRequest<RunDetailResponse>(
        `/runs/${encodeURIComponent(runId)}/replan/${encodeURIComponent(propId)}/approve`,
        {
            method: 'POST',
            body: { reason: input.reason ?? '' },
        },
    );
}

// Rejects a pending replan proposal with an audited reason.
export async function rejectReplan(
    runId: string,
    propId: string,
    input: DecideReplanRequest,
): Promise<ReplanProposalView> {
    const resp = await apiRequest<ReplanProposalResponse>(
        `/runs/${encodeURIComponent(runId)}/replan/${encodeURIComponent(propId)}/reject`,
        {
            method: 'POST',
            body: input,
        },
    );
    return resp.proposal;
}

// Creates an immutable handoff bundle, expires prior steers, and re-readies or dispatches the task.
export async function handoffTask(
    taskId: string,
    input: HandoffTaskRequest,
): Promise<HandoffBundleResponse> {
    return apiRequest<HandoffBundleResponse>(`/tasks/${encodeURIComponent(taskId)}/handoff`, {
        method: 'POST',
        body: input,
    });
}

export interface ListMessagesOptions {
    taskId?: string;
    type?: MessageType;
    state?: MessageDeliveryState;
}

// Lists message bus records for a workflow run with optional task/type/state filters.
export async function listMessages(
    runId: string,
    options: ListMessagesOptions = {},
): Promise<MessageView[]> {
    const params = new URLSearchParams();
    if (options.taskId !== undefined) {
        params.set('taskId', options.taskId);
    }
    if (options.type !== undefined) {
        params.set('type', options.type);
    }
    if (options.state !== undefined) {
        params.set('state', options.state);
    }
    const qs = params.toString();
    const resp = await apiRequest<MessagesListResponse>(
        `/runs/${encodeURIComponent(runId)}/messages${qs.length > 0 ? `?${qs}` : ''}`,
    );
    return resp.messages;
}

// Sends a run message, answers an open question, or triggers CONTRACT_CHANGED invalidation.
export async function sendMessage(
    runId: string,
    input: Omit<SendMessageRequest, 'artifactRefs'> & { artifactRefs?: string[] },
): Promise<MessageView> {
    const resp = await apiRequest<MessageResponse>(`/runs/${encodeURIComponent(runId)}/messages`, {
        method: 'POST',
        body: {
            ...input,
            artifactRefs: input.artifactRefs ?? [],
        },
    });
    return resp.message;
}

// Resolves a STALE or upstream-affected running task via continue or restart.
export async function resolveStaleTask(
    taskId: string,
    input: ResolveStaleTaskRequest,
): Promise<TaskResponse> {
    return apiRequest<TaskResponse>(`/tasks/${encodeURIComponent(taskId)}/stale-resolve`, {
        method: 'POST',
        body: input,
    });
}

// Lists intermediate condition='code' integration snapshots for a workflow run.
export async function listSnapshots(runId: string): Promise<IntegrationSnapshotView[]> {
    const resp = await apiRequest<SnapshotsListResponse>(
        `/runs/${encodeURIComponent(runId)}/snapshots`,
    );
    return resp.snapshots;
}

// Fetches single integration snapshot details and its Q-09 snapshot gate runs.
export async function getSnapshot(snapshotId: string): Promise<SnapshotResponse> {
    return apiRequest<SnapshotResponse>(`/snapshots/${encodeURIComponent(snapshotId)}`);
}

export interface FetchAlertsOptions {
    state?: AlertState;
    severity?: AlertSeverity;
    runId?: string;
    taskId?: string;
}

// Lists deterministic/semantic alerts alongside deduplicated risk score and open critical count.
export async function fetchAlerts(options: FetchAlertsOptions = {}): Promise<AlertsListResponse> {
    const params = new URLSearchParams();
    if (options.state !== undefined) {
        params.set('state', options.state);
    }
    if (options.severity !== undefined) {
        params.set('severity', options.severity);
    }
    if (options.runId !== undefined) {
        params.set('runId', options.runId);
    }
    if (options.taskId !== undefined) {
        params.set('taskId', options.taskId);
    }
    const qs = params.toString();
    return apiRequest<AlertsListResponse>(`/alerts${qs.length > 0 ? `?${qs}` : ''}`);
}

// Acknowledges, dismisses, or resolves an alert using If-Match version concurrency.
export async function performAlertAction(
    alertId: string,
    input: AlertActionRequest,
    expectedVersion: number,
): Promise<AlertView> {
    const resp = await apiRequest<AlertResponse>(`/alerts/${encodeURIComponent(alertId)}/actions`, {
        method: 'POST',
        body: input,
        expectedVersion,
    });
    return resp.alert;
}

// Explicitly triggers read-only Codex Supervisor assessment for an alert.
export async function assessAlertWithSupervisor(alertId: string): Promise<RecommendationView> {
    const resp = await apiRequest<RecommendationResponse>('/supervisor/assess', {
        method: 'POST',
        body: { alertId },
    });
    return resp.recommendation;
}

export interface FetchRecommendationsOptions {
    alertId?: string;
    runId?: string;
    status?: RecommendationStatus;
}

// Lists Supervisor recommendations filtered by alertId, runId, or status.
export async function fetchRecommendations(
    options: FetchRecommendationsOptions = {},
): Promise<RecommendationView[]> {
    const params = new URLSearchParams();
    if (options.alertId !== undefined) {
        params.set('alertId', options.alertId);
    }
    if (options.runId !== undefined) {
        params.set('runId', options.runId);
    }
    if (options.status !== undefined) {
        params.set('status', options.status);
    }
    const qs = params.toString();
    const resp = await apiRequest<RecommendationsListResponse>(
        `/recommendations${qs.length > 0 ? `?${qs}` : ''}`,
    );
    return resp.recommendations;
}

// Approves a pending Supervisor recommendation and executes it through normal control services.
export async function approveRecommendation(
    recId: string,
    reason = '',
): Promise<RecommendationActionResponse> {
    return apiRequest<RecommendationActionResponse>(
        `/recommendations/${encodeURIComponent(recId)}/approve`,
        {
            method: 'POST',
            body: { reason },
        },
    );
}

// Rejects a pending Supervisor recommendation with an audited reason.
export async function rejectRecommendation(
    recId: string,
    reason: string,
): Promise<RecommendationView> {
    const resp = await apiRequest<RecommendationResponse>(
        `/recommendations/${encodeURIComponent(recId)}/reject`,
        {
            method: 'POST',
            body: { reason },
        },
    );
    return resp.recommendation;
}

export interface FetchPromptUsageOptions {
    projectId?: string;
    runId?: string;
    taskId?: string;
    agentId?: string;
    source?: string;
    status?: string;
    model?: string;
    fromMs?: number;
    toMs?: number;
    tz?: string;
    sortBy?: string;
    sortDir?: 'asc' | 'desc';
    page?: number;
    pageSize?: number;
}

// Builds URLSearchParams for prompt usage history and export endpoints.
function buildPromptUsageParams(options: FetchPromptUsageOptions): URLSearchParams {
    const params = new URLSearchParams();
    if (options.projectId) {
        params.set('projectId', options.projectId);
    }
    if (options.runId) {
        params.set('runId', options.runId);
    }
    if (options.taskId) {
        params.set('taskId', options.taskId);
    }
    if (options.agentId) {
        params.set('agentId', options.agentId);
    }
    if (options.source) {
        params.set('source', options.source);
    }
    if (options.status) {
        params.set('status', options.status);
    }
    if (options.model) {
        params.set('model', options.model);
    }
    if (options.fromMs !== undefined) {
        params.set('fromMs', String(options.fromMs));
    }
    if (options.toMs !== undefined) {
        params.set('toMs', String(options.toMs));
    }
    if (options.tz) {
        params.set('tz', options.tz);
    }
    if (options.sortBy) {
        params.set('sortBy', options.sortBy);
    }
    if (options.sortDir) {
        params.set('sortDir', options.sortDir);
    }
    if (options.page !== undefined) {
        params.set('page', String(options.page));
    }
    if (options.pageSize !== undefined) {
        params.set('pageSize', String(options.pageSize));
    }
    return params;
}

// Fetches paginated prompt/turn usage history with disjoint subtotals and coverage disclosures.
export async function fetchPromptUsageHistory(
    options: FetchPromptUsageOptions = {},
): Promise<PromptUsageHistoryResponse> {
    const params = buildPromptUsageParams(options);
    const qs = params.toString();
    return apiRequest<PromptUsageHistoryResponse>(`/usage/prompts${qs.length > 0 ? `?${qs}` : ''}`);
}

// Fetches grouped token usage aggregates and weighted cache hit breakdown.
export async function fetchUsageAggregates(options: {
    groupBy: 'agent' | 'role' | 'task' | 'run' | 'project' | 'day';
    window?: string;
    projectId?: string;
    runId?: string;
    tz?: string;
}): Promise<UsageAggregatesResponse> {
    const params = new URLSearchParams({ groupBy: options.groupBy });
    if (options.window) {
        params.set('window', options.window);
    }
    if (options.projectId) {
        params.set('projectId', options.projectId);
    }
    if (options.runId) {
        params.set('runId', options.runId);
    }
    if (options.tz) {
        params.set('tz', options.tz);
    }
    return apiRequest<UsageAggregatesResponse>(`/usage/aggregates?${params.toString()}`);
}

// Downloads prompt usage export as raw CSV or JSON text from /api/v1/usage/export.
export async function exportPromptUsage(
    format: 'csv' | 'json',
    options: FetchPromptUsageOptions = {},
): Promise<string> {
    const params = buildPromptUsageParams(options);
    params.set('format', format);
    const response = await fetch(`/api/v1/usage/export?${params.toString()}`, {
        method: 'GET',
        credentials: 'same-origin',
    });
    if (!response.ok) {
        throw new ApiClientError(
            response.status,
            'EXPORT_ERROR',
            `Usage export failed with status ${String(response.status)}`,
            '',
            false,
            {},
        );
    }
    return response.text();
}

// Fetches analytics turn bars, group breakdowns, process metrics, and approval load summary.
export async function fetchAnalytics(
    options: {
        window?: 'today' | '7d' | '30d';
        projectId?: string;
        runId?: string;
        tz?: string;
    } = {},
): Promise<AnalyticsResponse> {
    const params = new URLSearchParams();
    if (options.window) {
        params.set('window', options.window);
    }
    if (options.projectId) {
        params.set('projectId', options.projectId);
    }
    if (options.runId) {
        params.set('runId', options.runId);
    }
    if (options.tz) {
        params.set('tz', options.tz);
    }
    const qs = params.toString();
    return apiRequest<AnalyticsResponse>(`/analytics${qs.length > 0 ? `?${qs}` : ''}`);
}

// Imports read-only Codex threads via thread/list + thread/read.
export async function importExternalThreads(
    input: Partial<ImportThreadsRequest> = {},
): Promise<ExternalSessionSummary[]> {
    const resp = await apiRequest<ExternalSessionsListResponse>('/runtime/import-threads', {
        method: 'POST',
        body: {
            ...(input.cwd !== undefined ? { cwd: input.cwd } : {}),
            ...(input.limit !== undefined ? { limit: input.limit } : {}),
        },
    });
    return resp.sessions;
}

// Lists read-only IMPORTED and OBSERVED external Codex sessions.
export async function fetchExternalSessions(
    origin?: ExternalSessionOrigin,
): Promise<ExternalSessionSummary[]> {
    const qs = origin !== undefined ? `?origin=${encodeURIComponent(origin)}` : '';
    const resp = await apiRequest<ExternalSessionsListResponse>(`/sessions/external${qs}`);
    return resp.sessions;
}

// Fetches read-only turn and usage details for a single external session.
export async function fetchExternalSessionDetail(
    sessionId: string,
): Promise<ExternalSessionDetailResponse> {
    return apiRequest<ExternalSessionDetailResponse>(
        `/sessions/external/${encodeURIComponent(sessionId)}`,
    );
}

// Triggers one read-only ObservedLogWatcher scan of Codex session logs.
export async function pollObservedSessions(): Promise<ObservedStatusResponse> {
    return apiRequest<ObservedStatusResponse>('/runtime/observed/poll', { method: 'POST' });
}

// Fetches the verified native subagent parent-child thread tree for a thread.
export async function fetchThreadTree(threadId: string): Promise<ThreadTreeResponse> {
    return apiRequest<ThreadTreeResponse>(`/threads/${encodeURIComponent(threadId)}/tree`);
}

// Fetches local OS notification opt-in state, snooze expiry, and critical badge count.
export async function fetchNotificationsState(): Promise<NotificationsStateResponse> {
    return apiRequest<NotificationsStateResponse>('/notifications');
}

// Snoozes non-critical OS notifications for `minutes` (0 clears active snooze).
export async function snoozeNotifications(minutes: number): Promise<NotificationsStateResponse> {
    return apiRequest<NotificationsStateResponse>('/notifications/snooze', {
        method: 'POST',
        body: { minutes },
    });
}

// Lists recorded SQLite and artifact backup bundles ordered newest-first.
export async function listBackups(limit = 50): Promise<BackupRecordView[]> {
    const resp = await apiRequest<BackupListResponse>(`/backups?limit=${String(limit)}`);
    return resp.backups;
}

// Creates a credential-free SQLite and artifact backup bundle with SHA-256 manifest.
export async function createBackup(input: CreateBackupRequest = {}): Promise<BackupRecordView> {
    return apiRequest<BackupRecordView>('/backups', {
        method: 'POST',
        body: input,
    });
}

// Previews (dryRun: true) or executes export-before-prune retention cleanup.
export async function pruneRetention(input: RetentionPruneRequest): Promise<RetentionSummaryView> {
    return apiRequest<RetentionSummaryView>('/retention/prune', {
        method: 'POST',
        body: input,
    });
}

// Exports redacted telemetry, audit, usage, and gate metadata for a scope to 0600 JSON.
export async function createDataExport(input: DataExportRequest = {}): Promise<DataExportResponse> {
    return apiRequest<DataExportResponse>('/exports', {
        method: 'POST',
        body: input,
    });
}

// Fetches read-only database integrity and setup diagnostics.
export async function fetchSetupDiagnostics(): Promise<SetupStatusResponse> {
    return apiRequest<SetupStatusResponse>('/setup');
}
