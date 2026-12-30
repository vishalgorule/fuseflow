export type Role = 'viewer' | 'operator' | 'admin';

export interface UserView {
  userId: string;
  username: string;
  role: Role;
  namespaces: string[];
  disabled: boolean;
  createdAt?: string;
  updatedAt?: string;
}

export interface MeView {
  subject: string;
  username: string;
  role: Role;
  scope: string;
  namespaces: string[];
  user: boolean;
}

export interface SessionResponse {
  accessToken: string;
  token?: string;
  refreshToken: string;
  expiresIn: number;
  user: UserView;
}

export interface WorkflowExecution {
  namespaceId?: string;
  workflowId: string;
  runId: string;
  workflowType: string;
  taskQueue: string;
  status: string;
  startTime?: string;
  closeTime?: string | null;
  executionTime?: number | null;
  historyLength?: number;
  memoJson?: string | null;
  parentWorkflowId?: string | null;
  rootWorkflowId?: string | null;
  updateTime?: string;
}

export interface WorkflowListResponse {
  executions: WorkflowExecution[];
  nextPageToken?: string | null;
}

export interface WorkflowDescription {
  namespaceId: string;
  workflowId: string;
  runId: string;
  workflowType: string;
  taskQueue: string;
  status: string;
  startTime?: string;
  closeTime?: string | null;
  historyLength: number;
  buildId?: string | null;
  memoJson?: string | null;
  searchAttributesJson?: string | null;
  pendingWorkflowTask?: {
    scheduledEventId: number;
    startedEventId: number;
    attempt: number;
    taskQueue: string;
    started: boolean;
  } | null;
  pendingActivities: Array<{
    activityId: string;
    activityType: string;
    taskQueue: string;
    attempt: number;
    scheduledEventId: number;
    startedEventId: number;
    started: boolean;
  }>;
  cancelRequested: boolean;
  pendingChildren: Array<{
    childWorkflowId: string;
    workflowType: string;
    taskQueue: string;
    parentClosePolicy: string;
    started: boolean;
    runId?: string;
  }>;
  pendingTimers: Array<{ timerId: string; fireAt: string }>;
  pendingUpdates: Array<{ updateId: string; name: string; status: string }>;
}

export interface HistoryEvent {
  eventId: number;
  eventTime?: string;
  eventType: string;
  data?: unknown;
}

export interface HistoryResponse {
  events: HistoryEvent[];
  nextPageToken?: string | null;
  archived?: boolean;
}

export interface StartWorkflowResponse {
  namespace: string;
  workflowId: string;
  runId: string;
  started?: boolean;
}

export interface SignalResponse {
  [key: string]: unknown;
}

export interface QueryResponse {
  queryType: string;
  result?: unknown;
  failure?: unknown;
}

export interface UpdateResponse {
  updateId: string;
  stage: string;
  result?: unknown;
  failure?: unknown;
}

export interface TaskQueueMetadata {
  namespaceId?: string;
  name: string;
  partitionCount: number;
  rateLimitOpsPerSec?: number | null;
  versioningJson?: string | null;
  createdAt?: string;
  lastUsedAt?: string;
}

export interface TaskQueueDescription extends TaskQueueMetadata {
  readyBacklog: number;
  dispatchedBacklog: number;
  pollers?: Array<{
    identity: string;
    buildId?: string | null;
    sticky: boolean;
    partitionKey?: string;
    lastAccess?: string;
  }>;
  oldestReadyAt?: string | null;
  noPollerAlert?: boolean;
}

export interface ScheduleSummary {
  scheduleId: string;
  spec: Record<string, unknown>;
  action: Record<string, unknown>;
  overlapPolicy: string;
  catchUpWindowMs: number;
  jitterMs: number;
  paused: boolean;
  nextFireTime?: string | null;
  lastFireTime?: string | null;
  version: number;
  createdAt?: string;
  updatedAt?: string;
  recentRuns?: ScheduleRun[];
}

export interface ScheduleRun {
  fireTime: string;
  fireKey: string;
  workflowId?: string;
  runId?: string;
  outcome?: string;
  message?: string;
  createdAt?: string;
}

export interface NamespaceRecord {
  namespaceId: string;
  name: string;
  description?: string | null;
  ownerEmail?: string | null;
  status: string;
  retentionDays?: number;
  apiRateLimitRps?: number;
  taskQueueRateLimitOps?: number;
  historyArchival?: boolean;
  visibilityArchival?: boolean;
  archivalUri?: string | null;
  createdAt?: string;
  updatedAt?: string;
}

export interface ApiKeyRecord {
  keyId: string;
  namespace?: string | null;
  scope: string;
  createdAt?: string;
  revokedAt?: string | null;
  lastUsedAt?: string | null;
}

export interface CreatedApiKey extends ApiKeyRecord {
  apiKey: string;
  key?: string;
}

export interface SearchAttributeRecord {
  name: string;
  type: string;
  createdAt?: string;
}

export interface ClusterInfo {
  [key: string]: unknown;
}
