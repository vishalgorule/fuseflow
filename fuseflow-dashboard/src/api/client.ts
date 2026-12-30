import type {
  ApiKeyRecord,
  ClusterInfo,
  CreatedApiKey,
  HistoryResponse,
  MeView,
  NamespaceRecord,
  QueryResponse,
  ScheduleRun,
  ScheduleSummary,
  SearchAttributeRecord,
  SessionResponse,
  SignalResponse,
  StartWorkflowResponse,
  TaskQueueDescription,
  TaskQueueMetadata,
  UpdateResponse,
  UserView,
  WorkflowDescription,
  WorkflowListResponse,
} from './types';

export class ApiError extends Error {
  status: number;
  code: string;
  details: unknown;
  requestId?: string | null;

  constructor(
    status: number,
    code: string,
    message: string,
    details?: unknown,
    requestId?: string | null,
  ) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
    this.details = details;
    this.requestId = requestId;
  }
}

type QueryValue = string | number | boolean | null | undefined;

export interface RequestOptions {
  query?: Record<string, QueryValue>;
  body?: unknown;
  signal?: AbortSignal;
  timeoutMs?: number;
  auth?: boolean;
  retry?: boolean;
}

let accessToken: string | null = null;
let refreshToken: string | null = null;
let sessionExpiredHandler: (() => void) | null = null;
let refreshInFlight: Promise<string | null> | null = null;

export function setSessionExpiredHandler(handler: (() => void) | null): void {
  sessionExpiredHandler = handler;
}

export function getAccessToken(): string | null {
  return accessToken;
}

export function resetApiClientForTests(): void {
  accessToken = null;
  refreshToken = null;
  sessionExpiredHandler = null;
  refreshInFlight = null;
}

function hasSessionMarker(): boolean {
  if (typeof document === 'undefined') return false;
  return document.cookie.split('; ').includes('fuseflow_session=1');
}

function clearSessionMarker(): void {
  if (typeof document !== 'undefined') {
    document.cookie = 'fuseflow_session=; Max-Age=0; path=/';
  }
}

function baseUrl(): string {
  const configured = import.meta.env.VITE_API_BASE_URL as string | undefined;
  return configured ? configured.replace(/\/$/, '') : '';
}

function buildUrl(path: string, query?: Record<string, QueryValue>): string {
  const params = new URLSearchParams();
  if (query) {
    for (const [key, value] of Object.entries(query)) {
      if (value !== undefined && value !== null && value !== '') {
        params.set(key, String(value));
      }
    }
  }
  const suffix = params.toString();
  return `${baseUrl()}${path}${suffix ? `?${suffix}` : ''}`;
}

function sleep(milliseconds: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new DOMException('Aborted', 'AbortError'));
      return;
    }
    const timer = window.setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, milliseconds);
    const onAbort = () => {
      window.clearTimeout(timer);
      reject(new DOMException('Aborted', 'AbortError'));
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

interface RawResponse {
  status: number;
  ok: boolean;
  bodyText: string;
  contentType: string;
}

async function rawFetch(
  url: string,
  init: RequestInit,
  timeoutMs: number | undefined,
  externalSignal: AbortSignal | undefined,
): Promise<RawResponse> {
  const controller = new AbortController();
  let timedOut = false;
  const onExternalAbort = () => controller.abort();
  if (externalSignal) {
    if (externalSignal.aborted) {
      throw new DOMException('Aborted', 'AbortError');
    }
    externalSignal.addEventListener('abort', onExternalAbort, { once: true });
  }
  let timer: number | undefined;
  if (timeoutMs && timeoutMs > 0) {
    timer = window.setTimeout(() => {
      timedOut = true;
      controller.abort();
    }, timeoutMs);
  }
  try {
    const response = await fetch(url, { ...init, signal: controller.signal });
    const bodyText = await response.text();
    return {
      status: response.status,
      ok: response.ok,
      bodyText,
      contentType: response.headers.get('content-type') ?? '',
    };
  } catch (error) {
    if (timedOut) {
      throw new ApiError(504, 'DEADLINE_EXCEEDED', 'Request timed out');
    }
    if (externalSignal?.aborted) {
      throw new DOMException('Aborted', 'AbortError');
    }
    if (error instanceof ApiError) {
      throw error;
    }
    throw new ApiError(0, 'UNAVAILABLE', 'Network error. Check the API connection.');
  } finally {
    if (timer !== undefined) {
      window.clearTimeout(timer);
    }
    externalSignal?.removeEventListener('abort', onExternalAbort);
  }
}

function parseJson<T>(text: string): T | undefined {
  if (!text) {
    return undefined;
  }
  try {
    return JSON.parse(text) as T;
  } catch {
    return undefined;
  }
}

function toApiError(response: RawResponse): ApiError {
  const parsed = parseJson<Record<string, unknown>>(response.bodyText);
  const code =
    parsed && typeof parsed.code === 'string' ? parsed.code : `HTTP_${response.status}`;
  const message =
    parsed && typeof parsed.message === 'string'
      ? parsed.message
      : response.bodyText || `Request failed with HTTP ${response.status}`;
  const requestId = parsed && typeof parsed.requestId === 'string' ? parsed.requestId : null;
  return new ApiError(response.status, code, message, parsed?.details, requestId);
}

async function refreshSessionInternal(): Promise<string | null> {
  if (!refreshInFlight) {
    const tokenToUse = refreshToken;
    refreshInFlight = (async () => {
      const response = await rawFetch(
        buildUrl('/v1/auth/refresh'),
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
          body: JSON.stringify(tokenToUse ? { refreshToken: tokenToUse } : {}),
        },
        15000,
        undefined,
      );
      if (!response.ok) {
        accessToken = null;
        refreshToken = null;
        clearSessionMarker();
        return null;
      }
      const session = parseJson<SessionResponse>(response.bodyText);
      if (!session?.accessToken) {
        accessToken = null;
        refreshToken = null;
        clearSessionMarker();
        return null;
      }
      accessToken = session.accessToken;
      refreshToken = session.refreshToken ?? refreshToken;
      return accessToken;
    })().finally(() => {
      refreshInFlight = null;
    });
  }
  return refreshInFlight;
}

function shouldRetryUnavailable(error: ApiError): boolean {
  return error.status === 503 || error.code === 'UNAVAILABLE' || error.code === 'OWNER_MISMATCH';
}

async function request<T>(
  method: string,
  path: string,
  options: RequestOptions = {},
): Promise<T> {
  const url = buildUrl(path, options.query);
  const useAuth = options.auth !== false;
  const bodyText = options.body === undefined ? undefined : JSON.stringify(options.body);
  const canRetry =
    options.retry ??
    (method === 'GET' ||
      (typeof options.body === 'object' &&
        options.body !== null &&
        ('requestId' in options.body || 'updateId' in options.body)));
  const maxAttempts = canRetry ? 4 : 1;
  const delays = [1000, 2000, 4000];
  let refreshedOnce = false;

  for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
    const headers: Record<string, string> = { Accept: 'application/json' };
    if (bodyText !== undefined) {
      headers['Content-Type'] = 'application/json';
    }
    if (useAuth && accessToken) {
      headers.Authorization = `Bearer ${accessToken}`;
    }
    let response: RawResponse;
    try {
      response = await rawFetch(
        url,
        { method, headers, body: bodyText },
        options.timeoutMs,
        options.signal,
      );
    } catch (error) {
      if (error instanceof ApiError && canRetry && attempt < maxAttempts - 1) {
        await sleep(delays[attempt], options.signal);
        continue;
      }
      throw error;
    }

    if (response.status === 401 && useAuth && !refreshedOnce) {
      refreshedOnce = true;
      if (refreshToken || hasSessionMarker()) {
        const newToken = await refreshSessionInternal();
        if (newToken) {
          continue;
        }
      }
      accessToken = null;
      refreshToken = null;
      clearSessionMarker();
      sessionExpiredHandler?.();
    }

    if (!response.ok) {
      const error = toApiError(response);
      if (canRetry && shouldRetryUnavailable(error) && attempt < maxAttempts - 1) {
        await sleep(delays[attempt], options.signal);
        continue;
      }
      throw error;
    }

    if (response.status === 204 || response.bodyText.length === 0) {
      return undefined as T;
    }
    const parsed = parseJson<T>(response.bodyText);
    if (parsed === undefined) {
      throw new ApiError(
        response.status,
        'INVALID_RESPONSE',
        'The API returned a non-JSON response.',
      );
    }
    return parsed;
  }
  throw new ApiError(0, 'UNAVAILABLE', 'Request failed.');
}

async function publicRequest<T>(method: string, path: string, body?: unknown): Promise<T> {
  return request<T>(method, path, { body, auth: false, retry: false });
}

export const api = {
  get<T>(path: string, query?: Record<string, QueryValue>, options: RequestOptions = {}) {
    return request<T>('GET', path, { ...options, query });
  },
  post<T>(path: string, body?: unknown, options: RequestOptions = {}) {
    return request<T>('POST', path, { ...options, body });
  },
  put<T>(path: string, body?: unknown, options: RequestOptions = {}) {
    return request<T>('PUT', path, { ...options, body });
  },
  patch<T>(path: string, body?: unknown, options: RequestOptions = {}) {
    return request<T>('PATCH', path, { ...options, body });
  },
  delete<T>(path: string, query?: Record<string, QueryValue>, options: RequestOptions = {}) {
    return request<T>('DELETE', path, { ...options, query, retry: options.retry ?? false });
  },
};

export async function login(username: string, password: string): Promise<SessionResponse> {
  const session = await publicRequest<SessionResponse>('POST', '/v1/auth/login', {
    username,
    password,
  });
  accessToken = session.accessToken;
  refreshToken = session.refreshToken;
  return session;
}

export async function logout(): Promise<void> {
  const token = refreshToken;
  try {
    await request<unknown>('POST', '/v1/auth/logout', {
      body: token ? { refreshToken: token } : {},
      auth: false,
      retry: false,
    });
  } catch {
    // Local state still clears when the API is unreachable.
  } finally {
    accessToken = null;
    refreshToken = null;
    clearSessionMarker();
  }
}

export function clearSession(): void {
  accessToken = null;
  refreshToken = null;
  clearSessionMarker();
}

export async function fetchMe(): Promise<MeView> {
  return api.get<MeView>('/v1/auth/me', undefined, { retry: false });
}

/** Restores a session from the HttpOnly refresh cookie after a page reload. */
export async function restoreSession(): Promise<MeView | null> {
  if (!hasSessionMarker()) {
    return null;
  }
  const token = await refreshSessionInternal();
  if (!token) {
    return null;
  }
  return fetchMe();
}

// Typed helpers keep page code short and the REST paths in one place.
export function listWorkflows(
  namespace: string,
  query: { query?: string; pageSize?: number; nextPageToken?: string; orderBy?: string },
): Promise<WorkflowListResponse> {
  return api.get(`/v1/namespaces/${encodeURIComponent(namespace)}/executions`, query as Record<string, QueryValue>);
}

export function startWorkflow(
  namespace: string,
  body: Record<string, unknown>,
): Promise<StartWorkflowResponse> {
  return api.post(`/v1/namespaces/${encodeURIComponent(namespace)}/executions`, body);
}

export function describeWorkflow(
  namespace: string,
  workflowId: string,
  runId?: string,
): Promise<WorkflowDescription> {
  return api.get(
    `/v1/namespaces/${encodeURIComponent(namespace)}/executions/${encodeURIComponent(workflowId)}`,
    { runId },
  );
}

export function getWorkflowHistory(
  namespace: string,
  workflowId: string,
  params: {
    runId?: string;
    nextPageToken?: string;
    fromEventId?: number;
    waitForNewEvent?: boolean;
  },
  options: RequestOptions = {},
): Promise<HistoryResponse> {
  return api.get(
    `/v1/namespaces/${encodeURIComponent(namespace)}/executions/${encodeURIComponent(workflowId)}/history`,
    params as Record<string, QueryValue>,
    { ...options, timeoutMs: options.timeoutMs ?? (params.waitForNewEvent ? 25000 : 15000) },
  );
}

export function signalWorkflow(
  namespace: string,
  workflowId: string,
  body: Record<string, unknown>,
): Promise<SignalResponse> {
  return api.post(
    `/v1/namespaces/${encodeURIComponent(namespace)}/executions/${encodeURIComponent(workflowId)}/signal`,
    body,
  );
}

export function queryWorkflow(
  namespace: string,
  workflowId: string,
  body: Record<string, unknown>,
): Promise<QueryResponse> {
  return api.post(
    `/v1/namespaces/${encodeURIComponent(namespace)}/executions/${encodeURIComponent(workflowId)}/query`,
    body,
  );
}

export function updateWorkflow(
  namespace: string,
  workflowId: string,
  body: Record<string, unknown>,
): Promise<UpdateResponse> {
  return api.post(
    `/v1/namespaces/${encodeURIComponent(namespace)}/executions/${encodeURIComponent(workflowId)}/updates`,
    body,
  );
}

export function cancelWorkflow(
  namespace: string,
  workflowId: string,
  body: Record<string, unknown>,
): Promise<unknown> {
  return api.post(
    `/v1/namespaces/${encodeURIComponent(namespace)}/executions/${encodeURIComponent(workflowId)}/cancel`,
    body,
  );
}

export function terminateWorkflow(
  namespace: string,
  workflowId: string,
  body: Record<string, unknown>,
): Promise<unknown> {
  return api.post(
    `/v1/namespaces/${encodeURIComponent(namespace)}/executions/${encodeURIComponent(workflowId)}/terminate`,
    body,
  );
}

export function deleteWorkflow(
  namespace: string,
  workflowId: string,
  runId?: string,
): Promise<void> {
  return api.delete(
    `/v1/namespaces/${encodeURIComponent(namespace)}/executions/${encodeURIComponent(workflowId)}`,
    { runId },
  );
}

export function listSchedules(namespace: string): Promise<ScheduleSummary[]> {
  return api.get(`/v1/namespaces/${encodeURIComponent(namespace)}/schedules`);
}

export function describeSchedule(
  namespace: string,
  scheduleId: string,
): Promise<ScheduleSummary & { recentRuns: ScheduleRun[] }> {
  return api.get(
    `/v1/namespaces/${encodeURIComponent(namespace)}/schedules/${encodeURIComponent(scheduleId)}`,
    { runLimit: 20 },
  );
}

export function listTaskQueues(namespace: string): Promise<TaskQueueMetadata[]> {
  return api.get(`/v1/namespaces/${encodeURIComponent(namespace)}/task-queues`);
}

export function describeTaskQueue(
  namespace: string,
  queue: string,
): Promise<TaskQueueDescription> {
  return api.get(
    `/v1/namespaces/${encodeURIComponent(namespace)}/task-queues/${encodeURIComponent(queue)}`,
  );
}

export function listNamespaces(): Promise<NamespaceRecord[]> {
  return api.get('/v1/admin/namespaces');
}

export function listUsers(): Promise<UserView[]> {
  return api.get('/v1/admin/users');
}

export function listApiKeys(): Promise<ApiKeyRecord[]> {
  return api.get('/v1/admin/api-keys');
}

export function listAdminSearchAttributes(): Promise<{ searchAttributes: SearchAttributeRecord[] }> {
  return api.get('/v1/admin/search-attributes');
}

export function createApiKey(namespace: string, scope: string): Promise<CreatedApiKey> {
  return api.post('/v1/admin/api-keys', { namespace, scope });
}

export function describeCluster(): Promise<ClusterInfo> {
  return api.get('/v1/admin/cluster');
}
