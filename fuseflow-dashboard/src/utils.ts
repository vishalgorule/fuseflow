import { ApiError } from './api/client';

export function newId(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID();
  }
  return `id-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

export function formatDate(value?: string | null): string {
  if (!value) {
    return '—';
  }
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    return value;
  }
  return date.toLocaleString();
}

export function formatError(error: unknown): string {
  if (error instanceof ApiError) {
    return `${error.code}: ${error.message}`;
  }
  if (error instanceof Error) {
    return error.message;
  }
  return 'Unexpected error.';
}

export function isAbortError(error: unknown): boolean {
  return error instanceof DOMException && error.name === 'AbortError';
}

export function parseJsonInput(text: string, label: string): unknown {
  const trimmed = text.trim();
  if (!trimmed) {
    return undefined;
  }
  try {
    return JSON.parse(trimmed);
  } catch {
    throw new Error(`${label} must be valid JSON.`);
  }
}

export function parseJsonObject(text: string, label: string): Record<string, unknown> | undefined {
  const parsed = parseJsonInput(text, label);
  if (parsed === undefined) {
    return undefined;
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new Error(`${label} must be a JSON object.`);
  }
  return parsed as Record<string, unknown>;
}

export function pretty(value: unknown): string {
  if (value === undefined) {
    return '';
  }
  try {
    return JSON.stringify(value, null, 2);
  } catch {
    return String(value);
  }
}

export function summaryOfEvent(data: unknown): string {
  if (data === undefined || data === null) {
    return '';
  }
  if (typeof data === 'string') {
    return data.length > 120 ? `${data.slice(0, 120)}...` : data;
  }
  try {
    const text = JSON.stringify(data);
    return text.length > 140 ? `${text.slice(0, 140)}...` : text;
  } catch {
    return String(data);
  }
}

export type PipelineStageStatus = 'scheduled' | 'running' | 'completed' | 'failed';

export interface PipelineStage {
  scheduledEventId: number;
  activityId: string;
  activityType: string;
  status: PipelineStageStatus;
  attempt?: number;
  scheduledTime?: string;
  startedTime?: string;
  completedTime?: string;
}

function asRecord(value: unknown): Record<string, unknown> | null {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

/** Build activity-only pipeline stages from workflow history events. */
export function buildPipelineStages(events: Array<{ eventId: number; eventType: string; eventTime?: string; data?: unknown }>): PipelineStage[] {
  const sorted = [...events].sort((a, b) => a.eventId - b.eventId);
  const stages = new Map<number, PipelineStage>();
  const byActivityId = new Map<string, PipelineStage>();

  const findStage = (data: Record<string, unknown>): PipelineStage | undefined => {
    const scheduledEventId = typeof data.scheduledEventId === 'number' ? data.scheduledEventId : undefined;
    if (scheduledEventId !== undefined) {
      const byEvent = stages.get(scheduledEventId);
      if (byEvent) return byEvent;
    }
    const activityId = typeof data.activityId === 'string' ? data.activityId : undefined;
    if (activityId !== undefined) {
      return byActivityId.get(activityId);
    }
    return undefined;
  };

  for (const event of sorted) {
    const data = asRecord(event.data) ?? {};
    if (event.eventType === 'ActivityTaskScheduled') {
      const activityId = typeof data.activityId === 'string' ? data.activityId : `activity-${event.eventId}`;
      const activityType = typeof data.activityType === 'string' ? data.activityType : activityId;
      const stage: PipelineStage = {
        scheduledEventId: event.eventId,
        activityId,
        activityType,
        status: 'scheduled',
        scheduledTime: event.eventTime,
      };
      stages.set(event.eventId, stage);
      byActivityId.set(activityId, stage);
      continue;
    }

    if (event.eventType === 'ActivityTaskStarted') {
      const stage = findStage(data);
      if (stage) {
        stage.status = 'running';
        stage.attempt = typeof data.attempt === 'number' ? data.attempt : stage.attempt;
        stage.startedTime = event.eventTime;
      }
      continue;
    }

    if (event.eventType === 'ActivityTaskCompleted') {
      const stage = findStage(data);
      if (stage) {
        stage.status = 'completed';
        stage.attempt = typeof data.attempt === 'number' ? data.attempt : stage.attempt;
        stage.completedTime = event.eventTime;
      }
      continue;
    }

    if (
      event.eventType === 'ActivityTaskFailed' ||
      event.eventType === 'ActivityTaskTimedOut' ||
      event.eventType === 'ActivityTaskCanceled'
    ) {
      const stage = findStage(data);
      if (stage) {
        const retryState = typeof data.retryState === 'string' ? data.retryState : '';
        stage.status = retryState === 'RETRY' ? 'scheduled' : 'failed';
        stage.attempt = typeof data.attempt === 'number' ? data.attempt : stage.attempt;
      }
    }
  }

  return Array.from(stages.values()).sort((a, b) => a.scheduledEventId - b.scheduledEventId);
}

export function hasRole(userRole: string | undefined, required: 'viewer' | 'operator' | 'admin'): boolean {
  const rank: Record<string, number> = { viewer: 1, operator: 2, admin: 3 };
  return (rank[userRole ?? ''] ?? 0) >= rank[required];
}
