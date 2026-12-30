import { useCallback, useEffect, useRef, useState } from 'react';
import type { FormEvent } from 'react';
import {
  ApiError,
  cancelWorkflow,
  deleteWorkflow,
  describeWorkflow,
  getWorkflowHistory,
  queryWorkflow,
  signalWorkflow,
  terminateWorkflow,
  updateWorkflow,
} from '../api/client';
import type { HistoryEvent, WorkflowDescription } from '../api/types';
import { navigate } from '../router';
import { CopyButton, DataTable, JsonBlock, Modal, Notice, PageHeader, Spinner, StatusBadge } from '../ui';
import {
  buildPipelineStages,
  formatDate,
  formatError,
  isAbortError,
  newId,
  parseJsonInput,
  parseJsonObject,
  pretty,
  summaryOfEvent,
} from '../utils';
import type { PipelineStageStatus } from '../utils';

type ActionType = 'signal' | 'query' | 'update' | 'cancel' | 'terminate' | 'delete';

export function WorkflowDetailPage({
  namespace,
  workflowId,
  runIdParam,
  canWrite,
}: {
  namespace: string;
  workflowId: string;
  runIdParam?: string;
  canWrite: boolean;
}) {
  const [description, setDescription] = useState<WorkflowDescription | null>(null);
  const [events, setEvents] = useState<HistoryEvent[]>([]);
  const [nextPageToken, setNextPageToken] = useState<string | null>(null);
  const [historyArchived, setHistoryArchived] = useState(false);
  const [loading, setLoading] = useState(true);
  const [historyLoading, setHistoryLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [historyError, setHistoryError] = useState<string | null>(null);
  const [activeTab, setActiveTab] = useState<'history' | 'pipeline' | 'pending' | 'raw'>('pipeline');
  const [filter, setFilter] = useState('ALL');
  const [liveFollow, setLiveFollow] = useState(true);
  const [action, setAction] = useState<ActionType | null>(null);
  const [reloadKey, setReloadKey] = useState(0);
  const lastEventId = useRef(0);
  const seenEventIds = useRef<Set<number>>(new Set());

  const appendEvents = useCallback((incoming: HistoryEvent[]) => {
    if (incoming.length === 0) {
      return;
    }
    setEvents((current) => {
      const next = [...current];
      for (const event of incoming) {
        if (!seenEventIds.current.has(event.eventId)) {
          seenEventIds.current.add(event.eventId);
          next.push(event);
          if (event.eventId > lastEventId.current) {
            lastEventId.current = event.eventId;
          }
        }
      }
      next.sort((a, b) => a.eventId - b.eventId);
      return next;
    });
  }, []);

  const refreshDescription = useCallback(async () => {
    const result = await describeWorkflow(namespace, workflowId, runIdParam);
    setDescription(result);
    return result;
  }, [namespace, workflowId, runIdParam]);

  useEffect(() => {
    let active = true;
    setLoading(true);
    setError(null);
    setHistoryError(null);
    setEvents([]);
    setNextPageToken(null);
    setHistoryArchived(false);
    lastEventId.current = 0;
    seenEventIds.current = new Set();
    const load = async () => {
      try {
        const desc = await describeWorkflow(namespace, workflowId, runIdParam);
        if (!active) return;
        setDescription(desc);
        const history = await getWorkflowHistory(namespace, workflowId, {
          runId: runIdParam ?? desc.runId,
        });
        if (!active) return;
        setEvents(history.events ?? []);
        history.events?.forEach((event) => seenEventIds.current.add(event.eventId));
        lastEventId.current = Math.max(0, ...(history.events ?? []).map((event) => event.eventId));
        setNextPageToken(history.nextPageToken ?? null);
        setHistoryArchived(Boolean(history.archived));
      } catch (err) {
        if (active) setError(formatError(err));
      } finally {
        if (active) setLoading(false);
      }
    };
    void load();
    return () => {
      active = false;
    };
  }, [namespace, workflowId, runIdParam, reloadKey]);

  // Load a later history page when the initial page was truncated.
  const loadMoreHistory = async () => {
    if (!nextPageToken) return;
    setHistoryLoading(true);
    setHistoryError(null);
    try {
      const history = await getWorkflowHistory(namespace, workflowId, {
        runId: runIdParam ?? description?.runId,
        nextPageToken,
      });
      appendEvents(history.events ?? []);
      setNextPageToken(history.nextPageToken ?? null);
      setHistoryArchived((current) => current || Boolean(history.archived));
    } catch (err) {
      setHistoryError(formatError(err));
    } finally {
      setHistoryLoading(false);
    }
  };

  // Long-poll new events while the run is open, history has no more pages, and the user follows it.
  const isRunning = description?.status === 'RUNNING';
  useEffect(() => {
    if (
      !description ||
      !isRunning ||
      nextPageToken ||
      !liveFollow ||
      (activeTab !== 'history' && activeTab !== 'pipeline')
    ) {
      return undefined;
    }
    const controller = new AbortController();
    let cancelled = false;
    const poll = async () => {
      while (!cancelled && !controller.signal.aborted) {
        if (document.visibilityState === 'hidden') {
          setLiveFollow(false);
          return;
        }
        try {
          const history = await getWorkflowHistory(
            namespace,
            workflowId,
            {
              runId: description.runId,
              fromEventId: lastEventId.current + 1,
              waitForNewEvent: true,
            },
            { signal: controller.signal, timeoutMs: 25000 },
          );
          if (history.events && history.events.length > 0) {
            appendEvents(history.events);
          } else {
            const latest = await describeWorkflow(namespace, workflowId, description.runId);
            setDescription(latest);
            if (latest.status !== 'RUNNING') {
              return;
            }
          }
        } catch (err) {
          if (isAbortError(err) || cancelled) return;
          if (err instanceof ApiError && (err.status === 404 || err.code === 'NOT_FOUND')) return;
          setHistoryError(formatError(err));
          await new Promise((resolve) => window.setTimeout(resolve, 1500));
        }
      }
    };
    const onVisibility = () => {
      if (document.visibilityState === 'hidden') {
        controller.abort();
        setLiveFollow(false);
      }
    };
    document.addEventListener('visibilitychange', onVisibility);
    void poll();
    return () => {
      cancelled = true;
      controller.abort();
      document.removeEventListener('visibilitychange', onVisibility);
    };
  }, [namespace, workflowId, description, isRunning, nextPageToken, liveFollow, activeTab, appendEvents]);

  const closeAction = () => setAction(null);
  const refreshAll = () => setReloadKey((value) => value + 1);

  if (loading) {
    return <Spinner />;
  }
  if (!description) {
    return (
      <div>
        <PageHeader title={`Workflow ${workflowId}`} />
        <Notice kind="error">{error ?? 'Workflow not found.'}</Notice>
      </div>
    );
  }

  const eventTypes = Array.from(new Set(events.map((event) => event.eventType))).sort();
  const visibleEvents = filter === 'ALL' ? events : events.filter((event) => event.eventType === filter);
  const isClosed = description.status !== 'RUNNING';

  return (
    <div>
      <PageHeader
        title={description.workflowId}
        subtitle={
          <span>
            {description.workflowType} · queue {description.taskQueue} · run{' '}
            <span className="mono small">{description.runId}</span>{' '}
            <CopyButton text={description.runId} label="Copy run ID" />
          </span>
        }
        actions={<StatusBadge status={description.status} />}
      />
      {error ? <Notice kind="error">{error}</Notice> : null}

      <div className="detail-grid">
        <div>
          <span className="muted">Namespace</span>
          <strong>{namespace}</strong>
        </div>
        <div>
          <span className="muted">Start time</span>
          <strong>{formatDate(description.startTime)}</strong>
        </div>
        <div>
          <span className="muted">Close time</span>
          <strong>{formatDate(description.closeTime)}</strong>
        </div>
        <div>
          <span className="muted">History length</span>
          <strong>{description.historyLength}</strong>
        </div>
        <div>
          <span className="muted">Build ID</span>
          <strong>{description.buildId || '—'}</strong>
        </div>
        <div>
          <span className="muted">Cancel requested</span>
          <strong>{description.cancelRequested ? 'Yes' : 'No'}</strong>
        </div>
      </div>

      <div className="action-row">
        <button type="button" className="secondary" onClick={() => setAction('query')}>
          Query
        </button>
        {canWrite ? (
          <>
            <button type="button" className="secondary" onClick={() => setAction('signal')}>
              Signal
            </button>
            <button type="button" className="secondary" onClick={() => setAction('update')}>
              Update
            </button>
            {!isClosed ? (
              <button type="button" className="secondary danger" onClick={() => setAction('cancel')}>
                Cancel
              </button>
            ) : null}
            {!isClosed ? (
              <button type="button" className="danger" onClick={() => setAction('terminate')}>
                Terminate
              </button>
            ) : null}
            {isClosed ? (
              <button type="button" className="danger" onClick={() => setAction('delete')}>
                Delete
              </button>
            ) : null}
          </>
        ) : null}
        <button type="button" className="secondary" onClick={refreshAll}>
          Refresh
        </button>
      </div>

      <div className="tabs" role="tablist">
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === 'pipeline'}
          className={activeTab === 'pipeline' ? 'tab active' : 'tab'}
          onClick={() => setActiveTab('pipeline')}
        >
          Pipeline
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === 'history'}
          className={activeTab === 'history' ? 'tab active' : 'tab'}
          onClick={() => setActiveTab('history')}
        >
          History
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === 'pending'}
          className={activeTab === 'pending' ? 'tab active' : 'tab'}
          onClick={() => setActiveTab('pending')}
        >
          Pending
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === 'raw'}
          className={activeTab === 'raw' ? 'tab active' : 'tab'}
          onClick={() => setActiveTab('raw')}
        >
          Raw
        </button>
      </div>

      {activeTab === 'history' ? (
        <section className="tab-panel">
          <div className="toolbar">
            <label className="inline">
              Event type
              <select value={filter} onChange={(event) => setFilter(event.target.value)}>
                <option value="ALL">All types</option>
                {eventTypes.map((type) => (
                  <option key={type} value={type}>
                    {type}
                  </option>
                ))}
              </select>
            </label>
            {isRunning && !nextPageToken ? (
              <label className="inline checkbox">
                <input
                  type="checkbox"
                  checked={liveFollow}
                  onChange={(event) => setLiveFollow(event.target.checked)}
                />
                Live follow
              </label>
            ) : null}
            {historyArchived ? <span className="muted">Archived history</span> : null}
          </div>
          {historyError ? <Notice kind="error">{historyError}</Notice> : null}
          {visibleEvents.length === 0 ? (
            <div className="empty">No history events match this filter.</div>
          ) : (
            <ol className="timeline">
              {visibleEvents.map((event) => (
                <li key={event.eventId} className="event-card">
                  <details>
                    <summary>
                      <span className="event-id">#{event.eventId}</span>
                      <strong>{event.eventType}</strong>
                      <span className="muted">{formatDate(event.eventTime)}</span>
                      <span className="event-summary">{summaryOfEvent(event.data)}</span>
                    </summary>
                    <JsonBlock value={event.data} label="Event data" />
                  </details>
                </li>
              ))}
            </ol>
          )}
          {nextPageToken ? (
            <button type="button" className="secondary" disabled={historyLoading} onClick={() => void loadMoreHistory()}>
              {historyLoading ? 'Loading...' : 'Load more events'}
            </button>
          ) : null}
        </section>
      ) : null}

      {activeTab === 'pipeline' ? (
        <section className="tab-panel">
          <PipelineView events={events} />
        </section>
      ) : null}

      {activeTab === 'pending' ? (
        <section className="tab-panel">
          <h3>Pending workflow task</h3>
          {description.pendingWorkflowTask ? (
            <JsonBlock value={description.pendingWorkflowTask} />
          ) : (
            <div className="muted">No pending workflow task.</div>
          )}
          <h3>Pending activities</h3>
          {description.pendingActivities.length === 0 ? (
            <div className="muted">No pending activities.</div>
          ) : (
            <DataTable headers={['Activity ID', 'Type', 'Task Queue', 'Attempt', 'Started', 'Scheduled Event']}>
              {description.pendingActivities.map((activity) => (
                <tr key={activity.activityId}>
                  <td>{activity.activityId}</td>
                  <td>{activity.activityType}</td>
                  <td>{activity.taskQueue}</td>
                  <td>{activity.attempt}</td>
                  <td>{activity.started ? 'Yes' : 'No'}</td>
                  <td>{activity.scheduledEventId}</td>
                </tr>
              ))}
            </DataTable>
          )}
          <h3>Pending child workflows</h3>
          {description.pendingChildren.length === 0 ? (
            <div className="muted">No pending child workflows.</div>
          ) : (
            <DataTable headers={['Child Workflow ID', 'Type', 'Task Queue', 'Started', 'Run ID']}>
              {description.pendingChildren.map((child) => (
                <tr key={child.childWorkflowId}>
                  <td>{child.childWorkflowId}</td>
                  <td>{child.workflowType}</td>
                  <td>{child.taskQueue}</td>
                  <td>{child.started ? 'Yes' : 'No'}</td>
                  <td className="mono small">{child.runId ?? '—'}</td>
                </tr>
              ))}
            </DataTable>
          )}
          <h3>Pending timers and updates</h3>
          {description.pendingTimers.length === 0 && description.pendingUpdates.length === 0 ? (
            <div className="muted">No pending timers or updates.</div>
          ) : (
            <JsonBlock value={{ timers: description.pendingTimers, updates: description.pendingUpdates }} />
          )}
        </section>
      ) : null}

      {activeTab === 'raw' ? (
        <section className="tab-panel">
          <JsonBlock value={description} label="Describe response" />
          <JsonBlock value={events} label="Raw history JSON" />
        </section>
      ) : null}

      {action ? (
        <ActionModal
          action={action}
          namespace={namespace}
          description={description}
          onClose={closeAction}
          onChanged={refreshAll}
        />
      ) : null}
    </div>
  );
}

const pipelineStatusLabel: Record<PipelineStageStatus, string> = {
  scheduled: 'Scheduled',
  running: 'Running',
  completed: 'Completed',
  failed: 'Failed',
};

function PipelineIcon({ status }: { status: PipelineStageStatus }) {
  if (status === 'completed') {
    return (
      <svg viewBox="0 0 16 16" width="12" height="12" aria-hidden="true">
        <path d="M3 8.5l3 3 7-7" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" />
      </svg>
    );
  }
  if (status === 'running') {
    return (
      <svg viewBox="0 0 16 16" width="12" height="12" aria-hidden="true">
        <path d="M5 3.5l7 4.5-7 4.5z" fill="currentColor" />
      </svg>
    );
  }
  if (status === 'failed') {
    return (
      <svg viewBox="0 0 16 16" width="12" height="12" aria-hidden="true">
        <path d="M4 4l8 8M12 4l-8 8" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
      </svg>
    );
  }
  return (
    <svg viewBox="0 0 16 16" width="12" height="12" aria-hidden="true">
      <circle cx="8" cy="8" r="4" fill="none" stroke="currentColor" strokeWidth="2" />
    </svg>
  );
}

function PipelineView({ events }: { events: HistoryEvent[] }) {
  const stages = buildPipelineStages(events);
  if (stages.length === 0) {
    return <div className="empty">No activities in this workflow run yet.</div>;
  }
  return (
    <div className="pipeline-scroll">
      <ol className="pipeline" aria-label="Activity pipeline">
        {stages.map((stage, index) => (
          <li key={`${stage.scheduledEventId}-${stage.activityId}`} className="pipeline-item">
            {index > 0 ? (
              <span
                className={`pipeline-connector ${stages[index - 1].status === 'completed' ? 'done' : ''}`}
                aria-hidden="true"
              />
            ) : null}
            <div className={`pipeline-stage pipeline-stage-${stage.status}`} title={`${stage.activityType} · ${pipelineStatusLabel[stage.status]}`}>
              <span className={`pipeline-icon pipeline-icon-${stage.status}`} aria-label={pipelineStatusLabel[stage.status]}>
                <PipelineIcon status={stage.status} />
              </span>
              <div className="pipeline-stage-body">
                <strong>{stage.activityType}</strong>
                <span className="mono small muted">{stage.activityId}</span>
                <span className={`pipeline-status pipeline-status-${stage.status}`}>
                  {pipelineStatusLabel[stage.status]}
                </span>
              </div>
            </div>
          </li>
        ))}
      </ol>
    </div>
  );
}

function ActionModal({
  action,
  namespace,
  description,
  onClose,
  onChanged,
}: {
  action: ActionType;
  namespace: string;
  description: WorkflowDescription;
  onClose: () => void;
  onChanged: () => void;
}) {
  const [name, setName] = useState('');
  const [jsonText, setJsonText] = useState('{}');
  const [confirmation, setConfirmation] = useState('');
  const [consistency, setConsistency] = useState('STRONG');
  const [waitForStage, setWaitForStage] = useState('COMPLETED');
  const [requestId] = useState(() => newId());
  const [updateId] = useState(() => newId());
  const [error, setError] = useState<string | null>(null);
  const [result, setResult] = useState<unknown>(undefined);
  const [busy, setBusy] = useState(false);
  const title = {
    signal: 'Send signal',
    query: 'Run query',
    update: 'Send update',
    cancel: 'Cancel workflow',
    terminate: 'Terminate workflow',
    delete: 'Delete closed workflow',
  }[action];

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    setError(null);
    setResult(undefined);
    if (action === 'terminate' && confirmation !== description.workflowId) {
      setError('Type the workflow ID to confirm termination.');
      return;
    }
    if (action === 'delete' && confirmation !== 'DELETE') {
      setError('Type DELETE to confirm.');
      return;
    }
    setBusy(true);
    try {
      if (action === 'signal') {
        if (!name.trim()) throw new Error('Signal name is required.');
        const input = parseJsonInput(jsonText, 'Signal input');
        await signalWorkflow(namespace, description.workflowId, {
          runId: description.runId,
          signalName: name.trim(),
          input,
          requestId,
          identity: `dashboard-${namespace}`,
        });
        onClose();
        onChanged();
      } else if (action === 'query') {
        if (!name.trim()) throw new Error('Query type is required.');
        const args = parseJsonInput(jsonText, 'Query args');
        const response = await queryWorkflow(namespace, description.workflowId, {
          runId: description.runId,
          queryType: name.trim(),
          args,
          consistency,
        });
        setResult(response);
      } else if (action === 'update') {
        if (!name.trim()) throw new Error('Update type is required.');
        const input = parseJsonInput(jsonText, 'Update input');
        const response = await updateWorkflow(namespace, description.workflowId, {
          runId: description.runId,
          updateId,
          updateName: name.trim(),
          updateType: name.trim(),
          input,
          waitForStage,
        });
        setResult(response);
      } else if (action === 'cancel') {
        const reason = name.trim() || 'Cancelled from dashboard';
        await cancelWorkflow(namespace, description.workflowId, {
          runId: description.runId,
          reason,
          identity: `dashboard-${namespace}`,
        });
        onClose();
        onChanged();
      } else if (action === 'terminate') {
        const reason = name.trim() || 'Terminated from dashboard';
        await terminateWorkflow(namespace, description.workflowId, {
          runId: description.runId,
          reason,
          identity: `dashboard-${namespace}`,
        });
        onClose();
        onChanged();
      } else if (action === 'delete') {
        await deleteWorkflow(namespace, description.workflowId, description.runId);
        onClose();
        navigate(`/n/${encodeURIComponent(namespace)}/workflows`);
      }
    } catch (err) {
      setError(formatError(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <Modal title={title} onClose={onClose}>
      <form className="stack" onSubmit={submit}>
        {error ? <Notice kind="error">{error}</Notice> : null}
        {action === 'query' ? (
          <>
            <label>
              Query type
              <input value={name} onChange={(event) => setName(event.target.value)} placeholder="status" />
            </label>
            <label>
              Args JSON
              <textarea rows={4} value={jsonText} onChange={(event) => setJsonText(event.target.value)} />
            </label>
            <label>
              Consistency
              <select value={consistency} onChange={(event) => setConsistency(event.target.value)}>
                <option value="STRONG">STRONG</option>
                <option value="EVENTUAL">EVENTUAL</option>
              </select>
            </label>
          </>
        ) : null}
        {action === 'signal' ? (
          <>
            <label>
              Signal name
              <input value={name} onChange={(event) => setName(event.target.value)} />
            </label>
            <label>
              Input JSON
              <textarea rows={5} value={jsonText} onChange={(event) => setJsonText(event.target.value)} />
            </label>
            <span className="muted">Request ID: {requestId}</span>
          </>
        ) : null}
        {action === 'update' ? (
          <>
            <label>
              Update type
              <input value={name} onChange={(event) => setName(event.target.value)} />
            </label>
            <label>
              Input JSON
              <textarea rows={5} value={jsonText} onChange={(event) => setJsonText(event.target.value)} />
            </label>
            <label>
              Wait for stage
              <select value={waitForStage} onChange={(event) => setWaitForStage(event.target.value)}>
                <option value="ACCEPTED">ACCEPTED</option>
                <option value="COMPLETED">COMPLETED</option>
              </select>
            </label>
            <span className="muted">Update ID: {updateId}</span>
          </>
        ) : null}
        {action === 'cancel' ? (
          <>
            <p>This asks the workflow to cancel. It may finish with cleanup work.</p>
            <label>
              Reason
              <input value={name} onChange={(event) => setName(event.target.value)} />
            </label>
            <div className="form-actions">
              <button type="submit" className="danger" disabled={busy}>
                Confirm cancel
              </button>
              <button type="button" className="secondary" onClick={onClose}>
                Close
              </button>
            </div>
          </>
        ) : null}
        {action === 'terminate' ? (
          <>
            <p>Terminate stops the workflow at once and records no further commands.</p>
            <label>
              Type the workflow ID: <strong>{description.workflowId}</strong>
              <input value={confirmation} onChange={(event) => setConfirmation(event.target.value)} />
            </label>
            <label>
              Reason
              <input value={name} onChange={(event) => setName(event.target.value)} />
            </label>
            <div className="form-actions">
              <button type="submit" className="danger" disabled={busy}>
                Confirm terminate
              </button>
              <button type="button" className="secondary" onClick={onClose}>
                Close
              </button>
            </div>
          </>
        ) : null}
        {action === 'delete' ? (
          <>
            <p>Deleting removes this closed run from the execution store. This cannot be undone.</p>
            <label>
              Type DELETE to confirm
              <input value={confirmation} onChange={(event) => setConfirmation(event.target.value)} />
            </label>
            <div className="form-actions">
              <button type="submit" className="danger" disabled={busy}>
                Delete workflow
              </button>
              <button type="button" className="secondary" onClick={onClose}>
                Close
              </button>
            </div>
          </>
        ) : null}
        {action === 'query' || action === 'signal' || action === 'update' ? (
          <div className="form-actions">
            <button type="submit" disabled={busy}>
              {busy ? 'Sending...' : title}
            </button>
          </div>
        ) : null}
        {result !== undefined ? <JsonBlock value={result} label="Result" /> : null}
      </form>
    </Modal>
  );
}
