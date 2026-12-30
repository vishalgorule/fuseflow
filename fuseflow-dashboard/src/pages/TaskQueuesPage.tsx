import { useCallback, useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { api, describeTaskQueue, listTaskQueues } from '../api/client';
import type { TaskQueueDescription, TaskQueueMetadata } from '../api/types';
import { DataTable, JsonBlock, Notice, PageHeader, Spinner } from '../ui';
import { formatDate, formatError, parseJsonObject } from '../utils';

export function TaskQueuesPage({ namespace, canWrite }: { namespace: string; canWrite: boolean }) {
  const [queues, setQueues] = useState<TaskQueueMetadata[]>([]);
  const [filter, setFilter] = useState('');
  const [selected, setSelected] = useState<string>('');
  const [description, setDescription] = useState<TaskQueueDescription | null>(null);
  const [loading, setLoading] = useState(true);
  const [detailLoading, setDetailLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [message, setMessage] = useState<string | null>(null);
  const [rateLimit, setRateLimit] = useState('');
  const [versioningText, setVersioningText] = useState('{"mode":"NONE"}');
  const [busy, setBusy] = useState(false);
  const [reloadKey, setReloadKey] = useState(0);

  const loadDescription = useCallback(
    async (queue: string) => {
      if (!queue) {
        setDescription(null);
        return;
      }
      setDetailLoading(true);
      setError(null);
      try {
        const details = await describeTaskQueue(namespace, queue);
        setDescription(details);
        setRateLimit(details.rateLimitOpsPerSec == null ? '' : String(details.rateLimitOpsPerSec));
        try {
          setVersioningText(
            prettyVersioning(details.versioningJson),
          );
        } catch {
          setVersioningText(details.versioningJson ?? '{"mode":"NONE"}');
        }
      } catch (err) {
        setDescription(null);
        setError(formatError(err));
      } finally {
        setDetailLoading(false);
      }
    },
    [namespace],
  );

  useEffect(() => {
    let active = true;
    setLoading(true);
    setError(null);
    const load = async () => {
      try {
        const list = await listTaskQueues(namespace);
        if (!active) return;
        setQueues(list);
        setSelected((current) =>
          list.some((queue) => queue.name === current) ? current : (list[0]?.name ?? ''),
        );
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
  }, [namespace, reloadKey]);

  useEffect(() => {
    if (selected) {
      void loadDescription(selected);
    } else {
      setDescription(null);
    }
  }, [selected, loadDescription, reloadKey]);

  const saveRateLimit = async (event: FormEvent) => {
    event.preventDefault();
    if (!selected) return;
    setError(null);
    setMessage(null);
    setBusy(true);
    try {
      const value = rateLimit.trim() === '' ? null : Number(rateLimit);
      if (value !== null && (!Number.isFinite(value) || value < 0)) {
        throw new Error('Rate limit must be zero or a positive number.');
      }
      await api.put(`/v1/namespaces/${encodeURIComponent(namespace)}/task-queues/${encodeURIComponent(selected)}/rate-limit`, {
        rateLimitOpsPerSec: value,
      });
      setMessage(`Rate limit updated for ${selected}.`);
      setReloadKey((key) => key + 1);
    } catch (err) {
      setError(formatError(err));
    } finally {
      setBusy(false);
    }
  };

  const saveVersioning = async (event: FormEvent) => {
    event.preventDefault();
    if (!selected) return;
    setError(null);
    setMessage(null);
    setBusy(true);
    try {
      const body = parseJsonObject(versioningText, 'Versioning rules');
      if (!body) {
        throw new Error('Versioning rules JSON is required.');
      }
      await api.put(
        `/v1/namespaces/${encodeURIComponent(namespace)}/task-queues/${encodeURIComponent(selected)}/versioning-rules`,
        body,
      );
      setMessage(`Versioning rules updated for ${selected}.`);
      setReloadKey((key) => key + 1);
    } catch (err) {
      setError(formatError(err));
    } finally {
      setBusy(false);
    }
  };

  const filteredQueues = queues.filter((queue) =>
    queue.name.toLowerCase().includes(filter.trim().toLowerCase()),
  );
  const noPollerWarning =
    description &&
    (description.noPollerAlert ||
      ((description.readyBacklog > 0 || description.dispatchedBacklog > 0) &&
        (!description.pollers || description.pollers.length === 0)));

  return (
    <div>
      <PageHeader
        title={`Task Queues in ${namespace}`}
        subtitle="Queues are created on first use. A queue with backlog and no pollers needs a worker."
      />
      {error ? <Notice kind="error">{error}</Notice> : null}
      {message ? <Notice kind="success">{message}</Notice> : null}

      <div className="split-layout">
        <aside className="card sidebar-card">
          <label>
            Search queues
            <input value={filter} onChange={(event) => setFilter(event.target.value)} placeholder="orders" />
          </label>
          {loading ? <Spinner /> : null}
          <ul className="queue-list">
            {filteredQueues.map((queue) => (
              <li key={queue.name}>
                <button
                  type="button"
                  className={selected === queue.name ? 'link-button active' : 'link-button'}
                  onClick={() => setSelected(queue.name)}
                >
                  {queue.name}
                </button>
              </li>
            ))}
          </ul>
          {!loading && filteredQueues.length === 0 ? <div className="muted">No task queues found.</div> : null}
        </aside>

        <section>
          {detailLoading ? <Spinner /> : null}
          {!selected ? (
            <div className="empty">Pick a task queue to view its details.</div>
          ) : null}
          {description ? (
            <>
              {noPollerWarning ? (
                <Notice kind="warning">
                  This queue has backlog but no pollers. Start a worker for {namespace}/{selected}.
                </Notice>
              ) : null}
              <div className="card">
                <h2>{description.name}</h2>
                <div className="detail-grid">
                  <div>
                    <span className="muted">Partition count</span>
                    <strong>{description.partitionCount}</strong>
                  </div>
                  <div>
                    <span className="muted">Rate limit (ops/s)</span>
                    <strong>{description.rateLimitOpsPerSec ?? 'Unlimited'}</strong>
                  </div>
                  <div>
                    <span className="muted">Ready backlog</span>
                    <strong>{description.readyBacklog}</strong>
                  </div>
                  <div>
                    <span className="muted">Dispatched backlog</span>
                    <strong>{description.dispatchedBacklog}</strong>
                  </div>
                  <div>
                    <span className="muted">Oldest ready task</span>
                    <strong>{formatDate(description.oldestReadyAt)}</strong>
                  </div>
                  <div>
                    <span className="muted">Active pollers</span>
                    <strong>{description.pollers?.length ?? 0}</strong>
                  </div>
                </div>
              </div>

              {canWrite ? (
                <div className="card">
                  <h2>Queue settings</h2>
                  <form className="inline-row" onSubmit={saveRateLimit}>
                    <label>
                      Rate limit in operations per second
                      <input
                        value={rateLimit}
                        onChange={(event) => setRateLimit(event.target.value)}
                        placeholder="Blank for unlimited"
                        inputMode="numeric"
                      />
                    </label>
                    <button type="submit" disabled={busy}>
                      Save rate limit
                    </button>
                  </form>
                </div>
              ) : null}

              <div className="card">
                <h2>Pollers</h2>
                <DataTable
                  headers={['Identity', 'Build ID', 'Sticky', 'Partition', 'Last access']}
                  empty={!description.pollers || description.pollers.length === 0}
                >
                  {(description.pollers ?? []).map((poller) => (
                    <tr key={`${poller.identity}-${poller.partitionKey}-${poller.sticky}`}>
                      <td>{poller.identity}</td>
                      <td>{poller.buildId || '—'}</td>
                      <td>{poller.sticky ? 'Yes' : 'No'}</td>
                      <td>{poller.partitionKey || '—'}</td>
                      <td>{formatDate(poller.lastAccess)}</td>
                    </tr>
                  ))}
                </DataTable>
              </div>

              <div className="card">
                <h2>Worker versioning rules</h2>
                <p className="muted">
                  Warning: a build ID with no pollers leaves tasks waiting on that build. Mode must be
                  NONE, PINNED, or AUTO_UPGRADE.
                </p>
                {canWrite ? (
                  <form className="stack" onSubmit={saveVersioning}>
                    <label>
                      Rules JSON
                      <textarea
                        rows={8}
                        value={versioningText}
                        onChange={(event) => setVersioningText(event.target.value)}
                        spellCheck={false}
                      />
                    </label>
                    <div className="form-actions">
                      <button type="submit" disabled={busy}>
                        Save versioning rules
                      </button>
                    </div>
                  </form>
                ) : (
                  <JsonBlock value={description.versioningJson ?? { mode: 'NONE' }} />
                )}
              </div>
            </>
          ) : null}
        </section>
      </div>
    </div>
  );
}

function prettyVersioning(value: string | null | undefined): string {
  if (!value || !value.trim()) {
    return '{\n  "mode": "NONE"\n}';
  }
  return JSON.stringify(JSON.parse(value), null, 2);
}
