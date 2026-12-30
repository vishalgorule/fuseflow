import { useCallback, useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { api, describeSchedule, listSchedules } from '../api/client';
import type { ScheduleSummary } from '../api/types';
import { Link } from '../router';
import { DataTable, JsonBlock, Notice, PageHeader, Spinner } from '../ui';
import { formatDate, formatError, parseJsonInput } from '../utils';

const OVERLAP_POLICIES = ['SKIP', 'BUFFER_ONE', 'CANCEL_OTHER', 'TERMINATE_OTHER'];

export function SchedulesPage({ namespace, canWrite }: { namespace: string; canWrite: boolean }) {
  const [schedules, setSchedules] = useState<ScheduleSummary[]>([]);
  const [selected, setSelected] = useState<ScheduleSummary | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [message, setMessage] = useState<string | null>(null);
  const [reloadKey, setReloadKey] = useState(0);

  const [scheduleId, setScheduleId] = useState('');
  const [editingId, setEditingId] = useState<string | null>(null);
  const [mode, setMode] = useState<'interval' | 'cron'>('interval');
  const [intervalSeconds, setIntervalSeconds] = useState('60');
  const [cron, setCron] = useState('0 * * * *');
  const [timezone, setTimezone] = useState('UTC');
  const [workflowType, setWorkflowType] = useState('OrderWorkflow');
  const [taskQueue, setTaskQueue] = useState('orders');
  const [workflowIdTemplate, setWorkflowIdTemplate] = useState('');
  const [inputJson, setInputJson] = useState('{}');
  const [overlapPolicy, setOverlapPolicy] = useState('SKIP');
  const [catchUpWindowMs, setCatchUpWindowMs] = useState('3600000');
  const [jitterMs, setJitterMs] = useState('0');
  const [paused, setPaused] = useState(false);
  const [backfillStart, setBackfillStart] = useState('');
  const [backfillEnd, setBackfillEnd] = useState('');
  const [backfillMax, setBackfillMax] = useState('10');
  const [busy, setBusy] = useState(false);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const list = await listSchedules(namespace);
      setSchedules(list);
      if (selected) {
        const detail = await describeSchedule(namespace, selected.scheduleId).catch(() => null);
        setSelected(detail);
      }
    } catch (err) {
      setError(formatError(err));
    } finally {
      setLoading(false);
    }
  }, [namespace, selected]);

  useEffect(() => {
    void load();
    // selected is refreshed explicitly after actions.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [namespace, reloadKey]);

  const refresh = (selectId?: string) => {
    if (selectId) {
      setSelected((current) => (current?.scheduleId === selectId ? current : { scheduleId: selectId } as ScheduleSummary));
    }
    setReloadKey((value) => value + 1);
  };

  const selectSchedule = async (id: string) => {
    try {
      const detail = await describeSchedule(namespace, id);
      setSelected(detail);
      setError(null);
    } catch (err) {
      setError(formatError(err));
    }
  };

  const startEdit = () => {
    if (!selected) return;
    setEditingId(selected.scheduleId);
    setScheduleId(selected.scheduleId);
    setMode(selected.spec.cron ? 'cron' : 'interval');
    setCron(String(selected.spec.cron ?? '0 * * * *'));
    setIntervalSeconds(String(selected.spec.intervalSeconds ?? 60));
    setTimezone(String(selected.spec.timezone ?? 'UTC'));
    setWorkflowType(String(selected.action.workflowType ?? ''));
    setTaskQueue(String(selected.action.taskQueue ?? ''));
    setWorkflowIdTemplate(String(selected.action.workflowId ?? ''));
    setInputJson(JSON.stringify(selected.action.input ?? {}, null, 2));
    setOverlapPolicy(selected.overlapPolicy);
    setCatchUpWindowMs(String(selected.catchUpWindowMs));
    setJitterMs(String(selected.jitterMs));
  };

  const resetForm = () => {
    setEditingId(null);
    setScheduleId('');
    setMode('interval');
    setIntervalSeconds('60');
    setCron('0 * * * *');
    setTimezone('UTC');
    setWorkflowType('OrderWorkflow');
    setTaskQueue('orders');
    setWorkflowIdTemplate('');
    setInputJson('{}');
    setOverlapPolicy('SKIP');
    setCatchUpWindowMs('3600000');
    setJitterMs('0');
    setPaused(false);
  };

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    setError(null);
    setMessage(null);
    if (!scheduleId.trim() || !workflowType.trim() || !taskQueue.trim()) {
      setError('Schedule ID, workflow type, and task queue are required.');
      return;
    }
    let input: unknown;
    try {
      input = parseJsonInput(inputJson, 'Input');
    } catch (err) {
      setError(formatError(err));
      return;
    }
    const spec: Record<string, unknown> = { timezone: timezone.trim() || 'UTC' };
    if (mode === 'cron') {
      spec.cron = cron.trim();
    } else {
      spec.intervalSeconds = Number(intervalSeconds);
    }
    const action: Record<string, unknown> = {
      workflowType: workflowType.trim(),
      taskQueue: taskQueue.trim(),
    };
    if (workflowIdTemplate.trim()) action.workflowId = workflowIdTemplate.trim();
    if (input !== undefined) action.input = input;
    const body: Record<string, unknown> = {
      scheduleId: scheduleId.trim(),
      spec,
      action,
      overlapPolicy,
      catchUpWindowMs: Number(catchUpWindowMs),
      jitterMs: Number(jitterMs),
    };
    setBusy(true);
    try {
      if (editingId) {
        body.expectedVersion = selected?.version;
        await api.patch(
          `/v1/namespaces/${encodeURIComponent(namespace)}/schedules/${encodeURIComponent(editingId)}`,
          body,
        );
        setMessage(`Schedule ${editingId} updated.`);
      } else {
        body.paused = paused;
        await api.post(`/v1/namespaces/${encodeURIComponent(namespace)}/schedules`, body);
        setMessage(`Schedule ${scheduleId.trim()} created.`);
      }
      resetForm();
      refresh();
    } catch (err) {
      setError(formatError(err));
    } finally {
      setBusy(false);
    }
  };

  const action = async (kind: 'pause' | 'unpause' | 'trigger' | 'delete' | 'backfill') => {
    if (!selected) return;
    setError(null);
    setMessage(null);
    const base = `/v1/namespaces/${encodeURIComponent(namespace)}/schedules/${encodeURIComponent(selected.scheduleId)}`;
    setBusy(true);
    try {
      if (kind === 'pause' || kind === 'unpause') {
        await api.post(`${base}/${kind}`);
        setMessage(`Schedule ${selected.scheduleId} ${kind === 'pause' ? 'paused' : 'resumed'}.`);
      } else if (kind === 'trigger') {
        const response = await api.post<{ workflowId?: string; outcome?: string }>(`${base}/trigger`, {
          triggerId: `manual-${Date.now()}`,
        });
        setMessage(`Trigger returned: ${JSON.stringify(response)}`);
      } else if (kind === 'backfill') {
        if (!backfillStart || !backfillEnd) {
          throw new Error('Backfill needs a start time and an end time.');
        }
        const response = await api.post<{ scheduled: number; started: number; skipped: number }>(
          `${base}/backfill`,
          {
            startTime: backfillStart,
            endTime: backfillEnd,
            maxFires: Number(backfillMax) || 10,
          },
        );
        setMessage(
          `Backfill: scheduled ${response.scheduled}, started ${response.started}, skipped ${response.skipped}.`,
        );
      } else if (kind === 'delete') {
        if (!window.confirm(`Delete schedule ${selected.scheduleId}?`)) return;
        await api.delete(base);
        setMessage(`Schedule ${selected.scheduleId} deleted.`);
        setSelected(null);
      }
      refresh();
    } catch (err) {
      setError(formatError(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div>
      <PageHeader title={`Schedules in ${namespace}`} subtitle="Cron or interval schedules with overlap and catch-up rules." />
      {error ? <Notice kind="error">{error}</Notice> : null}
      {message ? <Notice kind="success">{message}</Notice> : null}

      {canWrite ? (
        <section className="card">
          <h2>{editingId ? `Edit schedule ${editingId}` : 'Create schedule'}</h2>
          <form className="form-grid" onSubmit={submit}>
            <label>
              Schedule ID *
              <input value={scheduleId} onChange={(event) => setScheduleId(event.target.value)} disabled={Boolean(editingId)} required />
            </label>
            <label>
              Timing
              <select value={mode} onChange={(event) => setMode(event.target.value as 'interval' | 'cron')}>
                <option value="interval">Fixed interval</option>
                <option value="cron">Cron expression</option>
              </select>
            </label>
            {mode === 'interval' ? (
              <label>
                Interval (seconds)
                <input value={intervalSeconds} onChange={(event) => setIntervalSeconds(event.target.value)} inputMode="numeric" />
              </label>
            ) : (
              <label>
                Cron expression
                <input value={cron} onChange={(event) => setCron(event.target.value)} />
              </label>
            )}
            <label>
              Timezone
              <input value={timezone} onChange={(event) => setTimezone(event.target.value)} placeholder="UTC" />
            </label>
            <label>
              Workflow type *
              <input value={workflowType} onChange={(event) => setWorkflowType(event.target.value)} required />
            </label>
            <label>
              Task queue *
              <input value={taskQueue} onChange={(event) => setTaskQueue(event.target.value)} required />
            </label>
            <label>
              Workflow ID template
              <input value={workflowIdTemplate} onChange={(event) => setWorkflowIdTemplate(event.target.value)} placeholder="{scheduleId}-{fireTimeEpochMs}" />
            </label>
            <label>
              Overlap policy
              <select value={overlapPolicy} onChange={(event) => setOverlapPolicy(event.target.value)}>
                {OVERLAP_POLICIES.map((policy) => (
                  <option key={policy} value={policy}>
                    {policy}
                  </option>
                ))}
              </select>
            </label>
            <label>
              Catch-up window (ms)
              <input value={catchUpWindowMs} onChange={(event) => setCatchUpWindowMs(event.target.value)} inputMode="numeric" />
            </label>
            <label>
              Jitter (ms)
              <input value={jitterMs} onChange={(event) => setJitterMs(event.target.value)} inputMode="numeric" />
            </label>
            {!editingId ? (
              <label className="inline checkbox">
                <input type="checkbox" checked={paused} onChange={(event) => setPaused(event.target.checked)} />
                Start paused
              </label>
            ) : null}
            <label className="wide">
              Action input JSON
              <textarea rows={4} value={inputJson} onChange={(event) => setInputJson(event.target.value)} spellCheck={false} />
            </label>
            <div className="wide form-actions">
              <button type="submit" disabled={busy}>
                {editingId ? 'Save schedule' : 'Create schedule'}
              </button>
              {editingId ? (
                <button type="button" className="secondary" onClick={resetForm}>
                  Cancel edit
                </button>
              ) : null}
            </div>
          </form>
        </section>
      ) : null}

      <section className="card">
        <h2>Schedules</h2>
        {loading ? <Spinner /> : null}
        <DataTable
          headers={['Schedule ID', 'Spec', 'Action', 'Paused', 'Next Fire', 'Last Fire']}
          empty={!loading && schedules.length === 0}
        >
          {schedules.map((schedule) => (
            <tr key={schedule.scheduleId} className={selected?.scheduleId === schedule.scheduleId ? 'selected-row' : ''}>
              <td>
                <button type="button" className="link-button" onClick={() => void selectSchedule(schedule.scheduleId)}>
                  {schedule.scheduleId}
                </button>
              </td>
              <td className="mono small">{JSON.stringify(schedule.spec)}</td>
              <td className="mono small">{JSON.stringify(schedule.action)}</td>
              <td>{schedule.paused ? 'Yes' : 'No'}</td>
              <td>{formatDate(schedule.nextFireTime)}</td>
              <td>{formatDate(schedule.lastFireTime)}</td>
            </tr>
          ))}
        </DataTable>
      </section>

      {selected ? (
        <section className="card">
          <h2>Schedule {selected.scheduleId}</h2>
          {canWrite ? (
            <div className="action-row">
              <button type="button" className="secondary" onClick={startEdit}>
                Edit
              </button>
              <button type="button" className="secondary" disabled={busy} onClick={() => void action(selected.paused ? 'unpause' : 'pause')}>
                {selected.paused ? 'Unpause' : 'Pause'}
              </button>
              <button type="button" className="secondary" disabled={busy} onClick={() => void action('trigger')}>
                Trigger now
              </button>
              <button type="button" className="danger" disabled={busy} onClick={() => void action('delete')}>
                Delete
              </button>
            </div>
          ) : null}
          <JsonBlock value={selected.spec} label="Spec" />
          <JsonBlock value={selected.action} label="Action" />
          {canWrite ? (
            <div className="inline-row">
              <label>
                Backfill start (ISO time)
                <input value={backfillStart} onChange={(event) => setBackfillStart(event.target.value)} placeholder="2026-12-01T00:00:00Z" />
              </label>
              <label>
                Backfill end (ISO time)
                <input value={backfillEnd} onChange={(event) => setBackfillEnd(event.target.value)} placeholder="2026-12-01T01:00:00Z" />
              </label>
              <label>
                Max fires
                <input value={backfillMax} onChange={(event) => setBackfillMax(event.target.value)} inputMode="numeric" />
              </label>
              <button type="button" className="secondary" disabled={busy} onClick={() => void action('backfill')}>
                Backfill
              </button>
            </div>
          ) : null}
          <h3>Recent runs</h3>
          <DataTable
            headers={['Fire time', 'Workflow ID', 'Run ID', 'Outcome', 'Message']}
            empty={!selected.recentRuns || selected.recentRuns.length === 0}
          >
            {(selected.recentRuns ?? []).map((run) => (
              <tr key={`${run.fireKey}-${run.workflowId ?? ''}`}>
                <td>{formatDate(run.fireTime)}</td>
                <td>
                  {run.workflowId ? (
                    <Link to={`/n/${encodeURIComponent(namespace)}/workflows/${encodeURIComponent(run.workflowId)}${run.runId ? `?runId=${encodeURIComponent(run.runId)}` : ''}`}>
                      {run.workflowId}
                    </Link>
                  ) : (
                    '—'
                  )}
                </td>
                <td className="mono small">{run.runId ?? '—'}</td>
                <td>{run.outcome ?? '—'}</td>
                <td>{run.message ?? '—'}</td>
              </tr>
            ))}
          </DataTable>
        </section>
      ) : null}
    </div>
  );
}
