import { useState } from 'react';
import type { FormEvent } from 'react';
import { ApiError, startWorkflow } from '../api/client';
import { navigate } from '../router';
import { Notice, PageHeader } from '../ui';
import { formatError, newId, parseJsonInput, parseJsonObject } from '../utils';

export function StartWorkflowPage({ namespace, canWrite }: { namespace: string; canWrite: boolean }) {
  const [workflowId, setWorkflowId] = useState('');
  const [workflowType, setWorkflowType] = useState('OrderWorkflow');
  const [taskQueue, setTaskQueue] = useState('orders');
  const [inputJson, setInputJson] = useState('{}');
  const [requestId, setRequestId] = useState(() => newId());
  const [runTimeout, setRunTimeout] = useState('');
  const [executionTimeout, setExecutionTimeout] = useState('');
  const [taskTimeout, setTaskTimeout] = useState('');
  const [reusePolicy, setReusePolicy] = useState('ALLOW_DUPLICATE');
  const [conflictPolicy, setConflictPolicy] = useState('FAIL');
  const [buildId, setBuildId] = useState('');
  const [memoJson, setMemoJson] = useState('');
  const [searchAttributesJson, setSearchAttributesJson] = useState('');
  const [error, setError] = useState<string | null>(null);
  const [conflict, setConflict] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    setError(null);
    setConflict(null);
    if (!workflowId.trim() || !workflowType.trim() || !taskQueue.trim()) {
      setError('Workflow ID, workflow type, and task queue are required.');
      return;
    }
    let input: unknown;
    let memo: Record<string, unknown> | undefined;
    let searchAttributes: Record<string, unknown> | undefined;
    try {
      input = parseJsonInput(inputJson, 'Input');
      memo = parseJsonObject(memoJson, 'Memo');
      searchAttributes = parseJsonObject(searchAttributesJson, 'Search attributes');
    } catch (err) {
      setError(formatError(err));
      return;
    }
    const body: Record<string, unknown> = {
      workflowId: workflowId.trim(),
      workflowType: workflowType.trim(),
      taskQueue: taskQueue.trim(),
      requestId,
      identity: `dashboard-${namespace}`,
    };
    if (input !== undefined) body.input = input;
    if (memo !== undefined) body.memo = memo;
    if (searchAttributes !== undefined) body.searchAttributes = searchAttributes;
    if (runTimeout.trim()) body.workflowRunTimeoutMs = Number(runTimeout);
    if (executionTimeout.trim()) body.workflowExecutionTimeoutMs = Number(executionTimeout);
    if (taskTimeout.trim()) body.workflowTaskTimeoutMs = Number(taskTimeout);
    if (reusePolicy) body.workflowIdReusePolicy = reusePolicy;
    if (conflictPolicy) body.workflowIdConflictPolicy = conflictPolicy;
    if (buildId.trim()) body.buildId = buildId.trim();

    setBusy(true);
    try {
      const result = await startWorkflow(namespace, body);
      navigate(
        `/n/${encodeURIComponent(namespace)}/workflows/${encodeURIComponent(result.workflowId)}?runId=${encodeURIComponent(result.runId)}`,
      );
    } catch (err) {
      if (err instanceof ApiError && err.code === 'ALREADY_EXISTS') {
        setConflict(`Workflow "${workflowId.trim()}" already exists. Open the existing run to continue.`);
      } else {
        setError(formatError(err));
      }
    } finally {
      setBusy(false);
    }
  };

  if (!canWrite) {
    return (
      <div>
        <PageHeader title="Start Workflow" />
        <Notice kind="warning">Your role cannot start workflows.</Notice>
      </div>
    );
  }

  return (
    <div>
      <PageHeader
        title={`Start Workflow in ${namespace}`}
        subtitle="Use the example worker and OrderWorkflow for the local demo."
      />
      {error ? <Notice kind="error">{error}</Notice> : null}
      {conflict ? (
        <Notice kind="warning">
          {conflict}{' '}
          <a
            href={`/n/${encodeURIComponent(namespace)}/workflows/${encodeURIComponent(workflowId.trim())}`}
          >
            Open workflow
          </a>
        </Notice>
      ) : null}
      <form className="form-grid" onSubmit={submit}>
        <label>
          Workflow ID *
          <input value={workflowId} onChange={(event) => setWorkflowId(event.target.value)} required />
        </label>
        <label>
          Workflow Type *
          <input value={workflowType} onChange={(event) => setWorkflowType(event.target.value)} required />
        </label>
        <label>
          Task Queue *
          <input value={taskQueue} onChange={(event) => setTaskQueue(event.target.value)} required />
        </label>
        <label>
          Request ID
          <div className="inline-row">
            <input value={requestId} readOnly />
            <button type="button" className="secondary small" onClick={() => setRequestId(newId())}>
              New ID
            </button>
          </div>
        </label>
        <label className="wide">
          Input JSON
          <textarea
            rows={6}
            value={inputJson}
            onChange={(event) => setInputJson(event.target.value)}
            spellCheck={false}
          />
        </label>
        <label>
          Workflow Run Timeout (ms)
          <input value={runTimeout} onChange={(event) => setRunTimeout(event.target.value)} inputMode="numeric" />
        </label>
        <label>
          Execution Timeout (ms)
          <input value={executionTimeout} onChange={(event) => setExecutionTimeout(event.target.value)} inputMode="numeric" />
        </label>
        <label>
          Workflow Task Timeout (ms)
          <input value={taskTimeout} onChange={(event) => setTaskTimeout(event.target.value)} inputMode="numeric" />
        </label>
        <label>
          Workflow ID Reuse Policy
          <select value={reusePolicy} onChange={(event) => setReusePolicy(event.target.value)}>
            <option value="ALLOW_DUPLICATE">ALLOW_DUPLICATE</option>
            <option value="ALLOW_DUPLICATE_FAILED_ONLY">ALLOW_DUPLICATE_FAILED_ONLY</option>
            <option value="REJECT_DUPLICATE">REJECT_DUPLICATE</option>
            <option value="TERMINATE_IF_RUNNING">TERMINATE_IF_RUNNING</option>
          </select>
        </label>
        <label>
          Workflow ID Conflict Policy
          <select value={conflictPolicy} onChange={(event) => setConflictPolicy(event.target.value)}>
            <option value="FAIL">FAIL</option>
            <option value="USE_EXISTING">USE_EXISTING</option>
            <option value="TERMINATE_EXISTING">TERMINATE_EXISTING</option>
          </select>
        </label>
        <label>
          Build ID
          <input value={buildId} onChange={(event) => setBuildId(event.target.value)} />
        </label>
        <label className="wide">
          Memo JSON (optional object)
          <textarea rows={3} value={memoJson} onChange={(event) => setMemoJson(event.target.value)} spellCheck={false} />
        </label>
        <label className="wide">
          Search Attributes JSON (optional object)
          <textarea
            rows={3}
            value={searchAttributesJson}
            onChange={(event) => setSearchAttributesJson(event.target.value)}
            spellCheck={false}
          />
        </label>
        <div className="wide form-actions">
          <button type="submit" disabled={busy}>
            {busy ? 'Starting...' : 'Start workflow'}
          </button>
          <button type="button" className="secondary" onClick={() => setRequestId(newId())}>
            Reset request ID
          </button>
        </div>
      </form>
    </div>
  );
}
