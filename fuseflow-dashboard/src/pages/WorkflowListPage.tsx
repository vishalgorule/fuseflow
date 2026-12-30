import { useCallback, useEffect, useRef, useState } from 'react';
import type { FormEvent } from 'react';
import { listWorkflows } from '../api/client';
import type { WorkflowExecution } from '../api/types';
import { Link } from '../router';
import { DataTable, Notice, PageHeader, Spinner, StatusBadge } from '../ui';
import { formatDate, formatError } from '../utils';

const QUERY_EXAMPLES = [
  "ExecutionStatus = 'RUNNING'",
  "WorkflowType = 'OrderWorkflow'",
  "StartTime > '2026-12-01T00:00:00Z'",
];

export function WorkflowListPage({ namespace, canWrite }: { namespace: string; canWrite: boolean }) {
  const [queryInput, setQueryInput] = useState('');
  const [appliedQuery, setAppliedQuery] = useState('');
  const [pageSize, setPageSize] = useState(25);
  const [orderBy, setOrderBy] = useState('START_TIME_DESC');
  const [tokens, setTokens] = useState<Array<string | undefined>>([undefined]);
  const [executions, setExecutions] = useState<WorkflowExecution[]>([]);
  const [nextToken, setNextToken] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [paused, setPaused] = useState(false);
  const [reloadKey, setReloadKey] = useState(0);
  const requestId = useRef(0);
  const currentToken = tokens[tokens.length - 1];

  const load = useCallback(
    async (showLoading: boolean) => {
      const request = ++requestId.current;
      if (showLoading) {
        setLoading(true);
      }
      try {
        const response = await listWorkflows(namespace, {
          query: appliedQuery || undefined,
          pageSize,
          nextPageToken: currentToken,
          orderBy,
        });
        if (request === requestId.current) {
          setExecutions(response.executions ?? []);
          setNextToken(response.nextPageToken ?? null);
          setError(null);
        }
      } catch (err) {
        if (request === requestId.current) {
          setError(formatError(err));
        }
      } finally {
        if (request === requestId.current) {
          setLoading(false);
        }
      }
    },
    [namespace, appliedQuery, pageSize, orderBy, currentToken],
  );

  useEffect(() => {
    setTokens([undefined]);
    setQueryInput('');
    setAppliedQuery('');
  }, [namespace]);

  useEffect(() => {
    void load(true);
  }, [load, reloadKey]);

  useEffect(() => {
    if (!autoRefresh || paused) {
      return undefined;
    }
    const timer = window.setInterval(() => {
      if (document.visibilityState === 'visible') {
        void load(false);
      }
    }, 5000);
    return () => window.clearInterval(timer);
  }, [autoRefresh, paused, load]);

  const submit = (event: FormEvent) => {
    event.preventDefault();
    setTokens([undefined]);
    setAppliedQuery(queryInput.trim());
    setReloadKey((value) => value + 1);
  };

  const applyExample = (example: string) => {
    setQueryInput(example);
    setTokens([undefined]);
    setAppliedQuery(example);
    setReloadKey((value) => value + 1);
  };

  const changePageSize = (value: number) => {
    setPageSize(value);
    setTokens([undefined]);
  };

  const changeOrder = (value: string) => {
    setOrderBy(value);
    setTokens([undefined]);
  };

  return (
    <div>
      <PageHeader
        title="Workflows"
        subtitle="Visibility search may lag a few seconds. History and describe use the execution store."
        actions={
          canWrite ? (
            <Link className="button" to={`/n/${encodeURIComponent(namespace)}/start`}>
              Start workflow
            </Link>
          ) : null
        }
      />

      <form className="query-bar" onSubmit={submit}>
        <input
          aria-label="Visibility query"
          placeholder="ExecutionStatus = 'RUNNING' AND WorkflowType = 'OrderWorkflow'"
          value={queryInput}
          onChange={(event) => setQueryInput(event.target.value)}
        />
        <button type="submit">Search</button>
        <button
          type="button"
          className="secondary"
          onClick={() => {
            setQueryInput('');
            setTokens([undefined]);
            setAppliedQuery('');
            setReloadKey((value) => value + 1);
          }}
        >
          Clear
        </button>
      </form>

      <div className="chips">
        {QUERY_EXAMPLES.map((example) => (
          <button
            key={example}
            type="button"
            className="chip"
            onClick={() => applyExample(example)}
          >
            {example}
          </button>
        ))}
      </div>

      <div className="toolbar">
        <label className="inline">
          Page size
          <select value={pageSize} onChange={(event) => changePageSize(Number(event.target.value))}>
            <option value={25}>25</option>
            <option value={50}>50</option>
            <option value={100}>100</option>
          </select>
        </label>
        <label className="inline">
          Sort
          <select value={orderBy} onChange={(event) => changeOrder(event.target.value)}>
            <option value="START_TIME_DESC">Start time (newest)</option>
            <option value="START_TIME_ASC">Start time (oldest)</option>
            <option value="CLOSE_TIME_DESC">Close time (newest)</option>
            <option value="WORKFLOW_ID_ASC">Workflow ID</option>
          </select>
        </label>
        <label className="inline checkbox">
          <input
            type="checkbox"
            checked={autoRefresh}
            onChange={(event) => setAutoRefresh(event.target.checked)}
          />
          Auto-refresh (5 s)
        </label>
        <button
          type="button"
          className="secondary"
          onClick={() => setPaused((value) => !value)}
          disabled={!autoRefresh}
        >
          {paused ? 'Resume refresh' : 'Pause refresh'}
        </button>
        <button type="button" className="secondary" onClick={() => setReloadKey((value) => value + 1)}>
          Refresh now
        </button>
      </div>

      {error ? <Notice kind="error">{error}</Notice> : null}
      {loading && executions.length === 0 ? <Spinner /> : null}

      {!loading && executions.length === 0 && !error ? (
        <div className="empty">No workflows match this query.</div>
      ) : (
        <DataTable
          headers={[
            'Workflow ID',
            'Type',
            'Status',
            'Task Queue',
            'Start Time',
            'Close Time',
            'Run ID',
          ]}
          empty={!loading && executions.length === 0}
        >
          {executions.map((workflow) => (
            <tr key={`${workflow.workflowId}-${workflow.runId}`} className="clickable-row">
              <td>
                <Link
                  to={`/n/${encodeURIComponent(namespace)}/workflows/${encodeURIComponent(workflow.workflowId)}?runId=${encodeURIComponent(workflow.runId)}`}
                >
                  {workflow.workflowId}
                </Link>
              </td>
              <td>{workflow.workflowType}</td>
              <td>
                <StatusBadge status={workflow.status} />
              </td>
              <td>{workflow.taskQueue}</td>
              <td>{formatDate(workflow.startTime)}</td>
              <td>{formatDate(workflow.closeTime)}</td>
              <td className="mono small">{workflow.runId}</td>
            </tr>
          ))}
        </DataTable>
      )}

      <div className="pager">
        <button
          type="button"
          className="secondary"
          disabled={tokens.length <= 1 || loading}
          onClick={() => setTokens((value) => (value.length > 1 ? value.slice(0, -1) : value))}
        >
          Previous
        </button>
        <span className="muted">Page {tokens.length}</span>
        <button
          type="button"
          className="secondary"
          disabled={!nextToken || loading}
          onClick={() => nextToken && setTokens((value) => [...value, nextToken])}
        >
          Next
        </button>
      </div>
    </div>
  );
}
