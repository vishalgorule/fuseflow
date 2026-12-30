import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { AuthProvider } from '../auth';
import { LoginPage } from './LoginPage';
import { StartWorkflowPage } from './StartWorkflowPage';
import { WorkflowDetailPage } from './WorkflowDetailPage';
import { WorkflowListPage } from './WorkflowListPage';

vi.mock('../api/client', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../api/client')>();
  return {
    ...actual,
    listWorkflows: vi.fn(),
    describeWorkflow: vi.fn(),
    getWorkflowHistory: vi.fn(),
    startWorkflow: vi.fn(),
  };
});

import { describeWorkflow, getWorkflowHistory, listWorkflows, startWorkflow } from '../api/client';

const listWorkflowsMock = vi.mocked(listWorkflows);
const describeWorkflowMock = vi.mocked(describeWorkflow);
const getWorkflowHistoryMock = vi.mocked(getWorkflowHistory);
const startWorkflowMock = vi.mocked(startWorkflow);

describe('dashboard pages', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it('shows a clear error on an empty login form', async () => {
    render(
      <AuthProvider>
        <LoginPage search="" />
      </AuthProvider>,
    );
    await screen.findByRole('heading', { name: 'FuseFlow Dashboard' });
    fireEvent.click(screen.getByRole('button', { name: 'Sign in' }));
    expect(await screen.findByText('Enter your username and password.')).toBeInTheDocument();
  });

  it('pages workflow results and hides start for viewers', async () => {
    listWorkflowsMock
      .mockResolvedValueOnce({
        executions: [
          {
            workflowId: 'wf-1',
            runId: 'run-1',
            workflowType: 'OrderWorkflow',
            taskQueue: 'orders',
            status: 'RUNNING',
          },
        ],
        nextPageToken: 'token-2',
      })
      .mockResolvedValueOnce({
        executions: [
          {
            workflowId: 'wf-2',
            runId: 'run-2',
            workflowType: 'OrderWorkflow',
            taskQueue: 'orders',
            status: 'COMPLETED',
          },
        ],
        nextPageToken: null,
      });

    render(<WorkflowListPage namespace="orders" canWrite={false} />);
    expect(await screen.findByText('wf-1')).toBeInTheDocument();
    expect(screen.queryByRole('link', { name: 'Start workflow' })).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Next' }));
    expect(await screen.findByText('wf-2')).toBeInTheDocument();
    expect(listWorkflowsMock).toHaveBeenLastCalledWith(
      'orders',
      expect.objectContaining({ nextPageToken: 'token-2' }),
    );
  });

  it('renders the ordered history and only read actions for viewers', async () => {
    describeWorkflowMock.mockResolvedValue({
      namespaceId: 'ns-1',
      workflowId: 'wf-1',
      runId: 'run-1',
      workflowType: 'OrderWorkflow',
      taskQueue: 'orders',
      status: 'COMPLETED',
      startTime: '2026-12-30T00:00:00Z',
      closeTime: '2026-12-30T00:00:02Z',
      historyLength: 2,
      pendingActivities: [],
      pendingChildren: [],
      pendingTimers: [],
      pendingUpdates: [],
      cancelRequested: false,
    });
    getWorkflowHistoryMock.mockResolvedValue({
      events: [
        { eventId: 1, eventType: 'WorkflowExecutionStarted', eventTime: '2026-12-30T00:00:00Z', data: { workflowType: 'OrderWorkflow' } },
        { eventId: 2, eventType: 'WorkflowExecutionCompleted', eventTime: '2026-12-30T00:00:02Z', data: { result: 'ok' } },
      ],
      nextPageToken: null,
    });

    render(
      <WorkflowDetailPage
        namespace="orders"
        workflowId="wf-1"
        runIdParam="run-1"
        canWrite={false}
      />,
    );

    expect((await screen.findAllByText('WorkflowExecutionStarted')).length).toBeGreaterThan(0);
    expect(screen.getAllByText('WorkflowExecutionCompleted').length).toBeGreaterThan(0);
    expect(screen.getByRole('button', { name: 'Query' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Signal' })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Terminate' })).not.toBeInTheDocument();
  });

  it('validates start input JSON before submit and shows a warning for viewers', async () => {
    const { unmount } = render(<StartWorkflowPage namespace="orders" canWrite={false} />);
    expect(screen.getByText('Your role cannot start workflows.')).toBeInTheDocument();
    unmount();

    render(<StartWorkflowPage namespace="orders" canWrite={true} />);
    fireEvent.change(screen.getByLabelText(/Workflow ID \*/), { target: { value: 'wf-1' } });
    fireEvent.change(screen.getByLabelText(/^Input JSON$/), { target: { value: '{bad' } });
    fireEvent.click(screen.getByRole('button', { name: 'Start workflow' }));
    await waitFor(() => expect(screen.getByText('Input must be valid JSON.')).toBeInTheDocument());
    expect(startWorkflowMock).not.toHaveBeenCalled();
  });
});
