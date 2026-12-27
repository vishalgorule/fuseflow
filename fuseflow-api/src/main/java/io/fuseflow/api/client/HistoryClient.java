package io.fuseflow.api.client;

import io.fuseflow.contracts.model.PollActivityTaskRequest;
import io.fuseflow.contracts.model.PollWorkflowTaskRequest;
import io.fuseflow.contracts.model.PolledActivityTask;
import io.fuseflow.contracts.model.PolledWorkflowTask;
import io.fuseflow.contracts.model.QueryWorkflowResult;
import io.fuseflow.contracts.model.SignalWorkflowRequest;
import io.fuseflow.contracts.model.StartWorkflowRequest;
import io.fuseflow.contracts.model.StartWorkflowResult;
import io.fuseflow.contracts.model.StickyAttributes;
import io.fuseflow.contracts.model.UpdateWorkflowRequest;
import io.fuseflow.contracts.model.UpdateWorkflowResult;
import io.fuseflow.contracts.model.WorkflowCommand;
import io.fuseflow.contracts.model.WorkflowDescription;
import io.fuseflow.contracts.model.WorkflowHistory;
import io.fuseflow.persistence.spi.model.VisibilityPage;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Boundary from the API service to the history service. All workflow state changes and reads go
 * through this client.
 */
public interface HistoryClient {

    StartWorkflowResult startWorkflow(StartWorkflowRequest request);

    StartWorkflowResult signalWithStart(
            StartWorkflowRequest start, String signalName, Object signalInput);

    WorkflowDescription describeWorkflow(UUID namespaceId, String workflowId, UUID runId);

    WorkflowHistory getHistory(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            long fromEventId,
            int maxBytes,
            boolean waitForNewEvent);

    void deleteWorkflow(UUID namespaceId, String workflowId, UUID runId);

    WorkflowHistory getWorkflowTaskHistory(String taskToken, String nextPageToken);

    void signalWorkflow(SignalWorkflowRequest request);

    void requestCancelWorkflow(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String cause,
            String identity);

    QueryWorkflowResult queryWorkflow(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String queryType,
            Object queryArgs,
            String consistency,
            String queryRejectCondition,
            java.time.Duration timeout);

    void respondQueryTaskCompleted(String queryId, Object result, Object failure);

    UpdateWorkflowResult updateWorkflow(UpdateWorkflowRequest request);

    void terminateWorkflow(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String reason,
            Object details,
            String identity);

    Optional<PolledWorkflowTask> pollWorkflowTask(PollWorkflowTaskRequest request);

    void respondWorkflowTaskCompleted(
            String taskToken,
            List<WorkflowCommand> commands,
            String identity,
            StickyAttributes stickyAttributes);

    void respondWorkflowTaskFailed(
            String taskToken, String cause, Object failure, String identity);

    Optional<PolledActivityTask> pollActivityTask(PollActivityTaskRequest request);

    void respondActivityTaskCompleted(String taskToken, Object result);

    void respondActivityTaskFailed(String taskToken, Object failure, String identity);

    void respondActivityTaskCanceled(String taskToken, Object details, String identity);

    boolean recordActivityTaskHeartbeat(String taskToken, Object details);

    void respondActivityTaskCompletedById(
            UUID namespaceId, String workflowId, UUID runId, String activityId, Object result);

    void respondActivityTaskFailedById(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String activityId,
            Object failure,
            String identity);

    void respondActivityTaskCanceledById(
            UUID namespaceId,
            String workflowId,
            UUID runId,
            String activityId,
            Object details,
            String identity);

    boolean purgeRun(UUID namespaceId, String workflowId, UUID runId, boolean allowOpen);

    long countOpenExecutions(UUID namespaceId);

    void cleanupNamespace(UUID namespaceId, String namespaceName);

    VisibilityPage listWorkflows(
            UUID namespaceId,
            String query,
            String orderBy,
            String nextPageToken,
            int pageSize);

    long countWorkflows(UUID namespaceId, String query);

    boolean isSearchAttributeInUse(String name);
}
