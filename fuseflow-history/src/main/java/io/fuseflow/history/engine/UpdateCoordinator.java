package io.fuseflow.history.engine;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.contracts.model.UpdateWorkflowResult;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/**
 * Tracks API callers waiting for update acceptance, completion, or rejection. Outcomes are durable
 * in workflow state; this registry only wakes callers in the same history node.
 */
final class UpdateCoordinator {

    private static final int MAX_RECENT_OUTCOMES = 1_000;

    private final Map<String, List<Waiter>> waiters = new ConcurrentHashMap<>();
    private final Map<String, UpdateWorkflowResult> recentOutcomes = new ConcurrentHashMap<>();

    CompletableFuture<UpdateWorkflowResult> prepare(
            UUID runId, String updateId, String waitForStage) {
        String key = key(runId, updateId);
        UpdateWorkflowResult recent = recentOutcomes.get(key);
        if (recent != null && satisfies(recent, waitForStage)) {
            return CompletableFuture.completedFuture(shape(recent, waitForStage));
        }
        CompletableFuture<UpdateWorkflowResult> future = new CompletableFuture<>();
        waiters.computeIfAbsent(key, ignored -> new ArrayList<>())
                .add(new Waiter(future, waitForStage));
        return future;
    }

    void completeOutcomes(UUID runId, Map<String, UpdateWorkflowResult> outcomes) {
        if (outcomes == null || outcomes.isEmpty()) {
            return;
        }
        for (Map.Entry<String, UpdateWorkflowResult> entry : outcomes.entrySet()) {
            complete(runId, entry.getKey(), entry.getValue());
        }
    }

    void complete(UUID runId, String updateId, UpdateWorkflowResult outcome) {
        String key = key(runId, updateId);
        if (recentOutcomes.size() >= MAX_RECENT_OUTCOMES) {
            recentOutcomes.clear();
        }
        recentOutcomes.put(key, outcome);
        List<Waiter> list = waiters.get(key);
        if (list == null) {
            return;
        }
        List<Waiter> remaining = new ArrayList<>();
        for (Waiter waiter : list) {
            if (satisfies(outcome, waiter.waitForStage())) {
                waiter.future().complete(shape(outcome, waiter.waitForStage()));
            } else {
                remaining.add(waiter);
            }
        }
        if (remaining.isEmpty()) {
            waiters.remove(key);
        } else {
            waiters.put(key, remaining);
        }
    }

    UpdateWorkflowResult await(
            UUID runId, String updateId, CompletableFuture<UpdateWorkflowResult> future, Duration timeout) {
        Duration effective = timeout == null || timeout.isNegative() ? Duration.ofSeconds(10) : timeout;
        try {
            return future.get(effective.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            cancel(runId, updateId, future);
            throw new HistoryException(Code.DEADLINE_EXCEEDED, "Update wait timed out: " + updateId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new HistoryException(Code.UNAVAILABLE, "Update wait interrupted");
        } catch (ExecutionException e) {
            throw new HistoryException(Code.UNAVAILABLE, "Update wait failed: " + e.getMessage());
        }
    }

    void cancel(UUID runId, String updateId, CompletableFuture<UpdateWorkflowResult> future) {
        String key = key(runId, updateId);
        List<Waiter> list = waiters.get(key);
        if (list == null) {
            return;
        }
        list.removeIf(waiter -> waiter.future() == future);
        if (list.isEmpty()) {
            waiters.remove(key);
        }
    }

    private static boolean satisfies(UpdateWorkflowResult outcome, String waitForStage) {
        String stage = outcome.stage();
        if ("REJECTED".equals(stage)) {
            return true;
        }
        if ("ACCEPTED".equals(waitForStage)) {
            return true;
        }
        return "COMPLETED".equals(stage);
    }

    private static UpdateWorkflowResult shape(UpdateWorkflowResult outcome, String waitForStage) {
        if ("ACCEPTED".equals(waitForStage) && "COMPLETED".equals(outcome.stage())) {
            return new UpdateWorkflowResult(outcome.updateId(), "ACCEPTED", null, null);
        }
        return outcome;
    }

    private static String key(UUID runId, String updateId) {
        return runId + ":" + updateId;
    }

    private record Waiter(CompletableFuture<UpdateWorkflowResult> future, String waitForStage) {
    }
}
