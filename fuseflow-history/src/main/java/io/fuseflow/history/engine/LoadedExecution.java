package io.fuseflow.history.engine;

import io.fuseflow.persistence.spi.model.ExecutionRecord;

record LoadedExecution(int shardId, ExecutionRecord execution, WorkflowState state) {
}
