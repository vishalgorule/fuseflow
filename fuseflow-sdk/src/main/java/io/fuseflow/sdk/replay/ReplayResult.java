package io.fuseflow.sdk.replay;

import java.util.List;

/**
 * Result of replaying a workflow history. {@code commands} holds new commands for the current
 * workflow task; {@code recordedCommands} holds the command events already present in history.
 */
public record ReplayResult(
        List<ReplayCommand> commands, List<ReplayCommand> recordedCommands) {

    public ReplayResult {
        commands = commands == null ? List.of() : List.copyOf(commands);
        recordedCommands =
                recordedCommands == null ? List.of() : List.copyOf(recordedCommands);
    }
}
