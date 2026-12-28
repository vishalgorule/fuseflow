package io.fuseflow.persistence.routing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import java.util.List;

class ClusterPresetTest {

    @Test
    void presetsMapToDocumentedShardAndGroupCounts() {
        assertEquals(256, ClusterPreset.parse("small").shardCount());
        assertEquals(1, ClusterPreset.parse("SMALL").initialGroups());
        assertEquals(1024, ClusterPreset.parse("medium").shardCount());
        assertEquals(4, ClusterPreset.parse("medium").initialGroups());
        assertEquals(4096, ClusterPreset.parse("large").shardCount());
        assertEquals(16, ClusterPreset.parse("large").initialGroups());
        assertEquals(16384, ClusterPreset.parse("x-large").shardCount());
        assertEquals(64, ClusterPreset.parse("x-large").initialGroups());
        assertEquals(List.of("exec-1", "exec-2"), ClusterPreset.parse("medium").defaultGroupIds().subList(0, 2));
        assertThrows(IllegalArgumentException.class, () -> ClusterPreset.parse("huge"));
    }

    @Test
    void endpointSpecKeepsDefaultGroupWhenBlankAndParsesIds() {
        List<ExecutionGroupEndpoints.GroupEndpoint> fallback =
                ExecutionGroupEndpoints.parse("", "exec-1", "jdbc:default");
        assertEquals(1, fallback.size());
        assertEquals("exec-1", fallback.get(0).groupId());
        assertEquals("jdbc:default", fallback.get(0).jdbcUrl());

        List<ExecutionGroupEndpoints.GroupEndpoint> explicit =
                ExecutionGroupEndpoints.parse(
                        "exec-1=jdbc:one, exec-2=jdbc:two", "exec-1", "jdbc:default");
        assertEquals(2, explicit.size());
        assertEquals("jdbc:two", explicit.get(1).jdbcUrl());

        List<ExecutionGroupEndpoints.GroupEndpoint> plain =
                ExecutionGroupEndpoints.parse("jdbc:one,jdbc:two", "exec-1", "jdbc:default");
        assertEquals("exec-1", plain.get(0).groupId());
        assertEquals("exec-2", plain.get(1).groupId());
        assertThrows(
                IllegalArgumentException.class,
                () -> ExecutionGroupEndpoints.parse("exec-1=", "exec-1", "jdbc:default"));
    }
}
