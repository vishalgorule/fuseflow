package io.fuseflow.matching.engine;

import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.model.Partition;
import io.fuseflow.persistence.spi.model.PartitionLease;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory cache of matching partition leases owned by one matching node.
 */
final class PartitionOwnership {

    record Key(UUID namespaceId, String queueName, String partitionKey) {
    }

    private final TaskStore taskStore;
    private final String ownerId;
    private final Duration leaseTtl;
    private final Map<Key, Long> owned = new ConcurrentHashMap<>();

    PartitionOwnership(TaskStore taskStore, String ownerId, Duration leaseTtl) {
        this.taskStore = taskStore;
        this.ownerId = ownerId;
        this.leaseTtl = leaseTtl;
    }

    long ensureOwned(UUID namespaceId, String queueName, String partitionKey) {
        Key key = new Key(namespaceId, queueName, partitionKey);
        Long existing = owned.get(key);
        if (existing != null) {
            return existing;
        }
        Partition claimed =
                taskStore.claimPartition(
                        namespaceId, queueName, partitionKey, ownerId, leaseTtl);
        if (claimed != null) {
            owned.put(key, claimed.rangeId());
            return claimed.rangeId();
        }
        Partition current = taskStore.getPartition(namespaceId, queueName, partitionKey);
        if (current != null && ownerId.equals(current.ownerId())) {
            owned.put(key, current.rangeId());
            return current.rangeId();
        }
        throw new StoreException.Conflict(
                "Matching partition is owned by another node: "
                        + queueName
                        + "/"
                        + partitionKey);
    }

    void drop(Key key) {
        owned.remove(key);
    }

    void drop(UUID namespaceId, String queueName, String partitionKey) {
        owned.remove(new Key(namespaceId, queueName, partitionKey));
    }

    int renewAll() {
        if (owned.isEmpty()) {
            return 0;
        }
        List<PartitionLease> leases = new ArrayList<>();
        for (Map.Entry<Key, Long> entry : owned.entrySet()) {
            Key key = entry.getKey();
            leases.add(
                    new PartitionLease(
                            key.namespaceId(), key.queueName(), key.partitionKey(), entry.getValue()));
        }
        int renewed = taskStore.renewPartitions(ownerId, leases, leaseTtl);
        if (renewed < leases.size()) {
            for (PartitionLease lease : leases) {
                Partition current =
                        taskStore.getPartition(
                                lease.namespaceId(), lease.queueName(), lease.partitionKey());
                if (current == null
                        || !ownerId.equals(current.ownerId())
                        || current.rangeId() != lease.rangeId()) {
                    owned.remove(
                            new Key(
                                    lease.namespaceId(), lease.queueName(), lease.partitionKey()));
                }
            }
        }
        return renewed;
    }

    int expireAll(java.time.Instant now) {
        int expired = 0;
        for (Map.Entry<Key, Long> entry : Map.copyOf(owned).entrySet()) {
            Key key = entry.getKey();
            try {
                expired +=
                        taskStore.expireDispatched(
                                key.namespaceId(),
                                key.queueName(),
                                key.partitionKey(),
                                entry.getValue(),
                                now);
            } catch (StoreException.Fenced e) {
                owned.remove(key);
            }
        }
        return expired;
    }

    void releaseAll() {
        for (Map.Entry<Key, Long> entry : Map.copyOf(owned).entrySet()) {
            Key key = entry.getKey();
            try {
                taskStore.releasePartition(
                        key.namespaceId(), key.queueName(), key.partitionKey(), ownerId, entry.getValue());
            } catch (RuntimeException ignored) {
                // Lease expiry cleans up on the store side.
            }
        }
        owned.clear();
    }

    Map<Key, Long> owned() {
        return Map.copyOf(owned);
    }

    String ownerId() {
        return ownerId;
    }
}
