package io.fuseflow.matching.engine;

import io.fuseflow.persistence.spi.StoreException;
import io.fuseflow.persistence.spi.TaskStore;
import io.fuseflow.persistence.spi.model.Partition;
import io.fuseflow.persistence.spi.model.PartitionLease;

import java.time.Duration;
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

    private static final long IDLE_NANOS = Duration.ofSeconds(2).toNanos();
    private static final long EXPIRE_INTERVAL_NANOS = Duration.ofMillis(500).toNanos();

    private final TaskStore taskStore;
    private final String ownerId;
    private final Duration leaseTtl;
    private final int maxPartitions;
    private final Map<Key, Long> owned = new ConcurrentHashMap<>();
    private final Map<Key, Long> lastUsed = new ConcurrentHashMap<>();
    private final Map<Key, Long> lastExpire = new ConcurrentHashMap<>();

    PartitionOwnership(TaskStore taskStore, String ownerId, Duration leaseTtl) {
        this(taskStore, ownerId, leaseTtl, 0);
    }

    PartitionOwnership(TaskStore taskStore, String ownerId, Duration leaseTtl, int maxPartitions) {
        this.taskStore = taskStore;
        this.ownerId = ownerId;
        this.leaseTtl = leaseTtl;
        this.maxPartitions = maxPartitions;
    }

    long ensureOwned(UUID namespaceId, String queueName, String partitionKey) {
        Key key = new Key(namespaceId, queueName, partitionKey);
        Long existing = owned.get(key);
        if (existing != null) {
            lastUsed.put(key, System.nanoTime());
            return existing;
        }
        if (maxPartitions > 0 && owned.size() >= maxPartitions) {
            throw new StoreException.ResourceExhausted(
                    "Matching node partition capacity reached: "
                            + owned.size()
                            + "/"
                            + maxPartitions);
        }
        Partition claimed =
                taskStore.claimPartition(
                        namespaceId, queueName, partitionKey, ownerId, leaseTtl);
        if (claimed != null) {
            owned.put(key, claimed.rangeId());
            lastUsed.put(key, System.nanoTime());
            return claimed.rangeId();
        }
        Partition current = taskStore.getPartition(namespaceId, queueName, partitionKey);
        if (current != null && ownerId.equals(current.ownerId())) {
            owned.put(key, current.rangeId());
            lastUsed.put(key, System.nanoTime());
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
        lastUsed.remove(key);
        lastExpire.remove(key);
    }

    void drop(UUID namespaceId, String queueName, String partitionKey) {
        drop(new Key(namespaceId, queueName, partitionKey));
    }

    int renewAll() {
        if (owned.isEmpty()) {
            return 0;
        }
        long now = System.nanoTime();
        int renewed = 0;
        for (Map.Entry<Key, Long> entry : Map.copyOf(owned).entrySet()) {
            Key key = entry.getKey();
            Long used = lastUsed.get(key);
            if (used == null || now - used > IDLE_NANOS) {
                owned.remove(key, entry.getValue());
                lastUsed.remove(key);
                lastExpire.remove(key);
                try {
                    taskStore.releasePartition(
                            key.namespaceId(),
                            key.queueName(),
                            key.partitionKey(),
                            ownerId,
                            entry.getValue());
                } catch (RuntimeException ignored) {
                    // Lease expiry cleans up on the store side.
                }
                continue;
            }
            PartitionLease lease =
                    new PartitionLease(
                            key.namespaceId(), key.queueName(), key.partitionKey(), entry.getValue());
            if (taskStore.renewPartitions(ownerId, List.of(lease), leaseTtl) > 0) {
                renewed++;
                continue;
            }
            Partition current =
                    taskStore.getPartition(
                            lease.namespaceId(), lease.queueName(), lease.partitionKey());
            if (current == null
                    || !ownerId.equals(current.ownerId())
                    || current.rangeId() != lease.rangeId()) {
                drop(key);
            }
        }
        return renewed;
    }

    int expireAll(java.time.Instant now) {
        int expired = 0;
        long nowNanos = System.nanoTime();
        for (Map.Entry<Key, Long> entry : Map.copyOf(owned).entrySet()) {
            Key key = entry.getKey();
            Long used = lastUsed.get(key);
            if (used == null || nowNanos - used > IDLE_NANOS) {
                continue;
            }
            Long expiredAt = lastExpire.get(key);
            if (expiredAt != null && nowNanos - expiredAt < EXPIRE_INTERVAL_NANOS) {
                continue;
            }
            lastExpire.put(key, nowNanos);
            try {
                expired +=
                        taskStore.expireDispatched(
                                key.namespaceId(),
                                key.queueName(),
                                key.partitionKey(),
                                entry.getValue(),
                                now);
            } catch (StoreException.Fenced e) {
                drop(key);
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
        lastUsed.clear();
        lastExpire.clear();
    }

    /**
     * Claims expired or free partitions up to the per-pass limit and the node capacity.
     */
    int claimExpired(java.util.List<Partition> partitions, java.time.Instant now, int maxClaims) {
        if (partitions == null || partitions.isEmpty() || maxClaims < 1) {
            return 0;
        }
        int claimed = 0;
        for (Partition partition : partitions) {
            if (claimed >= maxClaims) {
                break;
            }
            Key key =
                    new Key(
                            partition.namespaceId(),
                            partition.queueName(),
                            partition.partitionKey());
            if (owned.containsKey(key)) {
                continue;
            }
            boolean free = partition.ownerId() == null;
            boolean expired =
                    partition.leaseExpiresAt() != null
                            && !partition.leaseExpiresAt().isAfter(now);
            if (!free && !expired) {
                continue;
            }
            if (maxPartitions > 0 && owned.size() >= maxPartitions) {
                break;
            }
            try {
                Partition claimedPartition =
                        taskStore.claimPartition(
                                partition.namespaceId(),
                                partition.queueName(),
                                partition.partitionKey(),
                                ownerId,
                                leaseTtl);
                if (claimedPartition != null) {
                    owned.put(key, claimedPartition.rangeId());
                    lastUsed.put(key, System.nanoTime());
                    claimed++;
                }
            } catch (RuntimeException ignored) {
                // Another node claimed it first; try the next partition.
            }
        }
        return claimed;
    }

    int capacity() {
        return maxPartitions;
    }

    Map<Key, Long> owned() {
        return Map.copyOf(owned);
    }

    String ownerId() {
        return ownerId;
    }
}
