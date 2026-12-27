package io.fuseflow.api.service;

import io.fuseflow.api.client.HistoryClient;
import io.fuseflow.api.support.NamespaceLookup;
import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType;

import org.springframework.stereotype.Service;

import java.time.Clock;
import java.util.List;

/**
 * Cluster-level search attribute registration shared by REST and gRPC adapters.
 */
@Service
public class SearchAttributeService {

    private final MetadataStore metadataStore;
    private final HistoryClient historyClient;
    private final NamespaceLookup namespaceLookup;
    private final Clock clock;

    public SearchAttributeService(
            MetadataStore metadataStore,
            HistoryClient historyClient,
            NamespaceLookup namespaceLookup,
            Clock clock) {
        this.metadataStore = metadataStore;
        this.historyClient = historyClient;
        this.namespaceLookup = namespaceLookup;
        this.clock = clock;
    }

    public SearchAttribute register(String namespaceName, String rawName, String rawType) {
        requireNamespaceIfPresent(namespaceName);
        if (rawName == null && rawType == null) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Search attribute body is required");
        }
        String name = rawName == null ? null : rawName.trim();
        SearchAttributeType type = parseType(rawType);
        validateRegistration(name, type);
        return metadataStore.registerSearchAttribute(
                new SearchAttribute(name, type, clock.instant()));
    }

    public List<SearchAttribute> list(String namespaceName) {
        requireNamespaceIfPresent(namespaceName);
        return metadataStore.listSearchAttributes();
    }

    public void remove(String namespaceName, String rawName) {
        requireNamespaceIfPresent(namespaceName);
        if (rawName == null || rawName.isBlank()) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Search attribute name is required");
        }
        String name = rawName.trim();
        if (historyClient.isSearchAttributeInUse(name)) {
            throw new HistoryException(
                    Code.FAILED_PRECONDITION,
                    "Search attribute is in use by visibility records: " + name);
        }
        metadataStore.removeSearchAttribute(name);
    }

    private static final java.util.Set<String> BUILT_IN_FIELDS =
            java.util.Set.of(
                    "WorkflowId",
                    "RunId",
                    "WorkflowType",
                    "TaskQueue",
                    "ExecutionStatus",
                    "WorkflowStatus",
                    "StartTime",
                    "CloseTime",
                    "ExecutionTime",
                    "HistoryLength");

    private static void validateRegistration(String name, SearchAttributeType type) {
        if (name == null || name.isBlank()) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Search attribute name is required");
        }
        if (!name.matches("[A-Za-z][A-Za-z0-9_]{0,63}")) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT,
                    "Search attribute name must match [A-Za-z][A-Za-z0-9_]{0,63}");
        }
        if (BUILT_IN_FIELDS.stream().anyMatch(field -> field.equalsIgnoreCase(name))) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Search attribute is a built-in field: " + name);
        }
        if (type == null) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Search attribute type is required");
        }
    }

    public static SearchAttributeType parseType(String value) {
        if (value == null || value.isBlank()) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Search attribute type is required");
        }
        try {
            return SearchAttributeType.fromWire(value.trim());
        } catch (IllegalArgumentException ignored) {
            try {
                return SearchAttributeType.valueOf(value.trim().toUpperCase());
            } catch (IllegalArgumentException e) {
                throw new HistoryException(
                        Code.INVALID_ARGUMENT, "Unknown search attribute type: " + value);
            }
        }
    }
    private void requireNamespaceIfPresent(String namespaceName) {
        if (namespaceName != null && !namespaceName.isBlank()) {
            namespaceLookup.require(namespaceName);
        }
    }

}
