package io.fuseflow.api.support;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.model.Namespace;

import org.springframework.stereotype.Component;

/**
 * Resolves a namespace name from the request path, or fails with NOT_FOUND.
 */
@Component
public class NamespaceLookup {

    private final MetadataStore metadataStore;

    public NamespaceLookup(MetadataStore metadataStore) {
        this.metadataStore = metadataStore;
    }

    public Namespace require(String name) {
        Namespace namespace = metadataStore.getNamespaceByName(name);
        if (namespace == null) {
            throw new HistoryException(Code.NOT_FOUND, "Namespace not found: " + name);
        }
        return namespace;
    }
}
