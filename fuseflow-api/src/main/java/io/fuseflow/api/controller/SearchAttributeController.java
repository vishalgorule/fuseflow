package io.fuseflow.api.controller;

import io.fuseflow.api.support.NamespaceLookup;
import io.fuseflow.history.error.HistoryException;
import io.fuseflow.history.error.HistoryException.Code;
import io.fuseflow.history.visibility.SearchAttributes;
import io.fuseflow.persistence.spi.MetadataStore;
import io.fuseflow.persistence.spi.VisibilityStore;
import io.fuseflow.persistence.spi.model.SearchAttribute;
import io.fuseflow.persistence.spi.model.SearchAttribute.SearchAttributeType;

import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Clock;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Cluster-level search attribute registration used by start, upsert, and visibility queries.
 */
@RestController
@RequestMapping("/v1/namespaces/{ns}/search-attributes")
public class SearchAttributeController {

    private final MetadataStore metadataStore;
    private final VisibilityStore visibilityStore;
    private final NamespaceLookup namespaceLookup;
    private final Clock clock;

    public SearchAttributeController(
            MetadataStore metadataStore,
            VisibilityStore visibilityStore,
            NamespaceLookup namespaceLookup,
            Clock clock) {
        this.metadataStore = metadataStore;
        this.visibilityStore = visibilityStore;
        this.namespaceLookup = namespaceLookup;
        this.clock = clock;
    }

    @PostMapping
    public Map<String, Object> register(
            @PathVariable String ns, @RequestBody RegisterSearchAttributeBody body) {
        namespaceLookup.require(ns);
        if (body == null) {
            throw new HistoryException(
                    Code.INVALID_ARGUMENT, "Search attribute body is required");
        }
        String name = body.name() == null ? null : body.name().trim();
        SearchAttributeType type = parseType(body.type());
        SearchAttributes.validateRegistration(name, type);
        SearchAttribute saved =
                metadataStore.registerSearchAttribute(
                        new SearchAttribute(name, type, clock.instant()));
        return toMap(saved);
    }

    @GetMapping
    public Map<String, Object> list(@PathVariable String ns) {
        namespaceLookup.require(ns);
        List<Map<String, Object>> attributes = new ArrayList<>();
        for (SearchAttribute attribute : metadataStore.listSearchAttributes()) {
            attributes.add(
                    Map.of(
                            "name", attribute.name(),
                            "type", attribute.type().wireName(),
                            "createdAt", attribute.createdAt()));
        }
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("searchAttributes", attributes);
        return response;
    }

    @DeleteMapping("/{name}")
    public Map<String, Object> remove(@PathVariable String ns, @PathVariable String name) {
        namespaceLookup.require(ns);
        if (name == null || name.isBlank()) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Search attribute name is required");
        }
        if (visibilityStore.isSearchAttributeInUse(name.trim())) {
            throw new HistoryException(
                    Code.FAILED_PRECONDITION,
                    "Search attribute is in use by visibility records: " + name);
        }
        metadataStore.removeSearchAttribute(name.trim());
        return Map.of();
    }

    private static SearchAttributeType parseType(String value) {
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

    private static Map<String, Object> toMap(SearchAttribute attribute) {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("name", attribute.name());
        response.put("type", attribute.type().wireName());
        response.put("createdAt", attribute.createdAt());
        return response;
    }

    public record RegisterSearchAttributeBody(String name, String type) {
    }
}
