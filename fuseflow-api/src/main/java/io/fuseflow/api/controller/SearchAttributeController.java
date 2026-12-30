package io.fuseflow.api.controller;

import io.fuseflow.api.service.SearchAttributeService;
import io.fuseflow.persistence.spi.model.SearchAttribute;

import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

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

    private final SearchAttributeService searchAttributeService;

    public SearchAttributeController(SearchAttributeService searchAttributeService) {
        this.searchAttributeService = searchAttributeService;
    }

    @PostMapping
    public Map<String, Object> register(
            @PathVariable("ns") String ns, @RequestBody RegisterSearchAttributeBody body) {
        SearchAttribute saved =
                searchAttributeService.register(
                        ns,
                        body == null ? null : body.name(),
                        body == null ? null : body.type());
        return toMap(saved);
    }

    @GetMapping
    public Map<String, Object> list(@PathVariable("ns") String ns) {
        List<Map<String, Object>> attributes = new ArrayList<>();
        for (SearchAttribute attribute : searchAttributeService.list(ns)) {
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
    public Map<String, Object> remove(@PathVariable("ns") String ns, @PathVariable("name") String name) {
        searchAttributeService.remove(ns, name);
        return Map.of();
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
