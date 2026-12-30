package io.fuseflow.api.controller;

import io.fuseflow.api.service.SearchAttributeService;
import io.fuseflow.persistence.spi.model.SearchAttribute;

import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Cluster admin search attribute endpoints.
 */
@RestController
@RequestMapping("/v1/admin/search-attributes")
public class AdminSearchAttributeController {

    private final SearchAttributeService searchAttributeService;

    public AdminSearchAttributeController(SearchAttributeService searchAttributeService) {
        this.searchAttributeService = searchAttributeService;
    }

    @PutMapping("/{name}")
    public Map<String, Object> register(
            @PathVariable("name") String name, @RequestBody Map<String, Object> body) {
        Object type = body == null ? null : body.get("type");
        SearchAttribute saved =
                searchAttributeService.register(
                        null, name, type == null ? null : String.valueOf(type));
        return toMap(saved);
    }

    @GetMapping
    public Map<String, Object> list() {
        List<Map<String, Object>> attributes = new ArrayList<>();
        for (SearchAttribute attribute : searchAttributeService.list(null)) {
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
    public Map<String, Object> remove(@PathVariable("name") String name) {
        searchAttributeService.remove(null, name);
        return Map.of();
    }

    private static Map<String, Object> toMap(SearchAttribute attribute) {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("name", attribute.name());
        response.put("type", attribute.type().wireName());
        response.put("createdAt", attribute.createdAt());
        return response;
    }
}
