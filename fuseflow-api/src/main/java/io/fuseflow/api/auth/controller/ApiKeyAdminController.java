package io.fuseflow.api.auth.controller;

import io.fuseflow.api.auth.AuthService;
import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;

import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Cluster admin API key endpoints. The raw key is returned only at creation.
 */
@RestController
@RequestMapping("/v1/admin/api-keys")
public class ApiKeyAdminController {

    private final AuthService authService;

    public ApiKeyAdminController(AuthService authService) {
        this.authService = authService;
    }

    @PostMapping
    public Map<String, Object> create(@RequestBody Map<String, Object> body) {
        String namespace = stringValue(body, "namespace");
        String scope = stringValue(body, "scope");
        AuthService.CreatedApiKey created = authService.createApiKey(namespace, scope);
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("keyId", created.keyId());
        response.put("apiKey", created.apiKey());
        response.put("key", created.apiKey());
        response.put("namespace", created.namespace());
        response.put("scope", created.scope());
        response.put("createdAt", created.createdAt());
        return response;
    }

    @GetMapping
    public List<AuthService.ApiKeyView> list() {
        return authService.listApiKeys();
    }

    @DeleteMapping("/{keyId}")
    public Map<String, Object> revoke(@PathVariable("keyId") String keyId) {
        UUID id;
        try {
            id = UUID.fromString(keyId);
        } catch (IllegalArgumentException e) {
            throw new HistoryException(Code.INVALID_ARGUMENT, "Invalid key ID");
        }
        authService.revokeApiKey(id);
        return Map.of();
    }

    private static String stringValue(Map<String, Object> body, String key) {
        if (body == null) {
            return null;
        }
        Object value = body.get(key);
        return value instanceof String text ? text : null;
    }
}
