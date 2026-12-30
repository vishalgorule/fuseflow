package io.fuseflow.api.auth.controller;

import io.fuseflow.api.auth.AuthService;

import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Cluster admin user management endpoints.
 */
@RestController
@RequestMapping("/v1/admin/users")
public class UserAdminController {

    private final AuthService authService;

    public UserAdminController(AuthService authService) {
        this.authService = authService;
    }

    @PostMapping
    public AuthService.UserView create(@RequestBody Map<String, Object> body) {
        return authService.createUser(
                stringValue(body, "username"),
                stringValue(body, "password"),
                stringValue(body, "role"),
                namespaces(body));
    }

    @GetMapping
    public List<AuthService.UserView> list() {
        return authService.listUsers();
    }

    @PatchMapping("/{username}")
    public AuthService.UserView update(
            @PathVariable("username") String username, @RequestBody Map<String, Object> body) {
        return authService.updateUser(
                username,
                stringValue(body, "password"),
                stringValue(body, "role"),
                body != null && (body.containsKey("namespaces") || body.containsKey("namespaceBindings"))
                        ? namespaces(body)
                        : null,
                boolValue(body, "disabled"));
    }

    @DeleteMapping("/{username}")
    public AuthService.UserView disable(@PathVariable("username") String username) {
        return authService.disableUser(username);
    }

    private static List<String> namespaces(Map<String, Object> body) {
        if (body == null) {
            return List.of();
        }
        Object raw = body.get("namespaces");
        if (raw == null) {
            raw = body.get("namespaceBindings");
        }
        if (raw == null) {
            return List.of();
        }
        List<String> values = new ArrayList<>();
        if (raw instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof String text) {
                    values.add(text);
                }
            }
        }
        return values;
    }

    private static String stringValue(Map<String, Object> body, String key) {
        if (body == null) {
            return null;
        }
        Object value = body.get(key);
        return value instanceof String text ? text : null;
    }

    private static Boolean boolValue(Map<String, Object> body, String key) {
        if (body == null) {
            return null;
        }
        Object value = body.get(key);
        return value instanceof Boolean flag ? flag : null;
    }
}
