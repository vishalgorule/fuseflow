package io.fuseflow.api.auth;

import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Session auth endpoints for the dashboard.
 */
@RestController
@RequestMapping("/v1/auth")
public class AuthController {

    private final AuthService authService;

    public AuthController(AuthService authService) {
        this.authService = authService;
    }

    @PostMapping("/login")
    public Map<String, Object> login(@RequestBody Map<String, Object> body) {
        String username = stringValue(body, "username");
        String password = stringValue(body, "password");
        return sessionResponse(authService.login(username, password));
    }

    @PostMapping("/refresh")
    public Map<String, Object> refresh(@RequestBody Map<String, Object> body) {
        String refreshToken = stringValue(body, "refreshToken");
        if (refreshToken == null) {
            refreshToken = stringValue(body, "refresh_token");
        }
        return sessionResponse(authService.refresh(refreshToken));
    }

    @PostMapping("/logout")
    public Map<String, Object> logout(@RequestBody(required = false) Map<String, Object> body) {
        String refreshToken = stringValue(body, "refreshToken");
        if (refreshToken == null) {
            refreshToken = stringValue(body, "refresh_token");
        }
        authService.logout(AuthContext.current(), refreshToken);
        return Map.of();
    }

    @GetMapping("/me")
    public AuthService.MeView me() {
        AuthPrincipal principal = AuthContext.current();
        if (principal == null) {
            throw new HistoryException(Code.UNAUTHENTICATED, "Authentication required");
        }
        return authService.me(principal);
    }

    private static Map<String, Object> sessionResponse(AuthService.Session session) {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("accessToken", session.accessToken());
        response.put("token", session.accessToken());
        response.put("refreshToken", session.refreshToken());
        response.put("expiresIn", session.expiresInSeconds());
        response.put("user", session.user());
        return response;
    }

    private static String stringValue(Map<String, Object> body, String key) {
        if (body == null) {
            return null;
        }
        Object value = body.get(key);
        return value instanceof String text ? text : null;
    }
}
