package io.fuseflow.api.auth.controller;

import io.fuseflow.api.auth.AuthContext;
import io.fuseflow.api.auth.AuthPrincipal;
import io.fuseflow.api.auth.AuthService;
import io.fuseflow.contracts.error.HistoryException;
import io.fuseflow.contracts.error.HistoryException.Code;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseCookie;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Session auth endpoints for the dashboard.
 */
@RestController
@RequestMapping("/v1/auth")
public class AuthController {

    static final String REFRESH_COOKIE = "fuseflow_refresh";
    static final String SESSION_COOKIE = "fuseflow_session";
    private static final Duration COOKIE_MAX_AGE = Duration.ofDays(30);

    private final AuthService authService;

    public AuthController(AuthService authService) {
        this.authService = authService;
    }

    @PostMapping("/login")
    public Map<String, Object> login(
            @RequestBody Map<String, Object> body,
            HttpServletRequest request,
            HttpServletResponse response) {
        String username = stringValue(body, "username");
        String password = stringValue(body, "password");
        AuthService.Session session = authService.login(username, password);
        writeSessionCookies(request, response, session.refreshToken());
        return sessionResponse(session);
    }

    @PostMapping("/refresh")
    public Map<String, Object> refresh(
            @RequestBody(required = false) Map<String, Object> body,
            HttpServletRequest request,
            HttpServletResponse response) {
        String refreshToken = stringValue(body, "refreshToken");
        if (refreshToken == null) {
            refreshToken = stringValue(body, "refresh_token");
        }
        if (refreshToken == null) {
            refreshToken = cookieValue(request, REFRESH_COOKIE);
        }
        AuthService.Session session = authService.refresh(refreshToken);
        writeSessionCookies(request, response, session.refreshToken());
        return sessionResponse(session);
    }

    @PostMapping("/logout")
    public Map<String, Object> logout(
            @RequestBody(required = false) Map<String, Object> body,
            HttpServletRequest request,
            HttpServletResponse response) {
        String refreshToken = stringValue(body, "refreshToken");
        if (refreshToken == null) {
            refreshToken = stringValue(body, "refresh_token");
        }
        if (refreshToken == null) {
            refreshToken = cookieValue(request, REFRESH_COOKIE);
        }
        try {
            authService.logout(AuthContext.current(), refreshToken);
        } finally {
            clearSessionCookies(request, response);
        }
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

    private static void writeSessionCookies(
            HttpServletRequest request, HttpServletResponse response, String refreshToken) {
        boolean secure = isSecure(request);
        ResponseCookie refresh =
                ResponseCookie.from(REFRESH_COOKIE, refreshToken)
                        .httpOnly(true)
                        .secure(secure)
                        .sameSite("Strict")
                        .path("/v1/auth")
                        .maxAge(COOKIE_MAX_AGE)
                        .build();
        ResponseCookie marker =
                ResponseCookie.from(SESSION_COOKIE, "1")
                        .httpOnly(false)
                        .secure(secure)
                        .sameSite("Strict")
                        .path("/")
                        .maxAge(COOKIE_MAX_AGE)
                        .build();
        response.addHeader(HttpHeaders.SET_COOKIE, refresh.toString());
        response.addHeader(HttpHeaders.SET_COOKIE, marker.toString());
    }

    private static void clearSessionCookies(
            HttpServletRequest request, HttpServletResponse response) {
        boolean secure = isSecure(request);
        ResponseCookie refresh =
                ResponseCookie.from(REFRESH_COOKIE, "")
                        .httpOnly(true)
                        .secure(secure)
                        .sameSite("Strict")
                        .path("/v1/auth")
                        .maxAge(Duration.ZERO)
                        .build();
        ResponseCookie marker =
                ResponseCookie.from(SESSION_COOKIE, "")
                        .httpOnly(false)
                        .secure(secure)
                        .sameSite("Strict")
                        .path("/")
                        .maxAge(Duration.ZERO)
                        .build();
        response.addHeader(HttpHeaders.SET_COOKIE, refresh.toString());
        response.addHeader(HttpHeaders.SET_COOKIE, marker.toString());
    }

    private static boolean isSecure(HttpServletRequest request) {
        String forwarded = request.getHeader("X-Forwarded-Proto");
        return request.isSecure()
                || (forwarded != null && forwarded.equalsIgnoreCase("https"));
    }

    private static String cookieValue(HttpServletRequest request, String name) {
        if (request.getCookies() == null) {
            return null;
        }
        for (var cookie : request.getCookies()) {
            if (name.equals(cookie.getName())) {
                return cookie.getValue();
            }
        }
        return null;
    }

    private static String stringValue(Map<String, Object> body, String key) {
        if (body == null) {
            return null;
        }
        Object value = body.get(key);
        return value instanceof String text ? text : null;
    }
}
