package io.fuseflow.api.auth;

/**
 * Request-scoped holder for the authenticated principal.
 */
public final class AuthContext {

    private static final ThreadLocal<AuthPrincipal> CURRENT = new ThreadLocal<>();

    private AuthContext() {
    }

    public static void set(AuthPrincipal principal) {
        CURRENT.set(principal);
    }

    public static AuthPrincipal current() {
        return CURRENT.get();
    }

    public static void clear() {
        CURRENT.remove();
    }
}
