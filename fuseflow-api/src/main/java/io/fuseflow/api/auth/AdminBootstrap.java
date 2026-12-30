package io.fuseflow.api.auth;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/**
 * Creates the configured initial admin user when it does not exist yet.
 */
@Component
public class AdminBootstrap implements ApplicationRunner {

    private final AuthService authService;
    private final String username;
    private final String password;
    private final String internalApiKey;

    public AdminBootstrap(
            AuthService authService,
            @Value("${fuseflow.auth.bootstrap-admin-username:}") String username,
            @Value("${fuseflow.auth.bootstrap-admin-password:}") String password,
            @Value("${fuseflow.auth.bootstrap-internal-api-key:}") String internalApiKey) {
        this.authService = authService;
        this.username = username;
        this.password = password;
        this.internalApiKey = internalApiKey;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (!authService.authEnabled()) {
            return;
        }
        authService.ensureBootstrapAdmin(username, password);
        authService.ensureBootstrapApiKey(internalApiKey);
    }
}
