package io.fuseflow.api;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * Reports the roles that run in the local single-process dev mode.
 */
@Component
@Profile("dev")
class DevModeReporter implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(DevModeReporter.class);

    @Override
    public void run(ApplicationArguments args) {
        log.info("FuseFlow dev mode started: API, HISTORY, and MATCHING in one process");
    }
}
