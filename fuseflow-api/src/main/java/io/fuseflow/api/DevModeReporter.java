package io.fuseflow.api;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * Reports startup with the dev profile, which enables automatic database migrations.
 */
@Component
@Profile("dev")
class DevModeReporter implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(DevModeReporter.class);

    @Override
    public void run(ApplicationArguments args) {
        log.info("FuseFlow API started with dev profile; history and matching run as separate services");
    }
}
