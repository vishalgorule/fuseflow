package io.fuseflow.api;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(
        properties = {
                "fuseflow.history.runtime-enabled=false",
                "fuseflow.matching.runtime-enabled=false",
                "fuseflow.migrate-on-start=false",
                "fuseflow.bootstrap-topology-on-start=false"
        })
class AppTest {

    @Test
    void contextLoads() {
    }
}
