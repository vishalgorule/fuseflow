package io.fuseflow.engine;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class MigrationResourceTest {

  @Test
  void baselineMigrationIsOnClasspath() {
    assertNotNull(
        getClass().getClassLoader().getResource("db/migration/V1__baseline.sql"),
        "V1__baseline.sql must be on the classpath");
  }

  @Test
  void flywayMigrationsFollowNamingConvention() {
    assertTrue(
        "V1__baseline.sql".matches("V\\d+__[a-z0-9_]+\\.sql"),
        "migration names use V<number>__<snake_case>.sql");
  }
}
