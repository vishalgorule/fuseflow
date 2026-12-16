package io.fuseflow.engine;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * Readiness check for the expected schema version.
 *
 * <p>The engine does not run migrations. It is ready only when the separate migration job has
 * applied the expected {@code schema_version} row in {@code fuseflow_meta}.
 */
@Component
public class SchemaVersionHealthIndicator
    implements org.springframework.boot.health.contributor.HealthIndicator {

  private final JdbcTemplate jdbc;
  private final String expectedVersion;

  public SchemaVersionHealthIndicator(
      JdbcTemplate jdbc, @Value("${fuseflow.schema.expected-version:1}") String expectedVersion) {
    this.jdbc = jdbc;
    this.expectedVersion = expectedVersion;
  }

  @Override
  public org.springframework.boot.health.contributor.Health health() {
    try {
      String actualVersion =
          jdbc.queryForObject(
              "SELECT value FROM fuseflow_meta WHERE key = 'schema_version'", String.class);
      if (expectedVersion.equals(actualVersion)) {
        return org.springframework.boot.health.contributor.Health.up()
            .withDetail("schemaVersion", actualVersion)
            .build();
      }
      return org.springframework.boot.health.contributor.Health.down()
          .withDetail("schemaVersion", actualVersion)
          .withDetail("expectedVersion", expectedVersion)
          .build();
    } catch (DataAccessException e) {
      return org.springframework.boot.health.contributor.Health.down()
          .withDetail("expectedVersion", expectedVersion)
          .withDetail("error", e.getMessage())
          .build();
    }
  }
}
