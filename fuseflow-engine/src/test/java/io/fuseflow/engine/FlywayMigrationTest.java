package io.fuseflow.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(classes = FuseFlowApplication.class)
class FlywayMigrationTest {

  @Container
  static final PostgreSQLContainer POSTGRES =
      new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

  @Autowired private JdbcTemplate jdbc;

  @Autowired private SchemaVersionHealthIndicator schemaVersionHealthIndicator;

  @DynamicPropertySource
  static void datasourceProperties(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
  }

  @Test
  void engineIsReadyOnlyAfterTheMigrationJobRuns() {
    assertEquals("DOWN", schemaVersionHealthIndicator.health().getStatus().getCode());

    Flyway.configure()
        .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
        .locations("classpath:db/migration")
        .load()
        .migrate();

    assertEquals("UP", schemaVersionHealthIndicator.health().getStatus().getCode());

    Integer applied =
        jdbc.queryForObject(
            "SELECT count(*) FROM flyway_schema_history WHERE version = '1' AND success = true",
            Integer.class);
    assertEquals(1, applied);

    String schemaVersion =
        jdbc.queryForObject(
            "SELECT value FROM fuseflow_meta WHERE key = 'schema_version'", String.class);
    assertEquals("1", schemaVersion);
  }
}
