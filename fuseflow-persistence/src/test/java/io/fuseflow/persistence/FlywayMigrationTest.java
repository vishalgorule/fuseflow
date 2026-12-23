package io.fuseflow.persistence;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

@Testcontainers(disabledWithoutDocker = true)
class FlywayMigrationTest {

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"));

    @Test
    void baselineMigrationCreatesSchemaVersion() throws Exception {
        Flyway.configure()
                .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .locations("classpath:db/migration")
                .load()
                .migrate();

        try (Connection connection =
                     DriverManager.getConnection(
                             POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             Statement statement = connection.createStatement()) {
            try (ResultSet resultSet =
                         statement.executeQuery(
                                 "SELECT count(*) FROM flyway_schema_history"
                                         + " WHERE version = '1' AND success = true")) {
                resultSet.next();
                assertEquals(1, resultSet.getInt(1));
            }
            try (ResultSet resultSet =
                         statement.executeQuery("SELECT value FROM fuseflow_meta WHERE key = 'schema_version'")) {
                resultSet.next();
                assertEquals("2", resultSet.getString(1));
            }
        }
    }
}
