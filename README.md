# FuseFlow

Distributed workflow orchestration platform. Design documents are in [`docs/`](docs/README.md).

## Phase 0 setup

Requirements: Java 25, Docker.

```bash
docker compose up -d          # starts Postgres 16 on localhost:5432 and runs the migration job
./mvnw verify                 # build, unit tests, migration test, Spotless check
```

Run the separate migration job again after adding a migration:

```bash
docker compose run --rm migrate
```

Start the engine service against the Compose database:

```bash
./mvnw -B package && java -jar fuseflow-engine/target/fuseflow-engine-0.0.1-SNAPSHOT.jar
```

The engine does not run migrations. Its readiness endpoint is
`http://localhost:8080/actuator/health/readiness`. It is `UP` only when Postgres is
reachable and `fuseflow_meta.schema_version` matches `fuseflow.schema.expected-version`.

Default database settings: URL `jdbc:postgresql://localhost:5432/fuseflow`, user
`fuseflow`, password `fuseflow`. Override them with `FUSEFLOW_DB_URL`,
`FUSEFLOW_DB_USER`, and `FUSEFLOW_DB_PASSWORD`.

The target production design runs Flyway in a separate migration job with the
`fuseflow_migrator` role before rollout (ADR-0013). The engine then runs with DML rights
and checks the schema version at readiness.

## Services

The Maven modules match the services in [ADR-0011](docs/adr/0011-five-services-timer-in-engine.md),
the production hardening rules in [ADR-0012](docs/adr/0012-production-ready-core.md), and
the review fixes in [ADR-0013](docs/adr/0013-production-review-fixes.md).

| Module | Service | Purpose |
|--------|---------|---------|
| `fuseflow-engine` | engine | Core: registry, history, scheduler, matching, timer, outbox writes. Owns all workflow tables and is the only database writer. Spring Boot host; Flyway migration resources run through a separate migration job |
| `fuseflow-api` | api | Commands and queries. Stateless, no database access; calls the engine over internal gRPC |
| `fuseflow-api-gateway` | api-gateway | Required public REST edge: TLS, API-key check with scopes, private forwarding to the API, rate limit, request size limit |
| `fuseflow-worker-gateway` | worker-gateway | Worker connections over gRPC. Stateless, no database access |
| `fuseflow-sdk` | SDK library | Java client runtime for workers |
