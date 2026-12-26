# FuseFlow

Distributed workflow orchestration platform. The architecture plan is in
[`docs/`](docs/README.md).

M1 (storage SPI and Postgres reference backend), M2 (API service, history core, and
workflow tasks), and M3 (matching service, real workers, retries, sticky execution) are
complete. `fuseflow-matching` owns task queue partitions, leases, durable backlog,
long poll, dispatch leases, rate limits, backlog caps, and no-poller alerts.
`fuseflow-history` runs workflow and activity lifecycles, server-side retries, timeouts,
heartbeats, and sticky fallback. `fuseflow-api` serves REST and gRPC worker calls.
`fuseflow-sdk` provides the Java worker with partition and sticky pollers, activity
pollers, chunked history, and an LRU workflow state cache. The next milestone is M4
(full workflow features). The `dev` profile wires API, history, and matching in one
process.

## Requirements

- Java 25
- Docker with Docker Compose
- Node 24 and npm (for the dashboard)

## Quick start

```bash
./mvnw verify                 # build, unit tests, Flyway migration test

cd fuseflow-dashboard
npm ci
npm run build
npm test
cd ..

docker compose up --build     # Postgres 16, migration job, dev process
```

Check the dev process after Compose starts it:

```bash
curl http://localhost:8081/healthz
curl http://localhost:8081/readyz
docker compose logs dev
```

The API listens on `http://localhost:8080`. The health endpoints are on port 8081.

Stop and reset local data:

```bash
docker compose down -v
```

## Local dev process without Docker build

Start the database and run migrations:

```bash
docker compose up -d postgres
docker compose run --rm migrate
```

Then run the one-process dev mode on the host:

```bash
./mvnw -pl fuseflow-api -am spring-boot:run -Dspring-boot.run.profiles=dev
```

The `dev` profile starts the API, history, and matching roles in one process. See
[ADR-0001](docs/adr/0001-service-roles-api-history-matching-worker.md).

## Compose services

| Service | Image / build | Purpose |
|---------|---------------|---------|
| `postgres` | `postgres:16` | Database `fuseflow_metadata` on port 5432 |
| `migrate` | `flyway/flyway:11` | Applies `fuseflow-persistence/src/main/resources/db/migration`, then exits |
| `dev` | `Dockerfile.dev` | One-process dev mode: API, history, matching |

Local defaults: user `fuseflow`, password `fuseflow`. Copy `.env.example` to `.env` to
override them. Do not commit `.env`.

## Modules

| Module | Type | Purpose |
|--------|------|---------|
| `fuseflow-persistence` | library | Storage SPI, Postgres adapters, Flyway migrations (M1) |
| `fuseflow-history` | service | Owns history shards and workflow state machines (M2) |
| `fuseflow-matching` | service | Owns task queue partitions and dispatch (M3) |
| `fuseflow-api` | service | REST and gRPC API for clients, workers, and dashboard (M2) |
| `fuseflow-internal-worker` | service | Runs system workflows in `fuseflow-system` (M5) |
| `fuseflow-sdk` | library | Java SDK: annotations, replay, worker loops (M2) |
| `fuseflow-dashboard` | React app | Browser console (M8) |

## Migrations

Migrations are in `fuseflow-persistence/src/main/resources/db/migration`. Run the
migration job again after adding a migration:

```bash
docker compose run --rm migrate
```

The migration test uses Testcontainers with `postgres:16`. It is skipped when Docker is
not available.

## Development conventions

- Keep shared dependencies and versions in the root `pom.xml`.
  - Put a dependency used by all modules in the root `<dependencies>`.
  - Put a dependency used by some modules in the root `<dependencyManagement>`. Then list it in the module POM without a version.
  - The Spring Boot parent manages third-party versions. Do not repeat versions in module POMs.
  - Do not add a plugin to each module if the root `pom.xml` can configure it in `pluginManagement`.
- Dashboard: `npm ci`, `npm run build`, `npm test`.
