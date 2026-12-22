# FuseFlow

Distributed workflow orchestration platform. The architecture plan is in
[`docs-1/`](docs/README.md). The old design in [`docs/`](docs/README.md) is kept as
decision history and is superseded.

This repo is at milestone **M0 — repo setup**. The modules are skeletons. They have no
workflow logic yet. M1 starts the storage layer.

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

## CI

`.github/workflows/ci.yml` runs two jobs:

- Backend: `./mvnw -B verify` (build, unit tests, Flyway migration test).

## Development conventions

- Keep shared dependencies and versions in the root `pom.xml`.
  - Put a dependency used by all modules in the root `<dependencies>`.
  - Put a dependency used by some modules in the root `<dependencyManagement>`. Then list it in the module POM without a version.
  - The Spring Boot parent manages third-party versions. Do not repeat versions in module POMs.
  - Do not add a plugin to each module if the root `pom.xml` can configure it in `pluginManagement`.
- Dashboard: `npm ci`, `npm run build`, `npm test`.
