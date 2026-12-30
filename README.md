# FuseFlow

Distributed workflow orchestration platform. The architecture plan is in
[`docs/`](docs/README.md).

M1 (storage SPI and Postgres reference backend), M2 (API service, history core, and
workflow tasks), M3 (matching service, real workers, retries, sticky execution),
M4 (full workflow features), M5 (schedules, internal worker, retention, archival,
and rebalancing), M6 (worker versioning, operations API, and auth), M7 (multi-group
shard routing, online shard moves, capacity limits, and cluster presets), and M8
(dashboard, containers, Compose, Helm, Istio mesh, and kind checks) are complete.
`fuseflow-matching` owns task queue partitions, leases,
durable backlog, long poll, dispatch leases, rate limits, backlog caps, and no-poller
alerts. `fuseflow-history` runs workflow and activity lifecycles, server-side retries,
timeouts, heartbeats, sticky fallback, signals, updates, child workflows, timers,
cancellation, search attributes, visibility queries, retention cleanup, and archival
before delete. `fuseflow-api` serves REST and gRPC calls, including schedule and
namespace lifecycle APIs. `fuseflow-internal-worker` runs system workflows in
`fuseflow-system`: schedules and the rebalance coordinator.
`fuseflow-sdk` provides the Java worker with partition and sticky pollers, activity
pollers, chunked history, an LRU workflow state cache, and full workflow context APIs.
`fuseflow-contracts` holds the shared protobuf definitions, DTOs, and internal service
contracts. History, matching, API, and the internal worker run as separate processes.
History and matching expose internal gRPC endpoints; API and the internal worker call
them over gRPC.

## Requirements

- Java 25
- Docker with Docker Compose
- `kind`, `kubectl`, `helm`, and `openssl` for the local Kubernetes and Istio checks
- Node 24 and npm when working on `fuseflow-dashboard`

## Quick start

```bash
./mvnw verify                 # build, unit tests, Flyway migration test
docker compose --profile core up --build -d
```

Check the API after Compose starts it:

```bash
curl http://localhost:8081/healthz
curl http://localhost:8081/readyz
docker compose logs api
```

The `core` profile starts Postgres 16, the migration job, history, matching, API, the
internal worker, and the dashboard. The API listens on `http://localhost:8080`. The
dashboard is at `http://localhost:3000` and forwards `/v1` to the API for local use. The API
health endpoints are on port 8081. Inside Compose, history and matching listen on gRPC port
9090 and health port 8081. Compose has auth enabled by default. Log in to the dashboard as
`admin` / `change-me`, or use the bootstrap internal API key for workers. Change the defaults
in `.env` before any shared use.

Add the example worker with `docker compose --profile core --profile with-worker up -d` or
use the single-JVM development profile with `docker compose --profile dev up -d`.

## Run end to end

Run the order workflow through the real services and SDK worker:

```bash
./scripts/run-e2e.sh                    # start local services, run worker and workflow
./scripts/run-e2e.sh --docker           # run services in Docker Compose
./scripts/run-e2e.sh --docker --no-build # reuse existing Docker images
./scripts/run-e2e.sh --stop             # also stop the services at the end
./scripts/stop.sh                       # stop worker, services, and Compose containers
./scripts/stop.sh --volumes             # also delete local PostgreSQL data
```

The local scripts start PostgreSQL, apply migrations, and start history, matching, API, and the
internal worker in the background. Logs and PID files are in `.run/`. The end-to-end script
starts the worker in `fuseflow-example`, then:

1. registers the `orders` namespace and the `OrderStatus` search attribute,
2. starts `OrderWorkflow` with REST,
3. waits for the `PaymentActivity` result and the `awaiting-approval` query status,
4. sends the `approve` signal,
5. checks the `COMPLETED` status, the summary query, the history events, and visibility.

Reuse the existing jars with `--no-build`. Use `scripts/start.sh` to start only the local
services. With `--docker`, the API, history, matching, and internal worker run as Compose
containers. The example worker still runs on the host and uses the API gRPC port published on
`localhost:9090`. The worker reads `FUSEFLOW_ENDPOINT` (default `localhost:9090`),
`FUSEFLOW_NAMESPACE`, and `FUSEFLOW_TASK_QUEUE` (both default `orders`).

Stop and reset local data:

```bash
docker compose down -v
```

## Local services without Docker build

Start the database and run migrations:

```bash
docker compose up -d postgres
docker compose run --rm migrate
```

Then start all services on the host with `./scripts/start.sh`. The script builds the jars,
starts each service, and waits for health checks. Local ports:

| Service | gRPC | HTTP / health |
|---------|------|---------------|
| `fuseflow-api` | 9090 | REST 8080, health 8081 |
| `fuseflow-history` | 9091 | health 8083 |
| `fuseflow-matching` | 9092 | health 8084 |
| `fuseflow-internal-worker` | - | health 8082 |

The services call each other through gRPC. See
[ADR-0001](docs/adr/0001-service-roles-api-history-matching-worker.md).

## Compose services

| Service | Image / build | Purpose |
|---------|---------------|---------|
| `postgres` | `postgres:16` | Database `fuseflow_metadata` on port 5432 |
| `migrate` | `Dockerfile.migrate` | Applies `fuseflow-persistence/src/main/resources/db/migration`, then exits |
| `history` | `Dockerfile.history` | Owns history shards and runs workflow state machines |
| `matching` | `Dockerfile.matching` | Owns task queue partitions and dispatch |
| `api` | `Dockerfile.api` | REST and gRPC API for clients, workers, and dashboard |
| `internal-worker` | `Dockerfile.internal-worker` | Runs schedule and rebalance system workflows in `fuseflow-system` |
| `dashboard` | `Dockerfile.dashboard` | React console on port 3000; nginx forwards `/v1` to the API |
| `worker` (`with-worker`) | `Dockerfile.example` | Optional SDK example worker |
| `dev` (`dev`) | `Dockerfile.api` | Single-JVM API, history, and matching for development; auth off |

Local defaults: user `fuseflow`, password `fuseflow`. Copy `.env.example` to `.env` to
override them. Do not commit `.env`.

Schedules use the system namespace `fuseflow-system` and the `internal-worker` service.
The dev scripts start it on port 8082 next to the API. Archival is off by default.
Set `FUSEFLOW_ARCHIVAL_BUCKET` and the related `FUSEFLOW_ARCHIVAL_*` variables to use an
S3-compatible store; namespace history and visibility archival flags then copy runs
before retention deletes them. `FUSEFLOW_HISTORY_RETENTION_OVERRIDE` shortens retention
for local tests. If archival fails, deletion is postponed and retried, and an alert is
logged after `FUSEFLOW_HISTORY_ARCHIVE_ALERT_WINDOW`.

## Kubernetes and Istio (local)

The local Kubernetes path creates a three-node `kind` cluster with Istio, builds the local
images, installs the Helm chart with the dashboard enabled, and applies STRICT mTLS,
default-deny AuthorizationPolicies, and ingress routes:

```bash
./scripts/kind-up.sh                 # create cluster, install Istio and FuseFlow
./scripts/kind-test.sh --all         # smoke, mesh, rolling, failure, load
./scripts/kind-test.sh --mixed       # mixed workload with the example worker
./scripts/kind-down.sh               # delete the kind cluster
```

The chart is in `deploy/helm/fuseflow`; local values are in `deploy/values-local-k8s.yaml`.
The dashboard is enabled in the chart. On kind it is served at
`https://console.fuseflow:18443` through the Istio ingress gateway. The local values use
small CPU and memory settings for a laptop. Tune them for real clusters and see
[`docs/10-risks-and-limits.md`](docs/10-risks-and-limits.md) for limits and measured local
results. Deployment details are in
[`docs/13-containers-kubernetes-istio.md`](docs/13-containers-kubernetes-istio.md).

## Limits

- Local Compose runs one replica of each service. Local kind uses small CPU limits, one
  Postgres pod, and `metrics-server`; `scripts/kind-test.sh --hpa` checks CPU HPA scaling.
- Local kind load and mixed results are smoke measurements on one laptop, not production
  capacity. Timings change a lot with host CPU load. See
  [`docs/10-risks-and-limits.md`](docs/10-risks-and-limits.md#m8-measured-results-local).
- Staging chaos, DR restore, three-zone failover, rolling under heavy load, and the 50,000
  transitions/s target are still open. The v1 tag waits for the commit.

## M8 status (2026-12-30)

Local M8 work is complete, including the dashboard. The dashboard has login with HttpOnly
refresh cookies, workflow list/search, start, detail with live history and actions, schedules,
task queues, and admin pages. Local checks passed: dashboard unit tests (12/12), production
build, Compose end-to-end, browser flow (admin login, start, history, cancel, logout, reload
session restore, viewer read-only), kind smoke with the dashboard through Istio, full kind
`--all` (smoke, mesh, rolling, failure, load, mixed), and `--hpa` with metrics-server.

Still open for future work:

- Staging checks are not run: chaos C1-C17, DR restore, three-zone failover, rolling
  upgrade under heavy load, 50,000 transitions/s, and staging profile deployment.
- The v1 tag waits for the commit.
- Tune PDB drain and resource limits on staging.
- Add the Playwright F18 check as a committed test dependency when CI has browsers.

## Modules

| Module | Type | Purpose |
|--------|------|---------|
| `fuseflow-persistence` | library | Storage SPI, Postgres adapters, Flyway migrations (M1) |
| `fuseflow-contracts` | library | Shared protobuf contracts, DTOs, and internal gRPC messages |
| `fuseflow-history` | service | Owns history shards and workflow state machines (M2) |
| `fuseflow-matching` | service | Owns task queue partitions and dispatch (M3) |
| `fuseflow-api` | service | REST and gRPC API for clients, workers, and dashboard (M2) |
| `fuseflow-internal-worker` | service | Runs system workflows in `fuseflow-system` (M5) |
| `fuseflow-example` | example | Order workflow and worker for local end-to-end runs |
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
- Dashboard: `npm ci`, `npm test`, `npm run build`. Use `npm run dev` for port 5173 with `/v1` proxied to `http://localhost:8080`.
