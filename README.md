# CI/CD Pipeline Engine

GitHub Actions-like CI/CD executor written in Go. Pipelines are defined in YAML, parsed into a dependency graph, scheduled with parallel execution where dependencies allow it, executed in isolated Docker containers, and streamed to a React dashboard in real time.

## What This Project Builds

This project implements a small CI/CD platform with these major parts:

1. A Go HTTP API for creating pipelines, triggering runs, listing run history, cancelling runs, and reading logs.
2. A YAML pipeline parser that converts jobs and steps into strongly typed Go structs.
3. A DAG scheduler that resolves `depends_on` relationships, detects cycles, and runs independent steps in parallel.
4. A step executor that can run either local shell commands for development or Docker containers for production-style execution.
5. PostgreSQL storage for pipelines, runs, step status, and persisted logs.
6. Redis buffering for replayable live logs.
7. A WebSocket log stream for real-time browser updates.
8. A React + TypeScript dashboard with pipeline creation, run triggering, DAG visualization, run timeline, log filtering, and ANSI log rendering.

## Tech Stack

- Go 1.25 for the API server, runner, DAG scheduler, and executor interfaces
- Docker SDK for isolated step execution
- PostgreSQL 16 for durable pipeline, run, step, and log storage
- Redis 7 for active run log buffers and replay
- Chi router for HTTP API routing
- Gorilla WebSocket for live log streaming
- React 18 + TypeScript for the dashboard
- React Flow for DAG visualization
- Vite for frontend development and production builds

## Project Layout

```text
cicd-engine/
├── cmd/
│   └── server/main.go
├── internal/
│   ├── api/
│   │   ├── handlers/
│   │   └── router.go
│   ├── db/
│   │   ├── migrations/
│   │   ├── memory.go
│   │   ├── models.go
│   │   ├── postgres.go
│   │   └── store.go
│   ├── docker/
│   │   └── client.go
│   ├── logs/
│   │   ├── redis_buffer.go
│   │   └── streamer.go
│   ├── pipeline/
│   │   ├── parser.go
│   │   └── parser_test.go
│   └── runner/
│       ├── dag.go
│       ├── dag_test.go
│       ├── executor.go
│       └── runner.go
├── frontend/
│   ├── src/
│   │   ├── components/
│   │   ├── App.tsx
│   │   ├── api.ts
│   │   ├── main.tsx
│   │   └── styles.css
│   ├── package.json
│   └── vite.config.ts
├── examples/
│   └── sample-pipeline.yaml
├── docker/
│   └── docker-compose.yml
├── Dockerfile
└── README.md
```

## Architecture Diagrams

### System Architecture

```mermaid
flowchart TB
  subgraph client["Client Layer"]
    user["User / Developer"]
    dashboard["React Dashboard<br/>Pipeline editor, DAG view, run timeline, log viewer"]
  end

  subgraph apiLayer["API Layer"]
    api["Go API Server<br/>Chi router"]
    handlers["HTTP Handlers<br/>pipelines, runs, logs, cancel"]
    ws["WebSocket Endpoint<br/>/ws/runs/:run_id/logs"]
  end

  subgraph pipelineLayer["Pipeline Definition Layer"]
    parser["YAML Parser<br/>gopkg.in/yaml.v3"]
    validator["Definition Validator<br/>required fields, dependency references"]
    dag["DAG Builder<br/>topological sort, cycle detection"]
  end

  subgraph runLayer["Run Orchestration Layer"]
    queue["Run Queue<br/>queue size and run semaphore"]
    runner["Pipeline Runner<br/>run lifecycle manager"]
    scheduler["Step Scheduler<br/>parallel ready-step execution"]
    cancel["Cancel Controller<br/>context cancellation"]
  end

  subgraph executionLayer["Execution Layer"]
    executor{"Executor Interface"}
    dockerExec["Docker Executor<br/>container per step"]
    shellExec["Shell Executor<br/>local dev mode"]
    dockerEngine["Docker Engine<br/>pull image, start container, stream logs"]
    workspace["Job Workspace<br/>shared by steps in same job"]
  end

  subgraph dataLayer["Data Layer"]
    store["Store Interface"]
    postgres["PostgreSQL<br/>pipelines, runs, step status, final logs"]
    redis["Redis<br/>active log replay buffer"]
    memory["Memory Store / Buffer<br/>local development fallback"]
  end

  subgraph logLayer["Real-Time Log Layer"]
    loghub["In-process Log Hub<br/>publish / subscribe"]
    replay["Replay Buffer<br/>run and step log history"]
  end

  user --> dashboard
  dashboard -- "REST API" --> api
  dashboard -- "WebSocket subscribe" --> ws

  api --> handlers
  handlers --> parser
  parser --> validator
  validator --> dag
  handlers --> queue
  queue --> runner
  runner --> scheduler
  scheduler --> dag
  runner --> cancel
  scheduler --> executor

  executor --> dockerExec
  executor --> shellExec
  dockerExec --> dockerEngine
  dockerEngine --> workspace
  shellExec --> workspace

  handlers --> store
  runner --> store
  store --> postgres
  store --> memory

  dockerEngine -- "stdout / stderr" --> loghub
  shellExec -- "stdout / stderr" --> loghub
  loghub --> replay
  replay --> redis
  replay --> memory
  loghub --> postgres
  loghub --> ws
  ws -- "live log events" --> dashboard
```

### Pipeline Run Sequence

```mermaid
sequenceDiagram
  autonumber
  actor User
  participant UI as React Dashboard
  participant API as Go API Server
  participant Parser as YAML Parser
  participant Store as Storage Layer
  participant Queue as Run Queue
  participant Runner as Pipeline Runner
  participant DAG as DAG Scheduler
  participant Exec as Step Executor
  participant Logs as Log Hub
  participant Redis as Log Buffer
  participant WS as WebSocket

  User->>UI: Paste or edit pipeline YAML
  UI->>API: POST /api/pipelines
  API->>Parser: Parse YAML definition
  Parser->>Parser: Validate jobs, steps, images, commands
  Parser->>DAG: Resolve dependency references
  DAG-->>Parser: Valid graph or cycle error
  API->>Store: Save pipeline source and parsed definition
  Store-->>API: Pipeline created
  API-->>UI: 201 Created

  User->>UI: Click Run
  UI->>API: POST /api/pipelines/:id/run
  API->>Store: Create run and step records
  API->>Queue: Enqueue run
  Queue-->>API: Queue position
  API-->>UI: 202 Accepted

  Queue->>Runner: Start run when slot is available
  Runner->>DAG: Build execution graph
  DAG-->>Runner: Ready steps
  Runner->>Exec: Execute ready step
  Exec->>Logs: Publish stdout / stderr lines
  Logs->>Redis: Append replay event
  Logs->>Store: Persist final log line
  Logs->>WS: Publish live event
  WS-->>UI: Stream live log line
  Exec-->>Runner: Exit code
  Runner->>Store: Update step status
  Runner->>DAG: Release downstream steps
  Runner->>Store: Update final run status
  UI->>API: GET /api/runs/:id
  API-->>UI: Latest run and step state
```

### Data And Log Flow

```mermaid
flowchart LR
  yaml["Pipeline YAML"] --> parser["Parser"]
  parser --> definition["Parsed Definition"]
  definition --> pipelineTable["pipelines table"]
  definition --> flatten["Flatten Jobs to Step Nodes"]
  flatten --> dag["DAG"]
  dag --> runRecord["runs table"]
  dag --> stepRecords["step_runs table"]

  stepRecords --> scheduler["Scheduler"]
  scheduler --> executor["Executor"]
  executor --> stdout["stdout / stderr / pull progress"]
  stdout --> event["Log Event<br/>run_id, step_id, stream, line, timestamp"]

  event --> redisRun["Redis run log list"]
  event --> redisStep["Redis step log list"]
  event --> postgresLogs["step_logs table"]
  event --> websocket["WebSocket clients"]

  websocket --> logViewer["Dashboard Log Viewer"]
  runRecord --> runDetail["Dashboard Run Detail"]
  stepRecords --> timeline["Dashboard Timeline"]
  dag --> graph["Dashboard DAG Graph"]
```

### Deployment Architecture

```mermaid
flowchart TB
  subgraph host["Developer Machine / Server"]
    browser["Browser<br/>localhost:5173"]

    subgraph compose["Docker Compose Network"]
      frontend["frontend container<br/>Nginx static assets"]
      apiContainer["api container<br/>Go server on :8080"]
      postgresContainer["postgres container<br/>PostgreSQL 16"]
      redisContainer["redis container<br/>Redis 7"]
    end

    dockerSock["/var/run/docker.sock"]
    stepContainerA["step container<br/>build.checkout"]
    stepContainerB["step container<br/>lint.lint"]
    workspaceVolume["runner-workspaces volume"]
  end

  browser --> frontend
  frontend --> apiContainer
  apiContainer --> postgresContainer
  apiContainer --> redisContainer
  apiContainer --> dockerSock
  dockerSock --> stepContainerA
  dockerSock --> stepContainerB
  stepContainerA --> workspaceVolume
  stepContainerB --> workspaceVolume
```

### Component Responsibilities

| Component | Main files | Responsibility |
| --- | --- | --- |
| API server | `cmd/server/main.go`, `internal/api/router.go`, `internal/api/handlers/handlers.go` | Starts HTTP server, wires store, runner, log hub, and routes |
| Pipeline parser | `internal/pipeline/parser.go` | Parses YAML, validates definitions, creates stable step IDs, resolves dependencies |
| DAG scheduler | `internal/runner/dag.go` | Builds graph, runs topological sort, detects cycles, prepares execution order |
| Runner | `internal/runner/runner.go` | Manages run queue, concurrency limits, cancellation, step state transitions |
| Step executor | `internal/runner/executor.go`, `internal/docker/client.go` | Runs steps through shell or Docker, captures stdout/stderr, returns exit code |
| Log system | `internal/logs/streamer.go`, `internal/logs/redis_buffer.go` | Buffers logs, publishes live events, serves WebSocket clients |
| Store layer | `internal/db/store.go`, `internal/db/memory.go`, `internal/db/postgres.go` | Persists pipelines, runs, step status, and logs |
| Dashboard | `frontend/src/App.tsx`, `frontend/src/components/*` | Creates pipelines, triggers runs, renders DAG, timeline, and live logs |

### Architecture Flow

1. The user creates or edits a YAML pipeline in the React dashboard.
2. The dashboard sends the YAML to the Go API with `POST /api/pipelines`.
3. The API passes the YAML into the parser.
4. The parser validates required fields such as pipeline name, jobs, steps, images, and run commands.
5. The parser generates stable step IDs when a YAML step does not provide `id`.
6. The parser resolves `depends_on` entries into full step IDs such as `build.checkout`.
7. The DAG builder creates adjacency lists and in-degree counters.
8. The DAG builder runs topological validation and rejects dependency cycles.
9. The store saves the pipeline source YAML and parsed definition.
10. The user triggers a run with `POST /api/pipelines/:id/run`.
11. The API creates a run record and one step record for every flattened step.
12. The run is placed in the queue.
13. The runner starts the run when a global run slot is available.
14. The scheduler launches ready steps up to `MAX_STEPS_PER_RUN`.
15. Each step executes through the configured executor.
16. The Docker executor creates one isolated container per step and mounts the job workspace.
17. The shell executor runs the same command locally for development.
18. stdout and stderr are converted into structured log events.
19. Log events are buffered for replay, persisted for history, and published to WebSocket subscribers.
20. The dashboard receives live log events and updates the DAG, timeline, and log viewer.

## Prerequisites

Install these tools before running the project:

1. Go 1.25 or newer.
2. Node.js 20 or newer.
3. npm 10 or newer.
4. Docker Desktop or a Docker Engine installation.
5. Docker Compose v2.

Check your versions:

```bash
go version
node --version
npm --version
docker --version
docker compose version
```

## Setup Option 1: Full Stack With Docker Compose

Use this path when you want PostgreSQL, Redis, the API server, the frontend, and Docker-backed step execution.

### Step 1: Enter the project directory

```bash
cd cicd-engine
```

This makes all later commands run from the project root.

### Step 2: Start the full stack

```bash
docker compose -f docker/docker-compose.yml up --build
```

This starts:

- `postgres` on port `5432`
- `redis` on port `6379`
- `api` on port `8080`
- `frontend` on port `5173`

The API container mounts `/var/run/docker.sock` so the runner can create sibling Docker containers for pipeline steps.

### Step 3: Open the dashboard

Open:

```text
http://localhost:5173
```

The dashboard loads a sample YAML pipeline in the editor.

### Step 4: Create a pipeline

In the dashboard:

1. Review the YAML in the editor.
2. Click the upload/create icon in the Pipelines panel.
3. The API parses the YAML, validates step dependencies, stores the pipeline in PostgreSQL, and returns the created pipeline.

### Step 5: Trigger a run

In the dashboard:

1. Select the created pipeline.
2. Click `Run`.
3. The API creates a run, stores all step records, puts the run in the internal queue, and returns the queued run.

### Step 6: Watch execution

The run detail page shows:

- The DAG graph for step dependencies
- A step timeline with status and exit code
- A live log console
- Step filters and text search

Independent steps run in parallel when dependency rules allow it.

### Step 7: Stop the stack

Press `Ctrl+C` in the Compose terminal, then optionally remove containers and volumes:

```bash
docker compose -f docker/docker-compose.yml down
```

To remove the database and Redis volumes too:

```bash
docker compose -f docker/docker-compose.yml down -v
```

## Setup Option 2: Local Development With Shell Executor

Use this path when you want fast local development without running pipeline steps in Docker containers. This mode uses an in-memory store and shell execution.

### Step 1: Enter the project directory

```bash
cd cicd-engine
```

### Step 2: Install frontend dependencies

```bash
cd frontend
npm install
cd ..
```

This installs React, Vite, React Flow, TypeScript, and related frontend dependencies.

### Step 3: Start the API server

```bash
EXECUTOR=shell PORT=8080 go run ./cmd/server
```

In this mode:

- `POSTGRES_DSN` is not set, so the API uses the in-memory store.
- `REDIS_ADDR` is not set, so the API uses the in-memory log buffer.
- `EXECUTOR=shell` runs step commands through `/bin/sh -lc`.

This mode is useful for testing parser, scheduler, API, WebSocket, and UI behavior quickly.

### Step 4: Start the frontend

Open a second terminal:

```bash
cd cicd-engine/frontend
npm run dev -- --port 5173
```

The Vite dev server proxies `/api` and `/ws` requests to `http://localhost:8080`.

### Step 5: Open the app

Open:

```text
http://localhost:5173
```

Create the sample pipeline and trigger a run from the dashboard.

## Setup Option 3: Local API With PostgreSQL And Redis

Use this path when you want the API running locally, but durable state in local PostgreSQL and Redis.

### Step 1: Start PostgreSQL and Redis

```bash
docker compose -f docker/docker-compose.yml up postgres redis
```

This starts only the database and cache services.

### Step 2: Export API environment variables

```bash
export PORT=8080
export POSTGRES_DSN='postgres://cicd:cicd@localhost:5432/cicd?sslmode=disable'
export REDIS_ADDR='localhost:6379'
export EXECUTOR=shell
```

Use `EXECUTOR=docker` if Docker Engine is available and you want containerized step execution from the local API process.

### Step 3: Run the API

```bash
go run ./cmd/server
```

On startup, the API applies embedded SQL migrations from `internal/db/migrations`.

### Step 4: Run the frontend

```bash
cd frontend
npm run dev -- --port 5173
```

## Environment Variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `PORT` | `8080` | API server port |
| `POSTGRES_DSN` | empty | Enables PostgreSQL store when set |
| `REDIS_ADDR` | empty | Enables Redis log buffer when set |
| `EXECUTOR` | `docker` | Use `docker` or `shell` step execution |
| `MAX_RUNS` | `10` | Maximum concurrent pipeline runs |
| `MAX_STEPS_PER_RUN` | `5` | Maximum concurrent steps inside one run |
| `RUN_QUEUE_SIZE` | `50` | Maximum queued runs before returning `429` |
| `WORKSPACE_ROOT` | `/tmp/cicd-engine-workspaces` | Root directory for per-run job workspaces |

Example `.env` values are available in `.env.example`.

## Pipeline YAML DSL

Example:

```yaml
name: build-and-test
triggers:
  - push
env:
  GO_VERSION: "1.22"
jobs:
  build:
    runs-on: ubuntu-22.04
    steps:
      - name: Checkout
        image: alpine:3.20
        run: echo "checkout workspace"
      - name: Build
        image: golang:1.22
        run: go build ./...
        depends_on: [checkout]
      - name: Test
        image: golang:1.22
        run: go test ./...
        depends_on: [build]
  lint:
    steps:
      - name: Lint
        image: alpine:3.20
        run: echo "lint"
        depends_on: []
```

Field details:

- `name`: Required pipeline name.
- `triggers`: Optional list of logical trigger names such as `push` or `manual`.
- `env`: Optional pipeline-level environment variables inherited by all steps.
- `jobs`: Required map of job IDs to job definitions.
- `runs-on`: Optional metadata field for the target runner image or OS.
- `steps`: Required list of executable steps in a job.
- `id`: Optional stable step ID. If omitted, the parser slugifies `name`.
- `name`: Human-readable step name.
- `image`: Required Docker image for Docker execution.
- `run`: Required shell command.
- `depends_on`: Optional list of dependencies.
- `timeout`: Optional Go duration string such as `10m` or `1h`.

Dependency reference rules:

- Same-job dependency: `depends_on: [checkout]`
- Cross-job dependency: `depends_on: [build.checkout]`
- Generated full step ID format: `{job_id}.{step_id}`

## Execution Flow In Detail

### Step 1: Create pipeline

The client sends YAML to:

```http
POST /api/pipelines
```

The server:

1. Reads raw YAML or the JSON field `{ "yaml": "..." }`.
2. Parses YAML with `gopkg.in/yaml.v3`.
3. Validates required fields.
4. Generates step IDs when `id` is omitted.
5. Resolves dependencies.
6. Rejects unknown dependencies.
7. Stores the pipeline.

### Step 2: Trigger run

The client calls:

```http
POST /api/pipelines/{pipeline_id}/run
```

The server:

1. Loads the pipeline.
2. Flattens jobs into step nodes.
3. Creates a run record.
4. Creates one step record per step.
5. Adds the run to the queue.
6. Returns the queue position.

If the queue is full, the server returns `429`.

### Step 3: Build DAG

The runner:

1. Builds a map of step ID to step node.
2. Builds adjacency lists from dependency edges.
3. Builds in-degree counters.
4. Runs topological validation.
5. Returns an error if a cycle exists.

### Step 4: Schedule steps

The scheduler:

1. Marks zero in-degree steps as ready.
2. Launches ready steps until `MAX_STEPS_PER_RUN` is reached.
3. Waits for step completion.
4. On success, decrements child in-degree counters.
5. Enqueues children whose in-degree reaches zero.
6. On failure, cancels downstream pending steps.
7. Marks the run `success`, `failed`, or `cancelled`.

### Step 5: Execute step

With the Docker executor, each step:

1. Pulls the image when needed.
2. Creates a container.
3. Mounts a job-scoped workspace at `/workspace`.
4. Applies CPU and memory limits.
5. Starts the container.
6. Streams stdout and stderr.
7. Waits for exit status.
8. Records exit code.
9. Removes the container.

With the shell executor, each step:

1. Creates the workspace directory.
2. Runs `/bin/sh -lc "{command}"`.
3. Streams stdout and stderr.
4. Records exit code.

### Step 6: Stream logs

For each log line, the runner:

1. Creates a structured log event.
2. Appends it to Redis or memory buffer.
3. Persists it to PostgreSQL or memory store.
4. Publishes it through the WebSocket hub.
5. Sends it to connected dashboard clients.

## DAG Scheduling

The parser flattens jobs into nodes named `{job_id}.{step_id}`. The scheduler builds adjacency lists and in-degree counters, then uses Kahn's algorithm.

```mermaid
flowchart LR
  checkout["build.checkout"] --> build["build.build"]
  build --> test["build.test"]
  lint["lint.lint"]
```

Detailed algorithm:

1. Count incoming edges for every step.
2. Put all zero in-degree steps into the ready queue.
3. Pop ready steps in deterministic order.
4. Execute ready steps in parallel up to the configured per-run step limit.
5. When a step succeeds, remove its outgoing edges.
6. Any child with no remaining dependencies becomes ready.
7. If visited node count is lower than total node count, the graph contains a cycle.

Complexity:

- Time: `O(V + E)`
- Space: `O(V + E)`

Where:

- `V` is the number of steps.
- `E` is the number of dependency edges.

## Docker Isolation

Each Docker-backed step runs in its own container.

Isolation behavior:

1. The step command runs inside the requested Docker image.
2. The job workspace is mounted into the container at `/workspace`.
3. Steps in the same job share the same workspace.
4. Steps in different jobs get different workspace directories.
5. The container has a memory limit of `512 MB`.
6. The container has a CPU limit of `0.5` cores.
7. The default timeout is `30 minutes`.
8. Timeout or cancellation kills the container.
9. Cleanup removes the container after completion.

Why this matters:

- Pipeline commands are arbitrary user code.
- Containers keep build tools and dependencies out of the API process.
- Resource limits reduce blast radius.
- Workspace mounts make file sharing explicit.
- Forced cleanup prevents stale containers from accumulating.

## HTTP API Reference

### Create pipeline

```http
POST /api/pipelines
Content-Type: application/x-yaml
```

```bash
curl -X POST http://localhost:8080/api/pipelines \
  -H 'Content-Type: application/x-yaml' \
  --data-binary @examples/sample-pipeline.yaml
```

JSON body is also supported:

```bash
curl -X POST http://localhost:8080/api/pipelines \
  -H 'Content-Type: application/json' \
  -d '{"yaml":"name: demo\njobs:\n  build:\n    steps:\n      - name: Echo\n        image: alpine:3.20\n        run: echo ok\n"}'
```

### List pipelines

```bash
curl http://localhost:8080/api/pipelines
```

### Trigger a run

```bash
curl -X POST http://localhost:8080/api/pipelines/{pipeline_id}/run \
  -H 'Content-Type: application/json' \
  -d '{"trigger":"manual","env":{"REPO_URL":"https://github.com/example/repo"}}'
```

### List runs

```bash
curl http://localhost:8080/api/runs
```

### Get run details

```bash
curl http://localhost:8080/api/runs/{run_id}
```

### Cancel a run

```bash
curl -X DELETE http://localhost:8080/api/runs/{run_id}
```

### Read persisted step logs

Use the full step ID, for example `build.checkout`:

```bash
curl http://localhost:8080/api/runs/{run_id}/steps/build.checkout/logs
```

### Stream live run logs

The dashboard uses:

```text
ws://localhost:8080/ws/runs/{run_id}/logs
```

## Dashboard Walkthrough

### Step 1: Create pipeline

1. Open `http://localhost:5173`.
2. Paste or edit YAML in the left editor.
3. Click the upload/create icon.
4. The pipeline appears in the pipeline list.

### Step 2: Run pipeline

1. Select a pipeline.
2. Click `Run`.
3. The latest run appears in the run history.

### Step 3: Inspect DAG

The DAG panel shows:

- Step name
- Docker image
- Dependency edges
- Current status color

### Step 4: Inspect timeline

The timeline lists:

- Step name
- Job ID
- Image
- Exit code or current status

### Step 5: Inspect logs

The log console supports:

- Auto-scrolling
- All-step view
- Step-specific filtering
- Text filtering
- ANSI color rendering

## Database Schema

The PostgreSQL schema is created by `internal/db/migrations/001_init.sql`.

Tables:

- `pipelines`: stores YAML source and parsed definition JSON.
- `runs`: stores pipeline run status, trigger, timing, and environment overrides.
- `step_runs`: stores each step status, image, command, dependencies, timing, and exit code.
- `step_logs`: stores persisted stdout, stderr, and pull logs.

## Redis Log Buffer

Redis stores active log replay buffers:

- `logs:run:{run_id}` stores all events for a run.
- `logs:step:{run_id}:{step_id}` stores events for one step.

When a browser connects to the WebSocket endpoint, the server first replays buffered run logs, then streams new events live.

## GitHub Actions Comparison

| Area | This engine | GitHub Actions |
| --- | --- | --- |
| Pipeline definition | YAML jobs and steps | YAML workflows, jobs, steps, actions |
| Scheduling | Local DAG scheduler with Kahn's algorithm | Hosted orchestration across runners |
| Execution | Docker containers on the runner host | GitHub-hosted or self-hosted runners |
| Logs | Docker logs -> Redis -> WebSocket/Postgres | Hosted log aggregation and web UI |
| Storage | PostgreSQL schema included in repo | GitHub-managed workflow metadata |
| Scale controls | Run queue plus per-run step semaphore | Organization/repo concurrency policies |

## Testing And Verification

### Run backend tests

```bash
go test ./...
```

This runs:

- YAML parser tests
- dependency resolution tests
- DAG topological ordering tests
- cycle detection tests

### Build frontend

```bash
cd frontend
npm run build
```

This runs TypeScript checking and creates a production Vite build.

### Manual smoke test

1. Start API:

```bash
EXECUTOR=shell PORT=8080 go run ./cmd/server
```

2. Start frontend:

```bash
cd frontend
npm run dev -- --port 5173
```

3. Open `http://localhost:5173`.
4. Create the sample pipeline.
5. Trigger a run.
6. Confirm all sample steps finish with `exit 0`.
7. Confirm logs appear in the log viewer.

## Performance Targets

- DAG scheduling: `O(V + E)` topological resolution.
- Max concurrent pipeline runs: `MAX_RUNS`, default `10`.
- Max concurrent steps per run: `MAX_STEPS_PER_RUN`, default `5`.
- Queue overflow: API returns `429`.
- Active log replay: Redis or memory buffer.
- Durable logs: PostgreSQL or memory store.

## Troubleshooting

### API cannot connect to Docker

Check Docker is running:

```bash
docker ps
```

If you are using Compose, confirm the API service has the Docker socket mounted:

```yaml
volumes:
  - /var/run/docker.sock:/var/run/docker.sock
```

For local development without Docker, run:

```bash
EXECUTOR=shell go run ./cmd/server
```

### Frontend cannot reach API

Confirm the API is healthy:

```bash
curl -i http://localhost:8080/healthz
```

Expected response:

```text
HTTP/1.1 204 No Content
```

### WebSocket logs do not appear

Check:

1. The run was actually triggered.
2. The API is still running.
3. The frontend is connecting to the same API port.
4. The step command prints output.
5. Browser dev tools do not show WebSocket connection errors.

### Pipeline fails with unknown dependency

Use either a same-job step ID:

```yaml
depends_on: [checkout]
```

Or a fully qualified step ID:

```yaml
depends_on: [build.checkout]
```

### Pipeline fails with cycle error

A cycle means two or more steps depend on each other in a loop. Example:

```yaml
- name: A
  depends_on: [b]
- name: B
  depends_on: [a]
```

Break the loop by making one step independent or by reversing the dependency direction.

### Port already in use

Use another port:

```bash
PORT=8081 go run ./cmd/server
```

```bash
cd frontend
npm run dev -- --port 5174
```

If the frontend API is not on `8080`, set:

```bash
VITE_API_BASE=http://localhost:8081 npm run dev -- --port 5174
```

## Demo GIF

To record a demo:

1. Start the full stack:

```bash
docker compose -f docker/docker-compose.yml up --build
```

2. Open `http://localhost:5173`.
3. Create `examples/sample-pipeline.yaml`.
4. Trigger a run.
5. Capture the DAG view while `build.checkout` and `lint.lint` run independently.
6. Capture the log viewer updating in real time.

Suggested recording focus:

- Pipeline creation
- Run trigger
- DAG status changes
- Real-time logs
- Final successful run
