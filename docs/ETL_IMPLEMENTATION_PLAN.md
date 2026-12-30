# ETL Scheduler — Implementation Plan

Module: **ETL Scheduler**, a sidebar module inside the existing CX application (not a separate app).
Approach: script-first custom ETL engine on Node.js, Docker and BullMQ, similar in spirit to AWS Lambda / Cloud Functions plus a bucket store, built from open-source parts and run on premises.

**Status: Phase 6 agent dispatch, execution and administration are implemented. Phase 6.1 development verification and production sign-off remain open.**

| Phase | Scope | Status |
|---|---|---|
| 1 | Foundation: module skeleton, sidebar, Overview, Script Workspace editor preview, metadata schema, health API | **Done** |
| 2 | Projects, Database Connections, Runtime Environments, scripts (save, versions, upload, validation, dependencies, test run in Docker with live logs, publish) | **Done** |
| 2.1 | Native execution modes next to Docker: host Python, Python venv, host Node.js (off by default, administrator-approved), direct SQL | **Done** |
| 3 | ETL Jobs, Schedules & Triggers (manual, cron) on BullMQ running published versions, Execution History page, retries, concurrency / overlap control, restart recovery | **Done** |
| 4 | Object Storage (SeaweedFS / S3), file triggers, CSV and Excel processing | **Done** |
| 5 | Workflow orchestration, database transformations, compatibility checks, schema creation and run monitoring | Implemented |
| 6 | On-premises agents, ET and MOI integration, retention and production hardening | Implemented agent path; verification and project parity pending |

---

## 1. Existing CX application (analysed for Phase 1)

| Area | What exists | How ETL uses it |
|---|---|---|
| Frontend | React 18 + Vite 8 + TypeScript, Ant Design 5, Tailwind, Redux Toolkit, Apollo Client, React Router (`client/src`) | ETL pages are ordinary CX pages under `client/src/pages/etl-scheduler` |
| Sidebar | `client/src/core/data/json/sidebar-menu.tsx`: sections with items, Tabler icons, `permission` per item | New section **ETL Scheduler** with 12 items, between Analytics and Administration |
| Routing | `client/src/feature-module/router/all_routes.tsx` (paths) and `router.link.tsx` (elements + permission per route) | 13 routes under `/etl-scheduler/*` |
| Authentication | JWT bearer token (`JWT_SECRET`), `server/src/utils/auth-context.ts` loads the user and the role's permission list | Same; nothing new |
| Permissions | Comma-separated permission keys on `roles.permissions`; GraphQL `@auth(requires: [...])` directive; client `permissionSchema` + `permissionGroups` (Roles & Permissions screen). Super-admin roles are **not** exempt, so new permissions must be granted | `viewEtlScheduler`, `manageEtlScheduler`; a migration grants both to super-admin roles |
| Backend | Node 22, Express 5, Apollo Server 4 (`/graphql`), graphql-ws subscriptions on `/subscriptions` (`ws`), Sequelize, file uploads (`graphql-upload`, `multer`) | ETL schema/resolver registered in `server/src/schema/index.ts` and `server/src/resolvers/index.ts`; live logs will use the existing subscription server |
| Metadata DB | Primary CX DB through Sequelize (`DATABASE_*`, currently MSSQL `coj_ivr`); migrations in `server/migrations/migrations`, **applied automatically when the server starts** (`runMigrations` in `server.ts`) | `etl_*` tables in the same DB, via migrations |
| DB drivers already installed | `mssql`/`tedious`, `pg`/`pg-cursor`, `mysql2`, `mongodb`, `@opensearch-project/opensearch` | Reused by connection tests and built-in DB tasks (Phase 2/5) |
| Redis | Host Redis on `127.0.0.1:6379`; Superset's Redis container on `127.0.0.1:6380`. `superset/docker-compose.yml` reserves **DB 0 for the CX ETL scheduler**, DB 1–4 for Superset. The server has no Redis client library; BI Studio tests Redis with a raw RESP ping | BullMQ on DB 0 (Phase 3). Phase 1 health check uses a raw RESP ping (no new dependency) |
| Docker | Docker 28.5.1, Linux engine (Docker Desktop). Running: `cx-superset-superset` (8088), `superset_cache` redis:7 (6380), `superset_db` postgres:16 (5435). Compose file: `superset/docker-compose.yml` | Script containers (Phase 2). The CX server calls Docker; browsers never do |
| Runtimes on the host | Python 3.13.5, Node 22.17.1 | Not used for scripts: scripts run in container images (`python:3.12-slim`, `node:22-alpine` by default, configurable) |
| Analytics (BI Studio) reusable parts | `studio-shell.tsx` page frame, folder cards and styles (`dashboard-reports/reports.css`, `folder-form.tsx` colours), `metadata-connection.tsx` connection forms, `sql-lab.tsx` (plain `Input.TextArea`, no code editor), `CommonBreadcrumb` | Folder-card layout for Projects (Phase 2), same breadcrumb/shell pattern now, connection-form patterns (Phase 2) |
| Code editor | None installed | Monaco added (Phase 1), bundled locally (no CDN) |
| Existing ET scripts | e.g. `D:\Downloads\ET Reports\AACC\AACC.py`: settings from environment (`python-dotenv`, `os.getenv`), input / processed / error folders, `psycopg2`, `pandas`, `tenacity` | The script contract below passes settings as environment variables and mounts folders, so such scripts run with little or no change |

---

## 2. Target architecture

```
Browser (CX client)                       CX server (existing Node process)
 ETL Scheduler pages ─ GraphQL /graphql ─► schema/etl + resolvers/etl ─► src/etl/* services
 Monaco editor        ─ WS /subscriptions ◄─ live execution logs (test runs and job runs; job-run events arrive over Redis pub/sub)
                                              │
                ┌─────────────────────────────┼───────────────────────────────┐
                ▼                             ▼                               ▼
        Metadata DB (etl_* tables)    Redis DB 0 (BullMQ queues)      Object storage (SeaweedFS S3 API)
                                              │
                                              ▼
                               ETL worker (BullMQ Worker inside the CX server and/or `npm run etl:worker` processes)
                                              │  Docker Engine API (server side only)
                                              ▼
                          Script container: python / node runtime image, one per execution
                          - user 65534, all capabilities dropped, CPU / memory / PID / time limits
                          - files copied in through the Engine API (no host mounts);
                            /work/input, /work/output (synced with storage from Phase 4)
                          - connections and parameters as environment variables
                          - stdout / stderr streamed to etl_execution_logs and WebSocket
```

### Security rules (apply to every phase)

* The Docker socket / Engine API is used **only by the CX server or an execution agent**. No endpoint accepts a Docker command, image name or shell string from the browser; users pick a registered runtime.
* No unrestricted shell: scripts run only inside their container, with `--network` limited to what the job needs, no privileged mode, no host mounts other than the job's work folder, `--cap-drop ALL`, `--security-opt no-new-privileges`, memory / CPU / PID limits and a hard timeout.
* Credentials are never hard-coded and never stored in plain text: connection secrets are encrypted with a server key from the environment, decrypted only when a container starts, and masked in logs.
* Building / installing packages runs in a separate build step that produces a runtime image; packages are pinned (`requirements.txt`, `package.json`).
* `manageEtlScheduler` is required for anything that writes, runs or deploys; `viewEtlScheduler` is read-only.
* Project-level access (Phase 3): a project can be limited to selected roles; its scripts, connections, jobs, schedules, executions, logs and live-log subscriptions are then hidden from / refused to other roles (super-admin roles always have access).
* Scheduled and manual job runs re-check on every attempt that the version is published and valid, native versions are approved and native execution is enabled.

### Script contract (implemented in Phase 2)

| Item | Value |
|---|---|
| Entry point | `main.py` (Python), `index.js` (Node.js), `script.sql` (SQL, run by the CX server on the chosen connection) |
| Working folder | `/work` (owned by the script user); `ETL_INPUT_DIR=/work/input`, `ETL_OUTPUT_DIR=/work/output` (empty until storage arrives in Phase 4) |
| Run information | `ETL_PARAMS` (JSON object), `ETL_RUN_ID`, `ETL_EXECUTION_ID`, `ETL_TRIGGER` (`test` now), `ETL_SCRIPT_NAME`, `ETL_SCRIPT_VERSION` |
| Connections | per alias: `ETL_CONN_<ALIAS>_ENGINE`, `_HOST`, `_PORT`, `_DATABASE`, `_USER`, `_PASSWORD`, `_URI`. `localhost` becomes `host.docker.internal` inside the container |
| Own variables | any upper-case name not starting with `ETL_`; secret ones are encrypted at rest |
| Packages | Python: `requirements.txt`; Node.js: `package.json` (`dependencies` only, no `scripts`). Every entry must be approved in the script's runtime; they are already installed in the runtime image |
| Logs | stdout / stderr, captured line by line, secrets replaced with `***` |
| Result | exit code 0 = success; non-zero = failed; timeout, cancel and out-of-memory are reported separately |
| SQL placeholders | `{{name}}` from the run parameters, sent as bound parameters (`$1` / `@p1` / `?`), never concatenated. `window_start` / `window_end` default to today |
| SQL test runs | run in a transaction that is **rolled back** unless "Commit changes" is switched on |

Project-specific logic (MOI, AACC, Call Reason …) lives in scripts and job configuration, not in the engine.

---

## 3. Metadata schema (created in Phase 1)

Migration `server/migrations/migrations/20261216000001-create-etl-scheduler-metadata.js`, models `server/src/models/etl/etl-models.ts`.
Portable across MSSQL / PostgreSQL / MySQL (Sequelize types, JSON stored as text). Foreign keys have no cascades; the application deletes child rows.

| Table | Purpose | Main columns |
|---|---|---|
| `etl_projects` | Folders for everything else | name (unique), description, color |
| `etl_connections` | Database connections | project_id, name, engine, host, port, database_name, username, **secret_enc** (encrypted), options (JSON), last test result |
| `etl_runtimes` | Runtime environments | name, language (python / node / sql), version, image, packages (JSON), limits (JSON), status, is_builtin |
| `etl_scripts` | Scripts | project_id, name (unique per project), language, runtime_id, entrypoint, current_version, deployed_version, status |
| `etl_script_versions` | Immutable versions | script_id + version (unique), source, dependencies, checksum, validation status / message |
| `etl_buckets` | Object storage buckets | project_id, name (unique), quota_mb |
| `etl_agents` | Execution agents | name, token_hash, status, version, capabilities (JSON), last_heartbeat_at |
| `etl_jobs` | Runnable jobs | project_id, name, job_type (script / db_to_db / file), script_id + script_version, agent_id, config (JSON), timeout / retries, status |
| `etl_triggers` | Manual / cron / file triggers | job_id, trigger_type, cron_expression, timezone, config (JSON), enabled, next_run_at |
| `etl_executions` | Runs | job_id, script version, agent_id, trigger_type, status, attempt, queued / started / finished, duration, exit_code, rows read / written, error |
| `etl_execution_logs` | Log lines | execution_id + seq, level, stream (stdout / stderr / system), message |
| `etl_settings` | Module settings | key, value |

Migration `20261216000002-grant-etl-scheduler-permissions.js` adds `viewEtlScheduler` and `manageEtlScheduler` to super-admin roles (other roles: Roles & Permissions screen). Both migrations have a `down`.

Phase 2 migration `20261217000001-etl-phase2-scripts-runtimes.js` (has a `down`):

| Table | Added columns |
|---|---|
| `etl_scripts` | `draft_source`, `draft_dependencies` (working copy), `env_vars` (JSON; secret values encrypted), `connection_refs` (JSON), `sql_connection_id`, `settings` (JSON: timeout, memory, CPUs, network, params, commitSql) |
| `etl_script_versions` | `language`, `runtime_id`, `env_vars`, `connection_refs`, `sql_connection_id`, `settings` (full snapshot), `test_status`, `test_execution_id`, `published_at`, `published_by` |
| `etl_runtimes` | `built_image`, `build_hash`, `build_log`, `built_at` |

It also adds the built-in runtimes `python-3.12` (`python:3.12-slim`) and `node-22` (`node:22-alpine`), 512 MB / 1 CPU / 300 s by default.

Phase 2.1 migration `20261218000001-etl-native-execution.js` (has a `down`):

| Table | Added columns |
|---|---|
| `etl_runtimes` | `mode` (`docker` / `native` / `venv`; existing rows set to `docker`), `executable_path`, `working_directory`, `project_id`, `env_path`, `approved_by`, `approved_at` |
| `etl_scripts` | `source_type` (`editor` / `file`), `source_path` |
| `etl_script_versions` | `source_type`, `source_path`, `native_approved_by`, `native_approved_at` |

It also grants the new permission `approveEtlNative` to super-admin roles.

Phase 3 migration `20261219000001-etl-scheduling.js` (additive, has a `down`):

| Table | Added columns |
|---|---|
| `etl_projects` | `access_role_ids` (comma list of role ids; empty = every ETL user) |
| `etl_jobs` | `runtime_id`, `sql_connection_id`, `overlap_policy` (`skip` / `queue`), `retry_backoff` (`fixed` / `exponential`), `load_strategy` (`read_only` / `upsert` / `delete_insert` / `truncate_load` / `append`). Connections, parameters, memory / CPU, commit flag, target tables and the idempotency confirmation are in `config` (JSON). `status` = `active` / `disabled` |
| `etl_triggers` | `name`, `preset`, `status` (`active` / `paused` / `disabled`), `start_at`, `end_at`, `last_run_at`, `last_execution_id`, `missed_policy` (`run_once` / `skip`), `created_by`, `updated_by`; preset details and the missed-run grace period in `config` |
| `etl_executions` | `trigger_id`, `project_id`, `runtime_id`, `scheduled_at`, `queue_job_id` (**filtered unique index**: one execution per BullMQ job), `worker_id`, `max_attempts`, `rows_inserted`, `rows_updated`, `rows_failed`, `retry_of`, `cancel_requested` |

Indexes `ix_etl_executions_trigger`, `ix_etl_executions_project`, `ix_etl_triggers_job`, `ux_etl_executions_queue_job`. Existing executions get the project of their script.

---

## 4. Folder structure

```
client/src/
  core/data/queries/etl/index.ts            GraphQL documents (queries, mutations, live-log subscription)
  pages/etl-scheduler/
    etl-shell.tsx                           page frame, PhaseTag, helpers
    common.tsx                              status tags, labels, formatting           (Phase 2)
    modules.ts                              module catalog: title, route, status, phase, planned features
    overview.tsx                            Overview (+ job statistics and recent job runs, Phase 3)
    jobs.tsx                                ETL Jobs: list, editor, Run now, enable / disable       (Phase 3)
    triggers.tsx                            Schedules & Triggers: editor with preview, actions       (Phase 3)
    history.tsx                             Execution History: filters, paging, log drawer, retry    (Phase 3)
    placeholder.tsx                         placeholder page for modules not built yet
    projects.tsx                            Projects: folder cards, create / edit / delete, project contents (Phase 2); access roles (Phase 3)
    connections.tsx                         Database Connections                        (Phase 2)
    runtimes.tsx                            Runtime Environments + build log           (Phase 2)
    workspace/
      index.tsx                             Script Workspace, lazy-loaded               (rewritten in Phase 2)
      settings-panel.tsx                    runtime, limits, params, env vars, connection refs (Phase 2)
      versions-panel.tsx                    versions, read-only viewer, test / restore / publish (Phase 2)
      run-console.tsx                       live logs over WebSocket, cancel             (Phase 2)
      monaco-setup.ts                       local Monaco + web workers
      templates.ts                          Python / Node.js / SQL starter scripts
  types/vite-worker.d.ts                    typing for Vite ?worker imports

server/
  src/etl/
    config.ts                               settings from .env
    health.ts                               health checks + overview counts
    util.ts                                 errors, input checks                        (Phase 2)
    crypto.ts                               AES-256-GCM secrets, log masking            (Phase 2)
    projects.ts                             projects                                    (Phase 2)
    connections/drivers.ts                  test / validate / run SQL per engine        (Phase 2)
    connections/service.ts                  connection CRUD, encryption, env injection  (Phase 2)
    docker/sandbox.ts                       Engine API client, sandboxed container run  (Phase 2)
    runtimes.ts                             runtime CRUD, image build + cache, dependency approval (Phase 2)
    scripts.ts                              scripts, validation, versions, publish      (Phase 2)
    executor.ts                             test runs, logs, cancel, recovery; dispatches by execution mode
    native/host.ts                          allow-lists, clean environment, spawn + process-tree kill (Phase 2.1)
    native/environments.ts                  venv / npm preparation and reuse, interpreter checks       (Phase 2.1)
    native/runner.ts                        one native run (editor script or trusted file)            (Phase 2.1)
    native/status.ts                        native status + trusted-file listing for the UI           (Phase 2.1)
    native/host.ts runProcess                 every native process runs under an IPC supervisor        (Phase 3)
    access.ts                               project-level access (roles per project)                  (Phase 3)
    jobs.ts                                 jobs: validation, run specification, Run now               (Phase 3)
    triggers.ts                             schedules: CRUD, pause / resume / disable, DB → Redis sync  (Phase 3)
    schedule.ts                             presets → cron, time zones, next runs, minimum interval     (Phase 3)
    history.ts                              execution search, cancel (any process), retry, statistics  (Phase 3)
    queue/redis.ts                          connections, event / cancel bus, locks, heartbeats          (Phase 3)
    queue/queue.ts                          BullMQ queue "runs", enqueue, job schedulers                (Phase 3)
    queue/worker.ts                         BullMQ worker: policies, locks, retries, recovery           (Phase 3)
    queue/service.ts                        per-process wiring, maintenance loop, shutdown, status      (Phase 3)
  etl-worker.ts                             standalone worker entry (`npm run etl:worker`)              (Phase 3)
    (Phase 4) storage/ (S3 client), files/ (CSV / Excel)
    (Phase 5) workflows/ (orchestration, catalog, database transfers and file steps)
    (Phase 6) agents/
  src/models/etl/etl-models.ts
  src/schema/etl/etl.ts
  src/resolvers/etl/etl.ts
  migrations/migrations/20261216000001-create-etl-scheduler-metadata.js
  migrations/migrations/20261216000002-grant-etl-scheduler-permissions.js
  migrations/migrations/20261217000001-etl-phase2-scripts-runtimes.js   (Phase 2)
  migrations/migrations/20261218000001-etl-native-execution.js          (Phase 2.1)
  (Phase 4) SeaweedFS service in a compose file (next to superset/docker-compose.yml)
  (Phase 6) etl-agent/ (standalone agent package)
```
Runtime Dockerfiles are generated by `runtimes.ts` (no files to keep in sync); the build context contains only the Dockerfile and `requirements.txt` / `package.json`.


---

## 5. Dependencies

| Phase | Package / component | Where | Purpose |
|---|---|---|---|
| 1 (added) | `@monaco-editor/react` 4.7.0, `monaco-editor` 0.52.2 | client | Script editor, bundled locally |
| 2 (added) | `dockerode` ^4.0.12, `tar-stream` ^3.3.0; dev: `@types/dockerode`, `@types/tar-stream` | server | Docker Engine API without a shell; files into containers / build contexts |
| 2 (pulled) | `python:3.12-slim`, `node:22-alpine` (+ `python:3.11-slim` for the configurable-version test). Air-gapped sites: load from a tarball / private registry | Docker | Runtime base images |
| 3 (added) | `bullmq` ^6.7.15, `ioredis` ^6.2.0 (`cron-parser` 5.10.7 was already a dependency; BullMQ uses the same version) | server | Queues, job schedulers, retries, locks, pub/sub |
| 4 | SeaweedFS (container) and `@aws-sdk/client-s3` | Docker, server | Buckets and files |
| 4 | `exceljs` (already in the client; add to server), `csv-parse` (already in server) | server | Excel / CSV |
| 5 | InterSystems Cache: ODBC driver + `odbc`, or a small JDBC bridge using `cache-jdbc` | server / agent | Cache connectivity |
| already present | `mssql`, `pg`, `mysql2`, `mongodb`, `@opensearch-project/opensearch`, `ws`, `graphql-ws`, `cron-parser`, `uuid` | server | Reused |

---

## 6. Configuration (server `.env`, all optional)

```
ETL_ENABLED=true                    # false: module reports "disabled"
ETL_SECRET_KEY=                     # key for connection passwords and secret variables; falls back to CRYPTO_SECRET_KEY.
                                    # Set it once and keep it: changing it makes stored secrets unreadable (re-enter them).
ETL_REDIS_URL=                      # default REDIS_URL or redis://127.0.0.1:6379/0  (DB 0 is reserved for ETL)
ETL_QUEUE_PREFIX=cx-etl
ETL_DOCKER_SOCKET=                  # empty: //./pipe/docker_engine on Windows, /var/run/docker.sock elsewhere
ETL_DOCKER_HOST_GATEWAY=host.docker.internal   # name scripts use to reach databases on the CX host
ETL_PYTHON_IMAGE=python:3.12-slim   # base image of the built-in Python runtime
ETL_NODE_IMAGE=node:22-alpine
ETL_ALLOWED_BASE_IMAGES=            # regex; default ^(python|node):[0-9][0-9A-Za-z._-]*$
ETL_RUNTIME_IMAGE_PREFIX=cx-etl-runtime
ETL_RUN_TIMEOUT_SEC=300   ETL_RUN_MAX_TIMEOUT_SEC=3600
ETL_RUN_MEMORY_MB=512     ETL_RUN_MAX_MEMORY_MB=4096
ETL_RUN_CPUS=1            ETL_RUN_MAX_CPUS=4         ETL_RUN_PIDS=256
ETL_VALIDATE_TIMEOUT_SEC=60   ETL_BUILD_TIMEOUT_SEC=1800
ETL_MAX_CONCURRENT_RUNS=3     ETL_MAX_LOG_LINES=20000   ETL_MAX_LOG_LINE_LENGTH=4000   ETL_MAX_SCRIPT_BYTES=1048576

# Native execution (Phase 2.1) — OFF unless set. Lists are separated by ';'.
ETL_NATIVE_ENABLED=false
ETL_NATIVE_EXECUTABLES=             # e.g. C:\Python311\python.exe;C:\Program Files\nodejs\node.exe  or  /usr/bin/python3.11;/usr/bin/node
ETL_NATIVE_ALLOWED_DIRS=            # folders for trusted scripts / working directories, e.g. D:\ETL\Scripts
ETL_NATIVE_ROOT=                    # venvs, node_modules and per-run work folders; default server/storage/etl-native
ETL_NATIVE_INSTALL_TIMEOUT_SEC=1800 # pip / npm while preparing an environment

# Jobs and schedules (Phase 3)
ETL_SCHEDULER_ENABLED=true          # false: no schedules are registered by this server (manual runs still queue)
ETL_WORKER_EMBEDDED=true            # run a BullMQ worker inside the CX server; false when only `npm run etl:worker` processes run jobs
ETL_WORKER_CONCURRENCY=3            # job runs at the same time per worker process (different jobs; a job never overlaps itself)
ETL_SCHEDULE_MIN_INTERVAL_SEC=60    # shortest allowed schedule interval
ETL_LOCK_TTL_MS=30000               # job / target-table lock TTL, renewed every TTL/3 while a run is alive
ETL_LOCK_RETRY_MS=5000              # how often a waiting run (overlap 'queue', busy target table) checks again
ETL_MISSED_GRACE_SEC=300            # default: a scheduled run starting later than this is "missed"
ETL_QUEUE_KEEP_FINISHED=500         # finished BullMQ jobs kept in Redis (history is in the metadata DB)
ETL_WORKER_HEARTBEAT_SEC=10         # liveness key TTL = 3 × this; used by restart recovery
ETL_LOCAL_STORAGE_ROOTS=            # approved absolute directories, separated by semicolons
ETL_FILE_MAX_BYTES=536870912
ETL_FILE_MAX_EXPANDED_BYTES=1073741824
ETL_S3_EVENT_SECRET=                # optional S3 notification bearer token
ETL_HEALTH_TIMEOUT_MS=3000
```

---

## 7. Phase 1 deliverables

### What works

* Sidebar section **ETL Scheduler** with 12 entries (permission `viewEtlScheduler` or `manageEtlScheduler`).
* **Overview**: live health of metadata DB, Redis, Docker engine, Python and Node.js runtime images, object storage; counts of projects, scripts, jobs, executions, agents; module table with the status and phase of every module.
* **Script Workspace (preview)**: Monaco editor for Python, Node.js and SQL with starter templates and dependency files (`requirements.txt`, `package.json`). Clearly marked: nothing is saved; Upload, Validate, Test run, Save version and Deploy are disabled until Phase 2.
* **Placeholder pages** for the other 10 modules: each says it is a placeholder and lists what is planned and in which phase.
* **Metadata schema**: 12 `etl_*` tables, models, permission grant.
* **Health API**:
  * GraphQL `etlHealth` (details) and `etlOverview` (counts), both require login + ETL permission.
  * REST `GET /etl/health` for monitoring: overall status only (`ok` / `degraded` / `error` / `disabled`), HTTP 503 on `error`.

### Not built yet (placeholders)

Projects, Database Connections, Runtime Environments, Object Storage, ETL Jobs, Schedules & Triggers, Workflows, Execution History, Execution Agents, Settings; saving / running scripts; BullMQ; Docker execution; WebSocket logs.

### Test results (2026-12-16, local dev only)

| Test | Result |
|---|---|
| Server `tsc --noEmit` | pass |
| Client `tsc --noEmit` | pass |
| Client production build (`vite build`, to a scratch folder) | pass; Monaco in its own lazy chunk (`workspace` 1.0 MB + 3 worker files); main chunk 7.44 MB (previous build 7.55 MB), no Monaco in it |
| Migrations applied automatically by the running dev server | 12 tables created; Admin (super-admin) role received both permissions |
| `GET /etl/health` | HTTP 200 `degraded` (storage not configured yet) |
| `etlHealth` without login | rejected `UNAUTHORIZED` |
| `etlHealth` for a role without ETL permission | rejected `FORBIDDEN` |
| `etlHealth` / `etlOverview` as admin | metadata ok, Redis ok, Docker ok (28.5.1 linux), runtime images "not pulled yet" (warning), storage not configured; counts 0 |
| No Redis password in responses | pass |
| Existing CX queries (`roles`, `getRoles`) and Analytics (`biReportFolders`) | still answer |
| Browser click-through of the new pages | **not done** (no browser available to the agent); verify manually |

Found and fixed during testing: on Windows, starting the `docker` CLI blocks Node's event loop briefly, which made the parallel Redis check time out. Network checks now run first, Docker checks after them, cached for 30 s.

---

## 8. Phase 2 deliverables

### What works

* **Projects**: folder cards in the Historical Report style (colour, description, script and connection counts); create, edit, delete (only empty projects); opening a folder lists its scripts (links into the Workspace) and connections.
* **Database Connections**: PostgreSQL, SQL Server, MySQL, MongoDB, OpenSearch. Create, edit, delete (blocked while a script references it), test a saved connection or the unsaved form, last test result kept. Password / connection URL are write-only: stored encrypted, the API returns only `hasPassword` / `hasUri`; leaving the password empty when editing keeps the saved one. TLS options per engine; OpenSearch / PostgreSQL / MySQL verify certificates unless switched off.
* **Runtime Environments**: built-in `python-3.12` and `node-22`, plus custom runtimes with any `python:<version>` / `node:<version>` base image (e.g. Python 3.11 for the ET scripts). Approved packages (pinned pip requirements or npm names). **Build** creates a cached image `cx-etl-runtime/<name>:<hash>`; an unchanged runtime is never rebuilt; changing packages or the base image marks it "Not built". Build log viewer (live while building). Default memory / CPU / timeout per runtime.
* **Script Workspace** (Monaco):
  * script list per project, new script (template or uploaded `.py` / `.js` / `.sql`, plus `requirements.txt` / `package.json`), upload into an open script, edit, Save (Ctrl+S), delete;
  * Settings: name, project, description, runtime (or SQL connection), timeout, memory, CPUs, network, run parameters (JSON), SQL commit switch, environment variables (plain or secret), connection references (alias → connection, role source / target / other);
  * **Validate** without saving: Python `python -m py_compile`, Node `node --check` (both inside the runtime image, no network), dependency approval check, SQL validated by the database itself without executing (PostgreSQL `DO` block that returns first, SQL Server `SET NOEXEC ON`, MySQL `PREPARE`). Errors are listed with line numbers and marked in the editor;
  * **Save version**: immutable snapshot of script, dependency file and all settings, validated at save time (valid / invalid stored with the messages). View any version read-only, restore it into the working copy;
  * **Test run** of the latest or any valid version, **live console** over the existing `/subscriptions` WebSocket (system / stdout / stderr), cancel, run history with status, exit code, duration, rows (SQL);
  * **Publish**: only a valid version whose test run succeeded; the script records the published version. Phase 3 jobs will run that version.
* **Execution engine** (server side, `executor.ts`): one container per run from the runtime image; status `success` / `failed` / `timeout` / `cancelled` (OOM reported as failed with a message); logs stored in `etl_execution_logs` and streamed; max 3 concurrent runs; containers removed after every run; on server start, interrupted runs are marked failed and leftover containers removed.

### Security measures

* Browsers never reach Docker. GraphQL accepts no image names, commands or shell text; users pick a registered runtime. Base images are restricted to `python:*` / `node:*` (regex, configurable); package lines must match strict patterns (no URLs, no `--` options, no shell characters); npm runs with `--ignore-scripts`, `package.json` may not contain `scripts`.
* Containers: user 65534 (nobody), `CapDrop ALL`, `no-new-privileges`, memory = memory+swap limit, CPU quota, PID limit 256, tmpfs `/tmp`, no host mounts (files are copied in through the Engine API), logging driver off, labelled `cx.etl=1`, always force-removed. Network `none` unless the script references a connection (or the network option is set); validation always runs without network.
* Secrets: AES-256-GCM with a key from `ETL_SECRET_KEY` (fallback `CRYPTO_SECRET_KEY`). Connection passwords / URLs and secret variables are never returned by the API; connection test errors have the password removed; every log line is masked (`***`) for all secrets of the run before it is stored or sent.
* Permissions: every query needs `viewEtlScheduler` or `manageEtlScheduler`; every change, validation, build, test run, publish and cancel needs `manageEtlScheduler`. The live-log subscription checks the token and permission on the WebSocket.
* SQL scripts: parameters are bound, never concatenated; test runs roll back by default.

### InterSystems Cache: investigation (not supported, not tested)

* This machine has **no InterSystems ODBC driver** (installed ODBC drivers: SQL Server, Access, Excel only), so no Cache connection was attempted and **no connectivity is claimed**.
* A Cache JDBC driver exists at `D:\Downloads\WAR Files\CustJourneyRept\lib\cache-jdbc-2.0.0.jar` (used by the existing Java report).
* Options for a later phase: (a) InterSystems ODBC driver for Linux + `unixODBC` in a dedicated runtime image, used from Python (`pyodbc`) — the cleanest fit for scripts; (b) a small Java runtime image with the Cache JDBC jar; (c) ODBC on the CX host with the Node `odbc` package for connection tests. Each needs the driver from InterSystems and a reachable test Cache server.

### Test results (2026-12-16, local dev, Docker Desktop 28.5.1)

End-to-end suite through GraphQL + WebSocket against the running dev server — **63 / 63 passed** (after fixing one bug, below):

| Area | Checks |
|---|---|
| Runtimes | built-ins exist; both build; rebuild without changes reuses the cached image (~1 s); shell text in packages rejected; base image outside the allow-list rejected; runtime with `tabulate==0.9.0` builds; Python 3.11 runtime builds |
| 1. Python | version saved and valid; exit 0; stdout captured (Python 3.12); env var and `ETL_PARAMS` passed; duration recorded; same script runs on Python 3.11 |
| 2. Node.js | run succeeds; stdout and stderr captured separately |
| 3–4. Syntax errors | Python error from `py_compile`; version stored invalid; invalid version cannot be run; Node error from `node --check` |
| 5. Packages | approved package validates and imports; unapproved package rejected; different pinned version rejected; same script fails on a runtime without the package |
| 6. Connections | SQL Server saved without password in response, test OK (SQL Server 2022); wrong password fails and is not echoed; list has no secret; PostgreSQL 17.5 test OK; editing without re-entering password keeps it |
| 6b. SQL scripts | SQL Server validate (NOEXEC) and run (2 inserted, 2 read, rolled back); syntax error with line; validation did not create the table; PostgreSQL validate, run with bound parameter, syntax error |
| 6c. Refs / masking / network | no secrets in script / version JSON; connection injected (`localhost` → `host.docker.internal`); DB password and secret variable masked in logs; container reaches the DB with a reference; no network without; runs as uid 65534 and cannot write system folders |
| 7. Failure | exit 1 → failed with error kept; 128 MB limit stops a 400 MB allocation |
| 8. Timeout / cancel | timeout stops the run (~6.5 s for 5 s); cancel stops a running script |
| 9. Live logs | lines arrive over the WebSocket while running; subscription without login rejected |
| 10. Versions | publish before a successful test refused; v2 leaves v1 unchanged; older version runs as itself; tested version publishes; restore; history lists all |
| 11. Authorization | test run without login → UNAUTHORIZED; role without `manageEtlScheduler` → FORBIDDEN for test run, connection create, runtime build |
| 12. Cleanup | no ETL containers left |

Separate MongoDB / OpenSearch test against temporary local containers (`mongo:7`, `opensearch 2.18.0`, removed afterwards) — **5 / 5 passed**: MongoDB saved without password, test OK (7.0.50), wrong password fails without echo; OpenSearch test OK (2.18.0); unreachable host reported as failed.

Also: server `tsc` pass; client `tsc` pass; client `vite build` pass (main chunk 7.47 MB, Workspace + Monaco in a lazy chunk); Phase 1 API suite 14 / 14 (including existing `roles`, `getRoles`, Analytics `biReportFolders`); test data removed afterwards (metadata tables back to 0 rows except the 2 built-in runtimes).

Found and fixed during testing: SQL Server row counts included rows returned by `SELECT` (reported 4 written instead of 2); the OpenSearch client skipped certificate verification by default (now verifies unless switched off).

**Not tested:** MySQL (no credentials for the local server), InterSystems Cache (no driver). The pages were walked through in headless Chrome in Phase 2.1 (see 8a).

### Known limitations

* Test runs execute inside the CX server process (no queue yet); a server restart marks running test runs as failed. Queued / scheduled execution is Phase 3.
* Runtime images are built on the CX host's Docker; air-gapped sites need the base images and a package mirror (pip / npm need internet during a build).
* SQL Server connections trust the server certificate by default (typical self-signed setups); switch it off per connection where a proper certificate exists.
* MySQL validation uses `PREPARE`; statements MySQL cannot prepare (some DDL / admin statements) are skipped and listed as "cannot be checked" in the result. MySQL validation itself is untested here (no credentials). PostgreSQL validation cannot check statements that are not allowed inside a `DO` block (e.g. `VACUUM`).
* Network access, when enabled, is the Docker bridge network; it is not limited to the referenced hosts (egress firewalling is a Phase 6 hardening item).
* `/work/input` and `/work/output` are empty folders until object storage arrives (Phase 4); output files are discarded after a run.
* Changing `ETL_SECRET_KEY` / `CRYPTO_SECRET_KEY` makes saved passwords and secret variables unreadable; they must be re-entered.
* No diff view between versions yet (view each version read-only).

### Manual test steps

1. Sign in as a super-admin. Open **ETL Scheduler → Runtime Environments**; both built-ins should be **Ready** (else click **Build** and watch the log).
2. **Projects → New project** (e.g. "Demo"); open the card.
3. **Database Connections → New connection**: e.g. SQL Server, host `localhost`, port 1433, your user / password, project Demo → **Test connection** → **Save**. Edit it again: the password field is empty with "saved"; save without typing it and test again.
4. **Script Workspace → New script**: Python, project Demo (or upload an existing `.py`). Add a line `print(os.getenv("GREETING"))`, in **Settings** add variable `GREETING=hello` and a secret variable; add a connection reference `SOURCE` → your connection. **Save**.
5. **Validate**: passes. Break a line (e.g. remove a `:`) → **Validate** shows the line and a red marker; fix it.
6. **Save version** → v1 (valid). **Test run** → watch the live console; secrets show as `***`; status Success.
7. **Versions** tab → **Publish** v1. Edit, save v2, test-run **v1** again from the Versions tab to confirm it still runs the old code.
8. Set the timeout to 5 s with `time.sleep(30)` → status Timeout; start another long run and press **Cancel**.
9. Add `requests==2.32.3` to `requirements.txt` → Validate fails (not approved). Approve it in a custom runtime, **Build**, select that runtime → passes.
10. SQL: new SQL script on the SQL Server connection, `SELECT {{n}} AS n;` with parameters `{"n": 5}` → Save version → Test run shows the result; changes are rolled back unless "Commit changes" is on.
11. Sign in with a role that has only `viewEtlScheduler`: pages are read-only, no Save / Run buttons.

---

## 8a. Phase 2.1 deliverables — native runtime execution

Docker stays the default and is unchanged. Phase 2.1 adds a generic execution mode on every runtime, chosen in **Runtime Environments** and in the **Script Workspace** settings:

| Mode | How a run executes | Packages |
|---|---|---|
| `docker` (default) | Isolated container from the runtime image (Phase 2, unchanged) | Baked into the image at build time |
| `native` Python | Approved host interpreter via `child_process.spawn` (no shell) | Must already be installed for that interpreter; checked with `pip show` when the runtime is prepared |
| `venv` Python | Interpreter of a virtual environment created once by the server | `python -m venv` + `pip install -r requirements.txt` when prepared; reused for every run |
| `native` Node.js | Approved host `node` via `spawn` | `npm install --ignore-scripts` into the runtime's own folder when prepared, used through `NODE_PATH` |
| SQL ("Direct database driver") | The CX server runs the SQL with `pg` / `mssql` / `mysql2` (Phase 2, unchanged) | — |

Validation, versions, publishing, live WebSocket logs, execution history, timeout and cancellation are shared by all modes.

### Security model (native execution)

* **Off by default** (`ETL_NATIVE_ENABLED=false`): native runtimes cannot be created, prepared or run, and the status API reveals no paths. Turning it on is a server-side `.env` change only.
* **Allow-listed interpreters**: a runtime's interpreter must resolve (links followed) to an entry of `ETL_NATIVE_EXECUTABLES`; the browser can only pick from that list. Relative paths and other executables (e.g. `cmd.exe`) are refused.
* **Allow-listed folders**: a working directory must be inside `ETL_NATIVE_ALLOWED_DIRS`. Trusted script files are relative to it; `..`, absolute paths and links that leave it are refused; files larger than `ETL_MAX_SCRIPT_BYTES` are refused.
* **New permission `approveEtlNative`** ("ETL Native Execution (approve)", super-admins by default): required to create / change / prepare / delete native runtimes, to register trusted script files and to approve script versions. `manageEtlScheduler` alone can write native scripts but cannot run them.
* **Per-version approval**: a version on a native runtime can be test-run or published only after an administrator approves it. Versions are immutable, so the approval covers exactly that code, dependency file and settings.
* **Trusted files are pinned**: the version stores the checksum of the file; before every run the file is read again and a run is refused if it changed ("Save and approve a new version").
* **Clean environment**: native processes do not inherit the CX server environment (no `JWT_SECRET`, `DATABASE_*`, `CRYPTO_SECRET_KEY` …). They get only what the interpreter needs (`PATH` limited to the interpreter folder and system folder, temp / home inside the run folder), the `ETL_*` contract variables, the script's own variables and connection variables. Variables that change how an interpreter loads code (`PATH`, `PYTHON*`, `NODE_*`, `NPM_*`, `LD_*`, …) are not taken from scripts (a warning is logged).
* **No shell**: every process is started with an executable and an argument list (`shell: false`). Package names come only from the strict package patterns of Phase 2.
* **Process control**: timeout and cancel kill the whole process tree (`taskkill /T /F` on Windows, process group on Linux). Each editor-script run uses its own work folder under `ETL_NATIVE_ROOT/runs/<id>` that is deleted afterwards (also swept on server start).
* Secrets are masked in native logs exactly as in Docker runs; connections keep `localhost` (no Docker gateway rewrite).

### Platform support

* Windows: tested (this machine). Venv interpreter `Scripts\python.exe`, npm from `node_modules\npm\bin\npm-cli.js` next to `node.exe`, tree kill with `taskkill`.
* Linux: implemented (venv `bin/python`, npm from `../lib/node_modules/npm`, process groups, memory watchdog on `/proc/<pid>/status`) but **not tested** here.

### Test results (2026-12-16, Windows 11, Python 3.13.5, Node 22.17.1)

| Suite | Result |
|---|---|
| Native disabled (default) — status hides paths, native / venv runtimes refused, health "not configured" without lowering the overall status, Docker runtimes unchanged | **6 / 6** (run before enabling and again after switching it back off) |
| Native enabled (dev scripts only, next to the project in `etl-native-dev-scripts/`) | **61 / 61** |
| Phase 2 Docker suite (regression: Docker execution undisturbed) | **63 / 63** |
| Headless Chrome walk-through of Overview, Projects, Connections, Runtimes, Script Workspace (Docker + native + approval), placeholder page | **23 / 23**, no ETL GraphQL errors |
| Phase 1 API suite | 13 / 14 — the failing check expects an *empty* metadata DB; the DB now holds the user's own project "ET EthioTele" / script "Chat ETL" (created in the UI). Not a defect; the check is outdated |
| Server and client `tsc`, client `vite build` | pass (main chunk 7.47 MB; Workspace + Monaco lazy) |

Native suite details:

| Area | Checks |
|---|---|
| Access control | interpreters listed with versions (Python 3.13.5, Node v22.17.1); health "ok"; user with `manageEtlScheduler` but without `approveEtlNative` cannot create / prepare / delete native runtimes, register trusted files or approve; `cmd.exe` and relative interpreter paths refused; working directory outside the allowed folders refused; venv only for Python; mode of a runtime cannot be changed |
| Native Python | runtime prepared; `py_compile` with the host interpreter; unapproved version cannot be test-run (refused before a run is created); approval; run succeeds; log lines numbered without gaps; env vars, `ETL_PARAMS`; connection host stays `localhost`; secret variable and DB password masked; **no CX server variables (JWT_SECRET, DATABASE_*, CRYPTO_SECRET_KEY) visible to the script**; reserved `NODE_OPTIONS` not passed; output written; work folder removed; syntax error with line; invalid version not publishable; approved + tested version publishes |
| Python venv | `python -m venv` + `pip install tabulate==0.9.0`; preparing again is cached (< 5 s); script imports from the venv; second run ~0.4–0.7 s with no installation; unapproved package rejected; same script on the host interpreter fails with `ModuleNotFoundError` (packages isolated) |
| Native Node.js | runtime prepared; `node --check`; run with stdout / stderr separated and parameters; syntax error reported; runtime with `left-pad@1.3.0` installed by npm (install scripts off) and used through `NODE_PATH` |
| Trusted files | picker lists files of the working directory only; `..` / absolute paths refused; Docker runtime refused; registered file shown read-only; runs in its working directory (reads `data/sample.csv`); file edited after approval → run refused; restored → allowed; trusted Node.js file runs |
| Process control | timeout after ~5 s kills the script **and its child process** (checked with `tasklist`); live lines over the WebSocket; cancel kills the process tree; exit code 3 → failed |

### Phase 2 frontend review (headless Chrome) — issues found and fixed

* **Log lines lost in the run console (Phase 2 bug)**: the executor started a second log writer after loading secrets, so line numbers restarted at 1 and the console dropped lines with repeated numbers (e.g. the "Runtime … limits …" line, in Docker and SQL runs too). Fixed: one writer per run; the native suite now checks that line numbers are unique and consecutive.
* The script list did not refresh after **Save version** (kept showing "no versions"). Fixed.
* antd warned that `destroyOnClose` is deprecated (antd 5.29). Replaced with `destroyOnHidden` in the ETL pages.
* Native settings showed CPU / memory limits that are not enforced natively on Windows. They are now hidden, with a note about what applies.
* Not changed (application-wide pattern, outside the ETL module): antd warns that static `message.*` calls cannot use the theme context ("use App component").

### Known limitations (native)

* No isolation: a native script runs with the CX server's operating-system account and can read anything that account can read, and use the network freely. Only administrator-approved code runs, but the approval is the security boundary — review code before approving. Prefer Docker where possible; consider a dedicated low-privilege service account for the CX server on hosts that enable native mode.
* Memory and CPU limits are not enforced on Windows (would need Windows job objects). On Linux, memory is watched for the main process only (not its children); CPU is not limited.
* ~~If the CX server process itself is stopped during a native run, the script process is not killed.~~ **Fixed in Phase 3:** every native process runs under a supervisor connected by IPC; when the CX server / worker dies the supervisor kills the script with all its child processes (tested with a hard kill on Windows, including a child process started by the script).
* Native Python "native" mode uses packages installed for that interpreter; their versions are checked for presence only. Use a venv runtime for pinned, project-specific packages.
* Preparing a venv / npm folder needs access to PyPI / npm (or a mirror via `PIP_INDEX_URL` / `NPM_CONFIG_REGISTRY` in the server environment).
* Linux not tested; InterSystems Cache still not supported (see Phase 2).

### Manual test steps (native)

1. In `server/.env` set `ETL_NATIVE_ENABLED=true`, `ETL_NATIVE_EXECUTABLES` (your python.exe / node.exe), `ETL_NATIVE_ALLOWED_DIRS` (a folder with test scripts) and `ETL_NATIVE_ROOT` (outside `server/` while running `npm run dev`, or restart nodemon so it picks up the `storage/**` ignore). Restart the server. Sign in again as a super-admin.
2. **Runtime Environments → New runtime → Native interpreter**: choose the Python interpreter and the allowed folder as working directory → **Prepare** → Ready. Create a **Python venv** runtime with `tabulate==0.9.0` → Prepare (watch the log) → Ready; Prepare again → "cached".
3. **Script Workspace → New script** (Python) → Settings → Execution mode **Native Python** → runtime → Save → Save version. **Test run** is disabled; **Versions → Approve** → Test run → output in the console.
4. Settings → Script source **Trusted file on the server** → choose a file → Save → Save version → Approve → Test run (runs in the working directory). Edit the file on disk and run the same version again → refused.
5. Same with **Native Node.js**, and with the venv runtime and `requirements.txt` containing `tabulate==0.9.0`.
6. With a role that has `manageEtlScheduler` but not `approveEtlNative`: native modes are visible, but creating runtimes, registering files and approving are refused.
7. Set `ETL_NATIVE_ENABLED=false` again and restart: native runtimes show "Disabled", runs are refused, Docker scripts still run.

---

## 8b. Phase 3 deliverables — jobs, schedules and execution history (BullMQ + Redis)

### Completed features

* **BullMQ / Redis integration** inside the existing CX server (no separate application): persistent queue `runs` (keys `cx-etl:runs:*`), BullMQ **job schedulers** (`trigger-<id>`) for recurring runs, an embedded worker in the CX server (`ETL_WORKER_EMBEDDED=true`) and an optional standalone worker (`npm run etl:worker`). Schedules run with the browser closed; the metadata DB is the source of truth and every schedule is re-registered at server start and after a Redis reconnect.
* **ETL Jobs page**: create / edit a job from a project, a **published** script (follow the published version or pin one), runtime (any Docker runtime of the language; native / trusted-file versions stay on the runtime they were approved for), SQL connection override, source / destination connection aliases, parameters (JSON), timeout, memory / CPU, overlap policy, target tables, load strategy, retries / delay / backoff; enable / disable; **Run now**; links to schedules and history. Works for Docker, native Python, Python venv, native Node.js and direct SQL scripts (all through the existing executor).
* **Schedules & Triggers page**: every 5 / 15 / 30 minutes, hourly, daily, weekly, monthly, custom cron (5 or 6 fields), time zone, start and end date, missed-run policy (run once / skip) with grace period; live preview of the next runs (server-side, same cron library as BullMQ); **Run now, Pause, Resume, Disable**, edit, delete; previous run (status + time) and next run. Saving / pausing / disabling / deleting a schedule, disabling a job or editing its retry policy updates or removes its BullMQ scheduler immediately. Queue / worker status bar (Redis version, prefix, live workers, queue counts).
* **Concurrency**: independent jobs run in parallel (`ETL_WORKER_CONCURRENCY` per worker process, any number of worker processes). **Distributed job lock** (Redis `SET NX PX` + renewal every TTL/3 + token-checked release; locks of dead processes are taken over) so one job never overlaps itself in any process. **Overlap policy** per job: *skip* (recorded as Skipped) or *queue* (one waiting run; later ones skipped). **Target-table locks**: jobs that list the same table never run at the same time — the later one waits (and times out after the job timeout).
* **Retry and recovery**: BullMQ attempts with fixed or exponential backoff; retries are **only allowed for idempotent load strategies** (upsert, delete + insert, truncate + load, read only) and, for writing strategies, after the user confirms the script is safe to re-run; *append* jobs never retry automatically and a manual retry asks for confirmation. Timeout per attempt; cancel of queued (incl. waiting) and running runs from any process (Redis cancel channel). Duplicate prevention: one execution row per BullMQ job (unique `queue_job_id`), finished executions are never run again on re-delivery. Recovery after server / worker crash: stalled jobs are re-run only if the job is safe to retry, otherwise failed with an explanation; lost manual runs are re-queued; containers / native work folders / test runs of dead processes are cleaned up by the live processes. Missed schedules: configurable per schedule (run once late, or skip).
* **Execution History page**: project / job, script + version, runtime + mode, trigger (manual / schedule / retry / test), status (Queued, Running, Success, Failed, Cancelled, Skipped, Timed out), scheduled / started / finished time, duration, attempt x of y, **extracted / inserted / updated / failed** records (scripts print `ETL_METRICS {"extracted":…,"inserted":…,"updated":…,"failed":…}`; SQL scripts report driver counts); filters (project, job, status, trigger, date range, job runs only / incl. test runs), paging; drawer with details and the **live log console** (existing WebSocket), cancel and retry.
* **Overview**: active schedules, job runs in the last 24 h by status, running / queued, average duration, recent job runs, queue alert when Redis is unreachable. Health "Redis" check now reports live worker processes.
* **Existing issues handled first**: Phase 1 test fixed (overview counts are compared with the actual tables; nothing is deleted); native process supervision implemented and tested (see below); native execution still disabled by default; approval + publishing enforced on every run; project-level access for jobs, schedules, executions, logs and subscriptions (plus scripts / connections lists and edits).

### Architecture and queue execution flow

```
Jobs / Schedules UI ──GraphQL──► CX server ─ triggers.ts ── upsertJobScheduler("trigger-<id>", pattern, tz, start/end) ──► Redis (cx-etl:runs:*)
     "Run now" / Retry ────────► jobs.ts: checks → etl_executions row (queued) → queue.add("run", {executionId}, jobId "run-<id>")
                                                                                                │ BullMQ delayed / waiting jobs
                     ┌──────────────────────────────────────────────────────────────────────────┘
                     ▼
   BullMQ Worker (embedded in CX server and/or `npm run etl:worker`), concurrency N
     1. execution row: create for a scheduled occurrence (unique queue_job_id) or load; finished → duplicate, stop
     2. cancelled? job / schedule still active? (else Skipped / dropped)
     3. re-delivery of a run whose worker died → re-run only if the job is safe to retry, else Failed
     4. missed-schedule policy (first pick-up only): late > grace → skip or run once
     5. enforcement: version published + valid, native approved + enabled, runtime compatible
     6. job lock  cx-etl:lock:job:<id>   busy → overlap policy: Skipped, or wait (moveToDelayed, one waiting run)
     7. target locks cx-etl:lock:target:<table>  busy → wait (job lock kept), timeout = job timeout
     8. executor.executeRun (Docker sandbox / supervised native process / SQL) — locks renewed, logs → DB + Redis pub/sub
     9. failed/timeout and attempts left (idempotent only) → status Queued "retrying in N s", BullMQ backoff → step 1
    10. final status, metrics, trigger last/next run; locks released
   Live logs: worker → Redis channel cx-etl:bus:events → every CX server → GraphQL subscription (WebSocket)
   Cancel:    CX server → Redis channel cx-etl:bus:control → the worker that runs it stops the container / process tree
   Liveness:  cx-etl:instance:<host-pid-rand> (TTL 30 s) — recovery tells live from dead processes
```

### Redis compatibility, persistence and restart behaviour

Checked on the development Redis (read-only commands only: `INFO`, `CONFIG GET`, `SCAN`; no password printed):

| Item | Value | Notes |
|---|---|---|
| Server | Memurai (Redis-compatible) 7.2.10, standalone, `127.0.0.1:6379` DB 0 | BullMQ needs Redis ≥ 6.2 — OK |
| `maxmemory-policy` | `noeviction` | Required by BullMQ (queue keys must never be evicted) — OK |
| Persistence | AOF **off** (`appendonly no`), RDB snapshots `save 3600 1 300 100 60 10000` | Data changed in the last minutes before a Redis crash can be lost |
| Existing keys in DB 0 | `bull:cx-etl:*` (41), `bull:cx-etl-test:*` (14) from the removed old ETL; `contact_center:*` (5, not used by the CX server code) | Not touched. Phase 3 uses the prefix `cx-etl:` (BullMQ prefix), so there is no collision with `bull:*` keys. The old keys can be removed when convenient, e.g. `redis-cli -n 0 --scan --pattern "bull:cx-etl*"` to list them and `… | xargs redis-cli -n 0 del` to delete (Memurai: `memurai-cli`) |

Restart behaviour (all tested except where noted):

* **CX server restart** (embedded worker): schedules are re-created from the DB at start (also when Redis lost them); test runs that were running are marked failed; job runs that were running are re-delivered by BullMQ (stalled job) and either re-run (safe-to-retry jobs) or failed with an explanation; leftover containers are removed once their owner's heartbeat expired.
* **Worker crash** (standalone `npm run etl:worker`, killed with `taskkill /F`): same as above; native script **and its child processes** are killed by the supervisor immediately.
* **Graceful stop** (Ctrl+C / SIGTERM): runs of the process are stopped (containers, native process trees) and stored as failed "shut down during the run"; safe-to-retry jobs are retried. *Implemented, not tested* (nodemon restarts on Windows are hard kills; the hard-kill path is tested).
* **Redis restart / data loss**: on reconnect every schedule is re-registered from the DB (tested by killing the server's Redis connection after removing a scheduler); manual runs whose queue entry vanished are queued again by the maintenance loop (same job id, never twice); scheduled occurrences that were pending inside Redis are lost (the schedule continues with its next occurrence) and their execution rows (if any) are marked failed "the queue lost this run".
* **Recommendation for production**: enable AOF (`appendonly yes`, `appendfsync everysec`) on the Redis used by the ETL scheduler, keep `maxmemory-policy noeviction`, and give it its own DB (default DB 0) or instance. With AOF, pending delayed / waiting jobs survive a Redis restart.

### Security measures

* Same permissions as before (`viewEtlScheduler` read-only, `manageEtlScheduler` for jobs / schedules / runs / retry / cancel, `approveEtlNative` for native approval); every new query / mutation has an `@auth` rule.
* Project-level access: projects can be limited to roles; enforced on lists, single reads, mutations, execution logs and the live-log subscription; super-admin roles always have access.
* Jobs run **published, validated** versions only; native versions must be **approved** and `ETL_NATIVE_ENABLED=true` — all re-checked by the worker before every attempt (tested by unpublishing a version after queueing).
* No new execution surface: jobs reuse the sandboxed executor (Docker limits, no Docker socket exposure, encrypted credentials injected at run time, secrets masked in logs). Cron expressions are validated (characters, fields, minimum interval) before they reach BullMQ.
* Native supervision: a Node.js supervisor (same binary as CX, receives only executable + argument list over IPC, no shell) kills the script tree when its parent dies; spawned detached so Windows' kill-on-close job object of the parent does not kill it first.
* Redis URL shown only with credentials redacted; Redis keys isolated under `cx-etl:`.

### Test results (2026-12-16, local development only — dev scripts, local dev SQL Server `master` SELECT, Docker Desktop, Memurai)

| Suite | Result |
|---|---|
| Phase 3 API, embedded worker (`etl-phase3-test.js embedded`, min interval temporarily 5 s) | **72 / 72** (first run 71 / 72: the duplicate-index assertion expected the wrong error text — test fixed, index worked) |
| Phase 3 server restart (`… embedded restart`) | **7 / 7** — scheduler re-created after simulated Redis data loss + restart; interrupted test run failed; interrupted non-idempotent job run failed (not re-run); no containers left |
| Phase 3 standalone worker + native (`… standalone`, embedded worker off, native on) | **16 / 16** (first run 15 / 16: the native script's **child** process survived a worker crash — fixed by spawning the supervisor detached, see above) |
| Phase 3 final regression with default settings (all sections except the 10-second schedule) + Redis reconnect + extra access checks | **56 / 56** |
| Phase 3 browser walk-through (`ui-test-p3.js`, headless Chrome) | **21 / 21**, 0 ETL GraphQL errors (found and fixed: `<Link>` inside an antd static `message` crashed the Jobs page; `null` Select option value warning) |
| Phase 2.1 native suite (enabled / disabled) | **61 / 61**, **6 / 6** |
| Phase 2 Docker / SQL suite | **63 / 63** |
| Phase 1 suite (fixed; CX roles + Analytics `biReportFolders` GraphQL regression) | **14 / 14** |
| Phase 2 / 2.1 browser walk-through | **23 / 23** (one outdated check updated: ETL Jobs is no longer a placeholder; Object Storage is checked instead) |
| `tsc --noEmit` server and client, `vite build` | pass (main chunk 7.52 MB, as before) |

Covered by the suites: manual runs; recurring 10-second schedule ran on its own at the exact cron slots; concurrent jobs (two 8 s jobs overlapping); overlap skip and queue (one waiting run, third skipped); target-table wait; pause (scheduler removed, no runs) / resume / disable / delete / job disable + re-enable; schedule modification (pattern + time zone on the BullMQ scheduler); time zones (02:30 New York = 07:30 UTC, 02:30 Kolkata = 21:00 UTC), invalid zone / cron / too-short interval refused, start / end window, ended schedule not registered; automatic retry with exponential backoff (2 s, 4 s) succeeding on attempt 3 in the same execution row; no retry without policy; manual retry (confirmation for append); timeout; cancel queued and running (container removed); duplicate delivery ignored and DB unique index; enforcement of publishing in the worker; worker crash with non-idempotent and idempotent jobs; missed schedule with skip and run-once policies (one late run, not one per missed slot); native supervision on worker crash; server restart; Redis reconnect; project-level access (lists, job, logs, run, history, subscription, publish, connections), view-only user, user without ETL permission, anonymous; live logs over the WebSocket from the worker; metrics columns; overview statistics.

Every test created its own projects / scripts / jobs / roles / users named `zz-p3-*` / `zz-ui3-*` and deleted them; the user's records (project 3, script 43, connection 7) were not modified. No ET / MOI production scripts or databases were used. `.env` was changed temporarily for the tests (min interval 5 s, embedded worker off, native on) and restored; native execution is `false` again.

### Known limitations (Phase 3)

* Docker containers of a crashed CX process keep running until a live CX process removes them (heartbeat TTL 30 s + maintenance every 60 s); if no CX process runs at all they continue until they finish (the container timeout is enforced by the CX process).
* Missed schedules: BullMQ keeps only the next occurrence of a schedule, so after downtime at most **one** late run per schedule happens (or none with *skip*); catching up every missed slot is not supported (by design).
* With Redis persistence off (as on this dev instance), queued scheduled occurrences inside Redis are lost on a Redis restart (schedules themselves are restored).
* Overlap policy *queue* keeps one waiting run; target tables are free-text names — protection is only as good as the names entered on the jobs.
* Graceful shutdown (SIGINT / SIGTERM) and the Linux paths (process-group supervision, `/proc` memory watch) are implemented but not tested; tests ran on Windows 11 only.
* Native runs still have no memory / CPU limits on Windows; record counts appear only when a script prints `ETL_METRICS` (SQL scripts: driver counts).
* Execution agents, workflows, file triggers and object storage are not part of Phase 3.
* The Analytics module was regression-tested through its GraphQL API only (no UI walk-through).

### Manual frontend test steps

1. Start server and client (§9). Docker Desktop and Redis must run. Sign in as a super-admin.
2. **Script Workspace**: create a Python script (e.g. `import time; print("hi"); time.sleep(5); print('ETL_METRICS {"extracted": 10, "inserted": 8, "updated": 2, "failed": 0}')`), Save version, Test run, Publish.
3. **ETL Jobs → New job**: project, the script ("Follow the published version"), timeout 60, overlap *Skip*, Save. Press ▶ **Run now** → "Run #n queued — Open log" → the drawer shows the live log, status Success and the record counts.
4. Press ▶ twice quickly → the second run is **Skipped**. Edit the job → overlap *Queue it* → press ▶ three times → second waits then runs, third is skipped.
5. Edit the job: Retries 2, Load strategy *Upsert*, tick the confirmation, delay 5 s, backoff exponential. (With *Append* the form refuses retries.)
6. **Schedules & Triggers → New schedule**: job, *Every 5 minutes* (or *Custom cron* `*/2 * * * *`), your time zone → the preview lists the next runs → Save. The row shows Next run; after it ran, Previous run shows the status. Try **Pause** (Next run disappears), **Resume**, **Disable**, **Run now**, edit to *Daily 02:30* in another time zone (next run updates).
7. **Execution History**: filter by job / status / trigger / date; open a run → live log; **Retry** on a failed run; cancel a running one (▶ a job with `time.sleep(120)`, open it, Cancel).
8. **Projects → Edit → Access (roles)**: select a non-admin role → users of other roles no longer see the project, its scripts, connections, jobs, schedules or history.
9. **Overview**: active schedules, job runs (24 h), recent runs.
10. Optional: set `ETL_WORKER_EMBEDDED=false`, restart the server, start `npm run etl:worker` in `server/`; runs are executed by the worker; stop the worker → runs stay Queued; start it again → they run.

## 8c. Phase 4 deliverables — storage, file triggers and file imports

### Architecture

- **Object Storage** registers one existing local directory or S3-compatible bucket/prefix per storage location. A super administrator selects the project, approves the directory through server configuration, and creates or rotates S3 credentials. Bucket provisioning stays with the storage administrator. **File Management** provides browse, folder creation, streamed upload and download, previews, column checks, and processing history. The application can use local storage without an S3 deployment.
- GraphQL handles settings, metadata, previews, triggers and import requests. The authenticated `/etl-files/:id/content` route carries file bytes. Both paths use CX ETL permissions and the storage location's project. The storage adapter exposes listing, metadata, streamed reads, verified writes and folder creation.
- Chokidar accelerates local arrival handling. Reconciliation polls both storage types, including locations with a worker or server restart. S3 event forwarding can wake arrival triggers. Polling checks the file version, modification time and size across observations. Use an atomic rename into the incoming folder or an S3 multipart completion to publish large inputs. A stability delay cannot detect a producer that pauses longer than that delay and later resumes writing.
- File triggers bind a project location to an existing published ETL job. They support a glob-style basename pattern (`*` and `?`), an incoming folder, per-file or folder-batch execution, scan frequency, and manual processing. Files enter history when validated. A SHA-256 claim scoped to location, trigger and file identity survives duplicate watcher events and Redis restarts. The transaction that queues a file also commits its execution and history links. The existing worker reconciles missing Redis jobs from SQL.
- Docker receives just the claimed inputs under `/work/input` as a streaming tar and publishes regular output files under `output/<execution>/<attempt>/`. Native mode remains off by default. An approved native job can use staged inputs or an administrator-approved existing local folder. All runs can use the existing logs and job history. SQL jobs receive file metadata as parameters. PostgreSQL and SQL Server need their own means of reading a file if the SQL script uses database-side bulk load.
- Scripts receive `ETL_INPUT_DIR`, `ETL_OUTPUT_DIR`, `ETL_INPUT_FILE`, `ETL_INPUT_FILES` (JSON), `ETL_FILE_KEY` and `ETL_FILE_FINGERPRINT`. In SQL use the same names as bound placeholders, such as `{{ETL_FILE_KEY}}`. Script success and a committed SQL run, reported insert/update metrics, or configured exit-code confirmation govern archive actions. A read-only load strategy can confirm by successful exit. Failed files stay at their source and can also be copied to `failed/<execution>/`. Processed inputs can stay in place, be copied to `processed/<history-id>/`, or be moved there on the same local filesystem. Staging is private to the worker.
- CSV, CSV.GZ, GZIP-compressed CSV, JSON arrays of records, XLSX, and ZIP entry readers stream data or use bounded disk staging. Legacy XLS uses a bounded in-memory parser. ZIP previews and imports require one supported entry or an explicit entry path. Excel preview lists sheets and allows a selection. Previews show up to 50 records. Column checks use configured CSV encoding, delimiter, header handling and required column names.
- The basic importer uses existing PostgreSQL and MSSQL connections. It lists targets, maps source columns, validates configured types and required values, shows generated `CREATE TABLE` SQL, and inserts parameterized batches in a transaction. Super administrators can supply a single custom `CREATE TABLE` statement for the selected target. The importer skips rejected records, rolls back on a database or parsing failure, and reports inserted, rejected and failed counts. A receipt in the target schema commits with the target rows and suppresses repeated insertion of the same file bytes into the same table, including after an uncertain connection failure. An append script that may have committed work requires human reconciliation. Retry of a started file script requires an idempotent job strategy.

### Configuration and files

| Setting | Purpose |
|---|---|
| `ETL_LOCAL_STORAGE_ROOTS` | Semicolon-separated absolute Windows or Linux directories approved for storage. An empty list disables local registration. Give the CX service account the filesystem rights it needs. Restrict who can replace managed root directories and their parents. |
| `ETL_SECRET_KEY` | Encryption key for S3 and ETL credentials, with the existing `CRYPTO_SECRET_KEY` fallback. Keep a stable key across the server and workers. |
| `ETL_FILE_MAX_BYTES` | Maximum transfer and staged folder batch size, default 512 MiB. Proxy request limits must also permit the intended upload size. |
| `ETL_FILE_MAX_EXPANDED_BYTES` | Maximum expanded bytes, default 1 GiB. ZIP also limits entry count, nesting and compression ratio. The importer and previews constrain records, cells, columns and batches. |
| `ETL_S3_EVENT_SECRET` | Optional event receiver token. Forward S3 `ObjectCreated` notifications as S3 `Records` JSON to `POST /etl-files/<location-id>/events` using this bearer token. The receiver checks bucket and prefix. Polling works independently of event delivery. |
| `ETL_NATIVE_ENABLED` | Defaults to false. Existing trusted-file, executable and native version approval rules apply. |

- Server files under `src/etl/files/` implement adapters, HTTP transport, trigger reconciliation, staging, record readers and database imports. Migration `20261220000001-etl-file-processing.js` adds storage locations, file triggers and file-level history. The GraphQL ETL schema/resolvers, scheduler service and worker, execution history, runtime runners, project deletion guard and health checks were extended. No production ET script or production database is required.
- Client pages `storage.tsx`, `files.tsx`, `file-preview.tsx` and `file-triggers.tsx` use the existing ETL UI, routes, sidebar and GraphQL client. Job execution details remain in **Execution History**.
- Added dependencies include AWS SDK S3 and multipart upload, Chokidar, ExcelJS, SheetJS CE from its pinned release tarball, iconv-lite, saxes, stream-json and yauzl. CSV parsing and tar streaming reuse existing CX dependencies. [SheetJS Node installation](https://docs.sheetjs.com/docs/getting-started/installation/nodejs/)
- Optional development deployment is `superset/docker-compose.etl-storage.yml`. Set `ETL_SEAWEED_ACCESS_KEY`, `ETL_SEAWEED_SECRET_KEY`, and optionally `ETL_SEAWEED_BUCKET` and `ETL_SEAWEED_PORT`. Run `docker compose -f docker-compose.etl-storage.yml up -d` from `superset`. Register the S3 endpoint and bucket in CX. Use scoped bucket credentials, controlled networking and TLS for shared deployments. [SeaweedFS Docker quick start](https://github.com/seaweedfs/seaweedfs#docker)

### Development verification and manual checks

Final results from the Windows development workspace:

| Check | Result |
|---|---|
| File, parser, SeaweedFS and Docker tests | **8 passed.** Verified partial uploads, overwrite protection, path and link restrictions, CSV options and column checks, 100,000 streamed rows with a bounded preview, GZIP, ZIP limits, JSON, XLSX, XLS, SeaweedFS single and multipart transfers, and Docker input/output isolation and container removal. |
| PostgreSQL, SQL Server and BullMQ integration | **1 suite passed.** Verified authenticated upload and download, project access denial, both database imports and rollback, receipt deduplication, file eligibility and stability, local arrival and folder scans, failure copies and retry, file archive, queued-run recovery, SQL file metadata binding, and existing manual and cron runs. PostgreSQL used a dedicated cluster and database. SQL Server used a new database on the local development instance and dropped it after the test. |
| Build checks | Server and client TypeScript checks, the Vite production build, and SeaweedFS Compose configuration validation passed. |

Run the checked-in suites from `server` with `npm run etl:test:files`. The integration suite uses an empty disposable PostgreSQL database named `cx_etl_phase4_test` on a nondefault loopback port via `ETL_PHASE4_TEST_PG`. It builds a Phase 1–3 model baseline on PostgreSQL and applies the real Phase 4 migration. Use `ETL_PHASE4_TEST_REDIS` for a disposable Redis endpoint or reserve local DB 15 for the test. The optional flags are `ETL_PHASE4_TEST_MSSQL_LOCAL=1` for the local development SQL Server credentials in `server/.env`, `ETL_PHASE4_TEST_S3` for a disposable SeaweedFS loopback endpoint on a nondefault port, and `ETL_PHASE4_TEST_DOCKER=node:22-alpine` for the locally installed Docker image. The SeaweedFS fixture uses the bucket `cx-etl-phase4-test` and the development credentials declared in the test. Browser interaction, native execution on a Linux host, and hard-kill Docker recovery remain deployment checks.

1. Apply migrations to a disposable CX metadata database. Create a development project, approved local folder, and least-privilege target connection. Open **Object Storage** and register the directory. From **File Management**, add an `incoming` folder, upload and download a file, and preview CSV, XLSX, XLS, JSON, GZIP and ZIP fixtures. Check a second role without project access.
2. Publish a small Python or Node.js fixture that reads `ETL_INPUT_FILE`, writes an output, and reports metrics or explicitly confirms commit through successful exit. Configure an arrival trigger and repeat with scheduled scanning and manual processing. Copy a temporary file slowly, change it before the stability window closes, and publish it atomically. Send duplicate events and check there is only one execution for the claim.
3. Force a script failure. Check that its source remains and that the failure is visible in both file history and execution logs. Retry after correcting a test-only idempotent job. Test leave, copy and local archive separately. Restart the worker with a queued file and check recovery. Repeat with a temporary SeaweedFS bucket, polling, and optionally the event receiver.
4. Preview a CSV or workbook and import mapped data into temporary PostgreSQL and MSSQL tables. Review generated DDL, reimport the same bytes, and use invalid values and a database constraint to verify rejection and rollback. The target schema needs CREATE permission for the receipt table or an administrator-provisioned receipt table. Verify cron and manual job runs with the pre-existing scheduler.
5. To adapt the ET job, register a development copy as an approved native trusted-file script, configure its real working directory via the existing runtime, approve a test version, and select a development destination and approved incoming folder. Existing scripts with hard-coded folders can use the configured host folder on an approved native runtime if the paths agree. On Docker, use the staging paths or the script's existing path configuration. The production ET Python source was unavailable in this workspace, so this integration uses the supplied Windows-folder and compressed-CSV description.

### Limits and recovery

- Archive moves are local and require the same filesystem. S3 supports leave and copy. S3 file creation uses the backend's last-modified metadata. The server transfers streams, and browsers without a streaming file picker use the browser download blob path.
- Large XLSX files spill to temporary disk. Legacy XLS is limited to 24 MiB and 50,000 worksheet rows. Folder batches take up to 100 new stable files at a time. Direct native folder scripts can see the full approved folder and require an idempotent load strategy for folder mode. Content duplicated under separate filenames or trigger bindings has separate script-run identities.
- A successful script can commit before the platform records its exit. User-authored scripts must handle idempotence in the target system. File transfer errors after a database commit appear in execution logs or file history. A process interrupted during a synchronous built-in import may leave its history as processing until the import is retried. The target receipt protects committed rows.
- The server pauses new claims on shutdown, requests cancellation of active runs, waits for worker cleanup, and reconciles stale executions on restart. A hard kill can leave a Docker container running until a CX worker with access to the same daemon identifies a dead owner through the Redis heartbeat and removes it. If Docker or Redis is inaccessible, cleanup waits for those services. Disconnecting the client does not stop an already running container. Check labeled containers and reconciliation logs after a hard failure.

### SQL Server migration recovery

The local development database `coj_ivr` had all three Phase 4 tables, all three primary keys, and the first two file-run indexes. The migration had no `SequelizeMeta` entry. In the old migration, Sequelize's MSSQL query generator wrote the first field name into a reused column-definition object. That omitted `location_id` and `job_id` on `etl_file_triggers`, and `location_id` and `trigger_id` on `etl_file_runs`. The first run reached index creation and could not create the index on the missing `location_id`. Its earlier DDL remained committed. A retry attempted to create the existing `etl_file_runs_claim_uq` again. The same-named statistic was the one maintained by that index.

The migration now gives each column its own definition and validates existing tables, column types and nullability, identity primary keys, and index definitions. It checks the keys in order, uniqueness, filtering, active status, and duplicate-key handling before reusing an index. SQL Server and PostgreSQL use transaction-scoped locks and run transactional DDL. An incompatible named index, duplicate existing claims, or missing required information in a populated table stops schema reconciliation with a diagnostic. The SQL Server path can rename a standalone statistic to retain it when its name conflicts with a missing index. [SQL Server application locks](https://learn.microsoft.com/sql/relational-databases/system-stored-procedures/sp-getapplock-transact-sql) · [SQL Server statistic renaming](https://learn.microsoft.com/en-us/sql/relational-databases/statistics/rename-statistics)

Sequelize CLI added the four omitted columns and created `etl_file_runs_location_id_id` on `(location_id, id)` and `etl_file_triggers_project_id_enabled` on `(project_id, enabled)`. It retained the original unfiltered unique index on `etl_file_runs(claim)` and the execution lookup index, then recorded the migration normally. Existing project, script, connection, and execution counts stayed at 1, 1, 1, and 0. A second CLI run found the schema up to date. CX started on port 3002 and returned HTTP 200 for authenticated Phase 4 GraphQL queries with metadata health `ok`.

The file execution reconciliation query also orders by its grouped `execution_id` when applying its row limit. This prevents SQL Server from trying to order grouped results by the ungrouped file-run primary key.

The regression tests used a disposable CX SQL Server database, Redis and PostgreSQL containers, and copies of the native development fixtures. The Phase 1 suite used a local Superset API fixture and updated its legacy overall-health assertion to account for optional file storage.

| Regression | Result |
|---|---|
| Phase 1 API | 14 passed, including CX roles and the Analytics folder query |
| Phase 2 Docker and SQL | 63 passed, covering Python, Node.js, SQL Server, and PostgreSQL |
| Phase 2.1 native | 6 passed with native execution disabled and 61 passed with it enabled |
| Phase 3 embedded worker | 76 passed, including cron scheduling, overlapping runs, retries, timeouts, permissions, and Redis reconnect |
| Phase 4 migration | Six SQL Server recovery scenarios passed, including concurrent attempts, index-definition mismatches, standalone statistics, and rollback with existing data |
| Phase 4 integration | Passed on disposable PostgreSQL and SQL Server targets, including file execution and queue recovery |
| Static checks | Server TypeScript and migration JavaScript syntax checks passed |

The first Phase 3 run had two early Docker container exits while normal CX and the regression backend shared the ETL container label. The complete rerun passed with a regression-only label, using the same application code and checks. The normal CX backend was healthy on port 3002 with Redis ready after testing.

### Pending requirements after Phase 4

* Production hardening of Redis (AOF), Linux validation of worker / supervisor recovery, graceful-shutdown test as a Windows service / systemd unit.
* Notifications on failure, retention of history / logs (Phase 6); remote execution agents (Phase 6).
* InterSystems Caché and the existing production ET scripts require separate compatibility testing. Phase 6 agent setup and the test matrix are documented below.

---

## 9. Running

```
# server (applies migrations automatically on start)
cd server && npm install && npm run dev

# client
cd client && npm install && npm run dev        # http://localhost:3001
# production build
cd client && npm run build                      # served by the server from client/build

# optional: separate job worker(s) (same .env; set ETL_WORKER_EMBEDDED=false on the server if only these should run jobs)
cd server && npm run etl:worker
```

Sign in with a super-admin (or give a role **ETL Scheduler** view/update in Roles & Permissions), then open **ETL Scheduler → Overview**.
Docker Desktop (Linux engine) must be running. Build the two built-in runtimes once under **Runtime Environments** (the base images are pulled automatically).

---

## 10. Pending requirements (by phase)

* **Phase 2 / 2.1 leftovers:** MySQL connection test with real credentials; InterSystems Cache driver (see the investigation above); version diff view; native execution on Linux (implemented, not tested); memory / CPU limits for native runs on Windows (job objects); antd static `message` warnings (application-wide). Done in Phase 3: native processes are killed when the CX server stops (supervisor); the Phase 1 test no longer assumes an empty metadata DB.
* **Phase 3 leftovers:** see "Known limitations (Phase 3)" — Linux test of worker / supervisor recovery, graceful-shutdown test on Linux / Windows service, Redis AOF on production, Analytics UI walk-through (only its GraphQL API was regression-tested), notifications on failure (Phase 6).
* **Phase 4 verification:** See the results and deployment checks in §8c.
* **Phase 5:** see the workflow, transformation and development checks below.
* **Phase 6:** see development verification and remaining checks below.

## Phase 5 workflow orchestration and database transformations

In **ETL Scheduler → Workflows**, create a workflow in a project. Add an existing job, a published Python, Node.js or SQL script, a database transfer, a file import, a file validation, or a file archive. Connect the step handles and select each dependency's **success**, **failure**, or **always** condition. When a step has several dependencies, all must finish and satisfy their selected conditions. Independent steps use the existing BullMQ worker concurrency. The workflow retains a failed status if a step failed, including when its failure branch succeeds.

Enter an optional cron pattern and time zone for schedules. To use a Phase 4 file trigger, select it and add its ETL job as a root step. The workflow tracks that intake execution and gives downstream file steps the incoming file path and fingerprint. Leave the original file in place for downstream processing. File archive steps copy the file to a run-specific path and verify the copy.

For database transfers, select source and destination connections, browse relations, inspect target keys and constraints, preview source records and map columns. Transfer targets are PostgreSQL and MSSQL. MongoDB collections and OpenSearch indices are additional source types. Each destination may have multiple sources mapped to the same destination columns. Conversions, null and default rules apply during extraction. Use published scripts for joins, custom transformations, stored procedures and hand-written SQL. The transfer editor can generate and review CREATE SCHEMA or CREATE TABLE, including a permanent staging table. Executing generated DDL requires a super administrator and the exact reviewed statement.

Append and upsert use staging within the destination transaction. Incremental loads track a strictly increasing source integer or date/time watermark. Use a unique progression where late-arriving rows can share a timestamp. Current-day, previous-day and historical range replacement operate on complete calendar days using the configured time zone. Empty or rejected input aborts a replacement. Full refresh uses transactional DELETE and INSERT. Upsert requires an active unfiltered unique key. A committed destination records a receipt in its own schema, alongside the data and watermark update. Failure in one database has no effect on committed destinations. A retry skips their receipts and reruns destinations that still need work. Target credentials need permission to create and use the receipt table. Built-in transfers cap a destination at one million extracted records per execution.

The **Runs** tab shows workflow and step status, runtime, counts, per-destination results, retry history and the existing live execution console. Use **Cancel workflow** to stop work that is still pending or running. Use **Retry step** after correcting a failure. Completed steps retain their executions. Retrying a previously started custom script requires an existing job configured with an idempotent load strategy. Workflow state is durable in four CX metadata tables. Migration `20261221000001-etl-workflows.js` verifies columns, primary keys and named indexes in the same transaction used for schema changes.

### Development verification

Use disposable PostgreSQL, MSSQL and Redis fixtures. Run from `moi_v9/server`:

```powershell
node --test -r ts-node/register/transpile-only tests/etl-phase5.test.js
$env:ETL_PHASE4_TEST_PG = 'postgres://postgres@127.0.0.1:55445/cx_etl_phase4_test'
$env:ETL_PHASE4_TEST_REDIS = 'redis://127.0.0.1:56385/15'
$env:ETL_PHASE4_TEST_MSSQL_LOCAL = '1'
node --test -r ts-node/register/transpile-only tests/etl-phase4-integration.test.js tests/etl-phase4-migration.test.js
```

The PostgreSQL test database must be empty, named `cx_etl_phase4_test` and listening on a nondefault loopback port. The PostgreSQL fixture connections use passwordless loopback authentication. SQL Server tests require local development credentials from the server's existing environment file with rights to create and drop a randomly named fixture database. Redis tests use a random queue prefix.

The disposable fixtures verified PostgreSQL ↔ MSSQL, cross-schema transfers, fan-out and fan-in, CSV through both engines, upsert, whole-day replacement and empty-result protection, destination receipt recovery, watermarks, parallel and conditional execution, manual, scheduled and file-triggered runs, active cancellation, queue recovery and project permissions. The SQL Server migration fixture verified concurrent reruns, index definition checks, transaction rollback and retention of an existing workflow run. Phase 1–4 regression coverage in these fixtures includes metadata, project access, published Node and SQL execution, manual and cron jobs, and file handling. Live MongoDB, OpenSearch, SeaweedFS and Linux Docker storage integration were outside this run.

For a UI walkthrough, start CX with disposable metadata, apply the migration through the normal launcher, add local PostgreSQL and MSSQL connections and select **Workflows**. Build a CSV import followed by a database transfer and use **Check compatibility** before starting it. In **Runs**, open both steps' execution logs. Test recovery by configuring a second target with an incompatible constraint, correcting the constraint after the failure and retrying the failed step. Verify the first target kept its original row count. Verify that a role outside the project cannot view the workflow or access its run. InterSystems Cache and existing production Python ETL scripts require their own validation.
* Not touched: production databases and the existing Java / Python ETL jobs. Cut-over from those jobs needs separate approval.

## Phase 6 execution agents

The Execution Agents page provisions a project-scoped identity and shows the last heartbeat, connectivity, supported runtimes, approved folder aliases and concurrency. CX jobs and workflow script or job steps can select the central worker or a project agent. The agent makes outbound HTTPS requests, claims a durable execution lease and uses the published version plus the centrally approved runtime and the agent's local allowlist. The scheduler and history remain in CX. Interrupted runs require operator reconciliation. Install and operation instructions, the ET and MOI integration mappings, security configuration and the production checklist are in the [agent operations guide](ETL_AGENT_OPERATIONS.md).

### Running Phase 6 tests

Run from `server`. Use fresh disposable PostgreSQL databases on non-default loopback ports. The protocol suite uses `ETL_PHASE6_PROTOCOL_PG` with database `cx_etl_phase6_protocol`, and optionally `ETL_PHASE6_TEST_PYTHON` with an absolute Python executable path. The scheduler suite uses `ETL_PHASE6_TEST_PG` with database `cx_etl_phase6_test` and `ETL_PHASE6_TEST_REDIS` pointing to an isolated Redis on a non-default loopback port. Run `npm run etl:test:agents` (or `npm.cmd run etl:test:agents` in restricted Windows PowerShell).

### Development verification and outstanding work

| Check | Result in this development environment |
| --- | --- |
| Frontend and server compilation | TypeScript checks and the Vite production build passed. |
| Reusable Phase 4 and 5 unit regressions | Ten passed, including CSV, XLS/XLSX, compressed input, graph and calendar-window coverage. Three environment-dependent tests were skipped. |
| SQL Server migrations and full scheduling regression | Pending. The isolated Redis-compatible server refused connections and a disposable SQL Server fixture was unavailable. Historical Phase 1–3 outcomes above were not rerun in this session. |
| Agent registration and execution | The PostgreSQL-backed protocol suite passed. It exercised migration reapplication, scoped tokens, rotation, revocation, concurrent claims, log replay, Windows Node.js/Python CSV processing, live masked logs, parameterized PostgreSQL writes, cancellation, lease expiry on disconnect and agent restart. It used the agent HTTP endpoints directly. BullMQ dispatch and worker recovery still require the scheduler suite. |
| MySQL data transfer | Pending. Isolated MySQL 8.0 startup failed during InnoDB undo-tablespace initialization. |
| MongoDB and OpenSearch to relational destinations | Pending. No isolated source services were available. |
| SeaweedFS, optional Docker and Linux runtime | Pending. Docker's daemon and the Linux environment were unavailable. Central CSV, Excel and compressed-file parser tests passed using local files. |
| Browser walkthrough | Pending. Chromium's renderer failed in the Windows sandbox. The production bundle compiled. |
| ET and MOI parity | Read-only source review and deployment mappings are in the operations guide. Actual ET script parity, the MOI database transformations against representative data, IVR stored-procedure parity and live InterSystems Caché access remain pending. |

## Phase 6.1 stabilization and end-to-end verification

Phase 6.1 uses disposable PostgreSQL metadata, independent Docker fixture services on loopback, and generated BullMQ queue prefixes. The installed Windows Memurai service answered a loopback PING on port 6379. A separate Memurai process launched with a different configuration never bound its isolated port and produced no readiness log. A dedicated Redis 7 container on the same isolated port answered PING and successfully ran the queue tests. This test path uses its own Redis dataset and needs no change to the installed service.

The checked-in integration suites accept `ETL_PHASE4_TEST_MSSQL_URL` for a disposable SQL Server instance on a non-default loopback port. The protocol suite accepts `ETL_PHASE6_TEST_DOCKER` with the digest-qualified Node image for the remote Docker and scoped orphan checks. Run `npm run etl:test:connectivity` against a fresh PostgreSQL fixture named `cx_etl_phase61_verify` using `ETL_PHASE61_TEST_PG`. Supply `ETL_PHASE61_TEST_MYSQL`, `ETL_PHASE61_TEST_MONGO` and `ETL_PHASE61_TEST_OPENSEARCH` for the live connector cases that are available. The MySQL and MongoDB fixture database name is `cx_etl61_fixture`. Use fresh endpoints on non-default loopback ports. Connector subtests with absent fixture addresses are reported as skipped.

The [operator walkthrough](ETL_AGENT_OPERATIONS.md#end-to-end-operator-walkthrough) covers setup, scheduling, permissions, failure recovery and the browser checks. Agent-local folders use time-based schedules. Central file triggers use the existing central staging and workflow path. Phase 6 initially shipped the ETL Settings route as a roadmap placeholder. Phase 6.2 added the administrator page while retaining deployment-controlled runtime ceilings and retention.

### Phase 6.1 test record

| Area | Observed result |
| --- | --- |
| Builds | Server TypeScript compilation, JavaScript fixture syntax checks and the isolated Vite build passed. |
| Redis and scheduling | The dedicated Redis 7 fixture passed BullMQ manual and cron dispatch, a scheduled remote agent job, a remote SQL workflow, central file intake, workflow requeue and cancellation. Recovery finalized an acknowledged remote result and refused automatic re-delivery when the prior worker's outcome was unknown. |
| Windows agent | The PostgreSQL-backed agent protocol suite passed with native Node.js and Python, parameterized SQL commit and rollback, a digest-pinned Linux Docker workload, and scoped orphan-container cleanup. It also covered project isolation, credential rotation and revocation, denial of unapproved native work, masked live logs, duplicate prevention, cancellation, disconnect and restart. |
| Linux agent | The same protocol suite passed on Linux with native Node.js and PostgreSQL SQL. SIGTERM stopped active work, reported interruption and released the state lock. The central Linux Docker sandbox suite separately verified no host mounts and declared input/output handling. Windows service-wrapper shutdown remains a deployment check. |
| MSSQL and PostgreSQL | The disposable Phase 4 and 5 suites verified PostgreSQL ↔ SQL Server transfers, fan-out and fan-in, CSV ingestion, project permissions, transactional rejection, durable receipt reuse and worker recovery. SQL Server migration and workflow/date-window tests passed. The replacement fixture checked today's repeated interval load, yesterday's reconciliation, an explicit historical range and protection against empty replacement input. |
| Storage and file formats | All eight file tests passed. The SeaweedFS test covered upload, list, guarded read, replacement rejection and multipart completion. The file suite also exercised plain CSV, XLS/XLSX, compressed CSV and ZIP using disposable samples. |
| MySQL, MongoDB and OpenSearch | The live suite verified MySQL parameter binding, commit, rollback and transfer of decoded rows to PostgreSQL. The built-in MongoDB-to-PostgreSQL and OpenSearch-to-PostgreSQL transfers returned the expected IDs and values. MySQL and MongoDB ran together, followed by OpenSearch 2.19.4 on a fresh PostgreSQL fixture. Each invocation skipped the connector cases allocated to the other invocation. |
| ETL browser pages | Authenticated Edge loaded Overview, Projects, Script Workspace, Database Connections, Runtime Environments, Object Storage, File Management, ETL Jobs, Schedules & Triggers, Workflows, Execution History, Execution Agents and Settings against the actual GraphQL resolvers. The New Job form opened, and fixture project and agent values appeared in their lists. Settings rendered its planned state. |
| Existing CX and Analytics | Authenticated CX Designer navigation loaded the workflow-groups list at `/cx-designer/workflows` and returned its list query. The Analytics dashboard route rendered and the existing dashboard and folder queries returned the two empty lists expected from disposable metadata. An embedded dashboard and chart query still need an approved development BI backend. |
| ET Ethio Telecom | The exact copy of `AACC.py` was registered as a trusted file, prepared, approved, test-run and published in the disposable project. Its job then ran on the Windows agent. An independent execution of the same source loaded the same three transformed rows from the four-row Windows-1252 CSV. Both runs recorded a successful load of three rows. The scoped sample covered duplicate removal, text encoding, previous login time and 15-minute interval calculation. |

### Open verification and initial failures

- A dedicated Redis instance replaced the refused standalone Memurai listener. A disposable Edge profile outside the restricted browser execution environment replaced Chromium after its renderer failed. The browser verified page and list behavior against real CX resolvers. Execution event delivery was checked in the agent and queue suites.
- The Windows environment treats variable names case-insensitively. The initial AACC baseline inherited CX's `PORT` and received an HTTP response during PostgreSQL negotiation. The fixture then supplied a clean set of development connection variables. No database session resulted from that failed attempt. The successful parity run used prepared, approved Python and a separate baseline database.
- The Linux test initially stalled on Windows-mounted dependency files. It passed after the fixture was unpacked on the container's Linux filesystem. The remote Docker protocol test also needed a realistic renewing worker lease while its image started. The updated fixture verifies an actual digest-pinned run and the removal of its own orphan.
- Windows refused the first OpenSearch loopback port. A separate, available loopback port resolved the bind failure. The fixture returned to service after its initial readiness timeout, and the actual OpenSearch-to-PostgreSQL transfer subsequently passed.
- The existing Java `Scheduler` and `IntervalScheduler` were reviewed. The interval jobs select a complete current-day window and replace the corresponding target rows. The verified CX fixture checks repeat current-day replacement, previous-day replacement and bounded historical recovery. Record-level parity against the original Java job, including full AACC interval and IVR stored-procedure outputs, requires a representative approved MOI development dataset and its source systems.
- InterSystems Caché remains unverified. The legacy source has a JDBC workflow, and this workstation exposed no matching ODBC driver or approved development Caché endpoint. Keep Caché separate from PostgreSQL and complete the source-side connection and transfer checks before activating MOI schedules.
- The original ET CSV.GZ loaders and any legacy Excel workflow still need their own representative parity runs. The reusable central fixture suite passed CSV.GZ and XLS/XLSX handling.
- Historical Phase 1–3 coverage is exercised by the combined integration suite. There are no separate executable Phase 1–3 suites in the current test directory. Production service shutdown, real TLS proxy configuration, benchmark and restore drills require sign-off.

Phase 6 remains open for the identified parity and deployment checks. The verified fixtures are sufficient to continue development and prepare a cutover plan. Production deployment requires separate approval.

## Phase 6.2 ETL Settings and System Administration

The CX Settings route now serves a super-admin page for creation defaults, deployment controls, and diagnostics. It reuses `etl_settings` and `audit_logs` and requires no new metadata migration. Saves and resets use a revision check and one transaction for the settings record and audit entry. Audit entries record the operator and the changed fields.

| Control | How changes take effect |
| --- | --- |
| Schedule time zone | Sets the initial value on new schedules in **Schedules & Triggers**. An explicit time zone takes precedence. Without an override, CX uses the browser time zone and direct API creation uses the CX server time zone. |
| Job execution location | The central worker is the default. A super administrator can select a non-revoked agent per project. A preference stops applying if its agent is revoked or no longer belongs to the project. |
| Runtime defaults | A new script uses the configured timeout, memory and CPU defaults within deployment ceilings. A new job uses the timeout and any supplied memory or CPU overrides. Without an override, job memory and CPU follow the script version. |
| Retries and overlap | New jobs pick up retry delay, backoff, and overlap defaults. Automatic retries apply to eligible central jobs. Existing idempotency and remote execution checks still apply. |
| Deployment controls | Scheduler registration, Redis, worker mode and concurrency, Docker policy, native allowlists, local storage roots, and log limits retain their existing deployment sources. An operator applies changes via the relevant CX or worker service. |
| Storage and retention | Registered local and S3-compatible locations have a read connectivity check. The preview counts finished runs and their eligible logs before a UTC cutoff. The preview performs no deletion. `ETL_LOG_RETENTION_DAYS` remains the existing worker log pruning policy. |

The administration API adds `etlCanManageSettings`, `etlSettings`, `etlSystemDiagnostics`, `etlStorageDiagnostic`, `etlRetentionPreview`, and `etlSaveSettings`. `etlCreationDefaults` exposes creation values to ETL managers within their project scope. Diagnostic responses have a deadline, a check timestamp, and fixed operator-facing messages. Older worker processes may report a live process without readiness until their next deployment update. Storage checks confirm read access at CX. Write access, disk capacity, and reachability from a remote agent need separate verification.

### Development verification

- The settings suite passed 9 tests with 0 failures, covering GraphQL authorization, validation, persistence across processes, revision conflicts, audit rollback, reset, creation-only defaults, sanitized diagnostic failures, local storage connectivity, and retention preview. Run `npm run etl:test:settings` from `server` with `ETL_PHASE62_TEST_PG` pointing to a fresh disposable PostgreSQL database named `cx_etl_phase62_test` on a non-default loopback port.
- The Phase 4–6 regression run passed 14 tests with 2 optional fixture skips. A separate PostgreSQL and SQL Server run passed 11 tests, including cross-engine workflow processing and the SQL Server metadata migration checks. Both used disposable test data.
- Authenticated Chrome rendered all eight Settings sections, showed timestamped diagnostics, saved an edited timeout, preserved it after reload, and reset the defaults after confirmation. A standard ETL manager was denied the page and the menu entry was hidden. Saved successful and failed database connection results displayed as **OK** and **Failed** in both Database Connections and Projects. CX Designer and Analytics routes rendered, and their list queries returned the expected empty fixture data. Browser captures are under `artifacts/etl-phase62`.
- Server and client TypeScript checks and the Vite production build passed. Vite reported large bundle chunks and a dependency directive warning.
- Read-only development queries found the existing `PostgreSQL_to_MSSQL_Job` (job 76, script 217 version 2). Schedule 17 was disabled and remained disabled. Runs 276–278 succeeded at five-minute intervals. Run 278 updated nine rows and retained 22 log lines. The destination contained nine primary-keyed rows. A fresh occurrence of this disabled schedule remains unverified for Phase 6.2.
- The optional live SeaweedFS and Linux Docker storage tests were skipped in this run. The Phase 6.2 storage probe was exercised on disposable local storage.

Phase 6 remains open for representative ET and MOI parity, development Caché connectivity, and production deployment acceptance, including recovery, service lifecycle, and backup restoration.

## File archive and operator dashboard follow-up

- Confirmed commits archive successful input files. Confirmed rollback or a recorded pre-execution failure allows failure archival after the retry policy is satisfied. Missing mandatory columns detected through trigger validation are recorded as a pre-execution failure. Uncertain database outcomes retain the input for reconciliation.
- Input archives now use the original filename directly under Processed or Failed. A collision adds a suffix before the extension. The metadata database records the execution and the chosen archive path and supports recovery of a pending move. Earlier archive paths remain valid.
- Overview uses project-scoped counts. The date range filters execution history and charts by UTC date. Inventory, live work and upcoming schedules use current metadata. Folder scans are counted separately from ETL runs. Active schedules include scheduled jobs, file scans and workflows.
- Execution Agents reports hostname when supplied by the agent, current heartbeat and status, available runtimes, configured concurrency and executions with a live lease. Central CX execution remains the default. This change requires no metadata migration.

Development verification covered 9 scheduled-file tests and 3 cross-engine and workflow tests with no failures. The broader suite reported 11 passes, no failures and 9 skips for optional fixture services. Separate PostgreSQL checks covered all three Overview schedule categories, agent lease counts and project visibility, and a storage failure that preserved the original input with an error in File History.

The December 11–17 development browser view matched 2 projects, 2 scripts, 2 jobs, 0 active schedules, 12 successful runs, 1 failed run and 2 folder scans. With the Voice WrapUp project selected at mobile width, it showed 1 project, 1 script, 1 job, 5 successful runs and 1 failed run. Chrome opened the agent setup panel and loaded 6 Historical Reports from the development catalog. Captures are under `artifacts/etl-overview`.

POC 1’s disabled schedule and both POC script versions were preserved. Execution 293 remains flagged for reconciliation because no rollback acknowledgement was recorded. The destination receipt table contained no matching row. Production deployment and infrastructure restart checks remain open.
