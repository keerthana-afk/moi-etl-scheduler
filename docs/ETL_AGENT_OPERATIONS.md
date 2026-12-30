# ETL execution agents and production setup

## Architecture

CX authenticates operators through its existing GraphQL permissions and project access rules. Jobs and scheduled occurrences use the BullMQ worker. The worker checks the project, published version, validation, runtime approval, connections, schedule and job and target locks. It invokes the existing executor for central jobs. For an agent job, it creates a metadata record keyed by the CX execution ID and encrypts the approved script snapshot and run settings. The outbound agent authenticates to CX over HTTPS and claims work with a per-execution lease. The agent needs access to CX and the data endpoints assigned to its jobs.

An execution can be claimed once. A failed claim response, duplicate delivery or process restart cannot launch that execution again. The agent renews its lease through run updates and stops local execution when renewal fails. CX reconciles acknowledged results after a worker restart and records an interrupted outcome for a missing result. Log batch numbers prevent duplicate writes after a lost acknowledgement. CX preserves its execution history and publishes live logs over the existing Redis event channel and GraphQL subscription. CX encrypts connection credentials and secret script variables. Both sides mask configured secret values in logs.

## Install and provision

1. Install CX with its locked dependencies and back up metadata. Apply `20261222000001-etl-execution-agents.js` through the normal migration launcher. Start CX and an ETL worker with the same ETL encryption and queue settings.
2. Expose `/etl-agents/v1/` through an HTTPS reverse proxy. Set CX's `ETL_AGENT_TLS_PROXY_IP` to the proxy's direct peer IP. Configure the proxy to overwrite `X-Forwarded-Proto` with the verified scheme, omit authorization headers and request bodies from logs, limit requests and keep CX's backend port private. Install the internal CA on the agent if applicable and use `NODE_EXTRA_CA_CERTS` to supply its PEM chain. Both processes support `ETL_AGENT_LOOPBACK_HTTP=true` for development on loopback. Leave it unset in production.
3. In **ETL Scheduler → Execution Agents**, a super administrator registers an agent in one project and sets the maximum concurrency from 1 to 16. Copy the one-time token into the agent service secret store as `ETL_AGENT_TOKEN`. Register a new identity when changing projects. Drain active work before rotating or revoking a credential.
4. Install Node 22 and a copy of the CX server source and locked dependencies on the agent host. From the server folder run `npm ci`. Configure a dedicated low-privilege service account and directory ACLs. The agent starts independently of the CX server itself.

Example for Windows. Substitute the script and runtime IDs from CX and give the service account access to the specified folders.

```json
{
  "url": "https://cx.example.test/etl-agents/v1",
  "stateDirectory": "C:/CX-Agent/state",
  "concurrency": 2,
  "native": true,
  "sql": true,
  "directories": {
    "scripts": "C:/CX-Agent/approved",
    "incoming": "D:/ETL-Test/incoming",
    "processed": "D:/ETL-Test/processed",
    "errors": "D:/ETL-Test/errors"
  },
  "runtimes": {
    "17": { "mode": "venv", "language": "python", "executable": "C:/CX-Agent/venv/Scripts/python.exe" },
    "18": { "mode": "native", "language": "node", "executable": "C:/Program Files/nodejs/node.exe" }
  },
  "scripts": {
    "54": {
      "file": "C:/CX-Agent/approved/AACC.py",
      "folders": { "INPUT_FOLDER": "incoming", "PROCESSED_FOLDER": "processed", "ERROR_FOLDER": "errors" },
      "connectionVariables": {
        "database": "ETL_CONN_DEST_DATABASE",
        "user": "ETL_CONN_DEST_USER",
        "password": "ETL_CONN_DEST_PASSWORD",
        "host": "ETL_CONN_DEST_HOST",
        "port": "ETL_CONN_DEST_PORT"
      }
    }
  }
}
```

On Windows, test interactively from the server folder with `npm.cmd run etl:agent -- C:/CX-Agent/agent.json`. Configure your approved service wrapper with the same working directory and dedicated service account. Give the agent time to stop active work before forced termination. Protect the token, state, runtime binaries and approved scripts with NTFS ACLs.

On Linux, use paths such as `/var/lib/cx-agent` and `/opt/cx-agent/venv/bin/python`. Example systemd service settings:

```ini
[Service]
User=cx-agent
Group=cx-agent
WorkingDirectory=/opt/cx-agent/server
EnvironmentFile=/etc/cx-agent/credentials
ExecStart=/usr/bin/node -r ts-node/register/transpile-only src/etl/agents/agent.ts /etc/cx-agent/agent.json
Restart=on-failure
TimeoutStopSec=30
NoNewPrivileges=true
```

The agent reports detected runtime versions, Docker status, SQL opt-in and folder aliases. CX marks the agent offline after 30 seconds without a heartbeat. The lower of the agent and CX limits controls simultaneous work. An offered execution has up to five minutes to be claimed. A job picked up while its agent is offline waits for up to five minutes.

## Runtime, connections and script deployment

- Native Python, venv and Node require `"native": true` locally and a CX version approved for native execution. Keep native execution disabled by default. Map each CX runtime ID to a locally installed interpreter. Install the approved, pinned dependencies before running the job. Native Node runtimes can set `modules` to the absolute path of their preinstalled `node_modules`. Python profiles can use an approved working directory for reviewed local imports. Native scripts run with the agent account's OS permissions. Use a dedicated account and host trust boundary and restrict egress and filesystem permissions.
- Docker is optional. To enable it, set `"docker": true` and map a Docker runtime ID to an installed image by digest with `"mode": "docker"` and the correct language. The reused sandbox applies resource limits, drops capabilities and disables networking. It mounts no host folders. Use an approved native runtime or SQL execution for connections to databases. [Docker none network](https://docs.docker.com/engine/network/drivers/none/)
- SQL requires `"sql": true`. Select a project connection of the actual engine, using a hostname reachable from the agent. Enable database TLS and scoped source and target users. Validate and publish through Script Workspace. For a destination reachable only by the agent, validate and publish against an equivalent development database and override the connection in the job. Bind values with `{{name}}`. Test rollback and commit. MySQL DDL can commit implicitly. Check stored procedures for internal transaction handling and side effects.
- Save and validate source in **Script Workspace**, save a version, approve native execution if applicable and publish. Use a matching development validation runtime on CX. The optional local script path in the agent profile checks that the local entry matches the approved fingerprint. Execution uses the immutable snapshot. Local sidecars and dependencies require independent review. Working directories and folder aliases must resolve within configured agent directories.
- In **ETL Jobs**, choose the script version, connections, parameters, timeout, overlap policy and execution location. Set target-table names to reuse the existing write locks. In **Workflows**, a script or job step can run on a project agent. Job steps can inherit the job location. Built-in transfers, file imports, validation and archive execute centrally. Schedule agent-local file scans by time through **Schedules & Triggers**. Central Storage and file arrival triggers use existing central staging.
- Emit `ETL_METRICS {"extracted":50,"inserted":45,"updated":5}` on stdout to report counts. See **Execution History** for results and logs. Review the destination and receipts before retrying an interrupted execution. Remote executions use review and manual retry instead of automatic retries.

## ET project integration

Reviewed the existing ET Reports source, including AACC's Windows-1252 CSV reader and psycopg2 load, and IVR and SMS readers for UTF-16 and compressed CSV. Prepare a disposable validation copy with the same interpreter version and the required pinned packages, such as pandas, python-dotenv, psycopg2 and tenacity. Install the approved Excel reader for the specific script and workbook format. Retain the existing transforms, encodings, folder handling, schemas and unique keys.

Register the entry path under the local profile for its CX script ID and match the published fingerprint. Map the source, processed and error folders to approved aliases. Map existing environment variable names to the encrypted project connection aliases, as shown above. Use a development database and keep production dotenv files out of the validation workspace. Compare row counts, content and file moves for representative CSV, Excel and compressed CSV inputs, replay one file and inject a database failure. Production compatibility remains unverified.

## MOI project integration

Reviewed the CustJourneyRept Java scheduler, interval implementation, database movement code and IVR summary procedure runner. Use matching development schemas and preserve source-specific mappings, timezone, load ordering, duplicate keys and date boundaries when configuring adapters and jobs.

| Legacy operation | CX development setup |
| --- | --- |
| Call Reason Details and eCSRStat, every five minutes | Configure separate jobs at `*/5 * * * *`. Use the reviewed source queries and per-load reconciliation rules. |
| AACC interval tables, every fifteen minutes | Map iSkillsetStat, iActivityCodeStat, iAgentPerformanceStat, iAgentBySkillsetStat and iApplicationStat independently. Use `*/15 * * * *` and the same timestamp columns. |
| Current-day replacement and previous-day reconciliation | Use Phase 5 calendar windows when the source engine is supported or a published adapter with equivalent behavior. Validate staging and replace in one transaction with matching half-open boundaries. |
| Daily, weekly and monthly processing | Configure the legacy site times and dependencies. The reviewed weekly branch runs on Sunday and selects the prior Sunday. The monthly branch runs on day one and selects day one of the preceding month. Compare end-of-period runs, timezone transitions and late arrivals. |
| Historical date-range recovery | Use an unscheduled workflow with explicit bounds and the same target locks as scheduled writes. Compare the expected row totals and retain a receipt alongside the committed data. |
| IVR summary | Publish an MSSQL script with the five bound arguments and the procedure order used by IVRSummaryService, `sp_IVRSumaryReport` followed by `sp_IVRSumaryReport_VDN` when enabled. Test copies of the procedures and compare result counts and rollback behavior. |

Use the following adapter with disposable copies of the IVR procedures. Pass the Java-equivalent procedure bounds explicitly and run both calls in the same SQL script step, with the commit option controlled by the validation plan. The Java interval reconciliation reloads yesterday for the five shared interval tables. Keep that separate from the other AACC daily loads, which use the legacy insert-only path.

```sql
DECLARE @windowStart datetime2 = {{window_start}};
DECLARE @windowEnd datetime2 = {{window_end}};
DECLARE @sourceDatabase sysname = {{source_database}};
DECLARE @targetDatabase sysname = {{target_database}};
DECLARE @sourceTable sysname = {{source_table}};
DECLARE @includeVdn bit = {{include_vdn}};

EXEC dbo.sp_IVRSumaryReport @windowStart, @windowEnd, @sourceDatabase, @targetDatabase, @sourceTable;
IF @includeVdn = 1
    EXEC dbo.sp_IVRSumaryReport_VDN @windowStart, @windowEnd, @sourceDatabase, @targetDatabase, @sourceTable;
```

InterSystems Caché and PostgreSQL are distinct database types. The Java source uses InterSystems JDBC and includes a vendor driver JAR. Use a site-approved, bitness-matched Caché ODBC driver with a pinned Python adapter or use an approved JDBC bridge. The JDBC connection form is `jdbc:Cache://host:port/namespace`. Keep a read-only Caché identity separate from the PostgreSQL or MSSQL target identity. Verify a TLS connection, namespace access and a read-only query against a development Caché endpoint before parity testing. The CX connection catalog has no built-in Caché adapter. A live Caché connection is unverified. [InterSystems JDBC connections](https://docs.intersystems.com/latest/csp/docbook/DocBook.UI.Page.cls?KEY=BGJD_connecting)

## Operations and recovery

### Initialize or resume Incremental Upsert

1. Open the Database Transfer step. Select **Incremental Upsert** and the destination's primary key or an active unique key. Map every key column. Use the same stable business key in each source mapping.
2. Choose an integer or timestamp source watermark that the source updates on every insert and edit. For timestamps with a time zone, CX compares UTC instants. CX treats timestamps without a time zone as UTC wall-clock values. A missing or invalid watermark rolls back the run.
3. Set a lookback that covers expected late arrivals. The timestamp default is 300 seconds. Integer watermarks default to zero units. Every run includes the lower boundary, so rows with the same watermark can still be picked up. Replayed rows count as extracted. CX skips destination writes when the mapped values already match.
4. Switching an existing step from **Incremental watermark** to **Incremental Upsert** starts a separate checkpoint. The first run reads the full source, updates existing keys, and inserts missing keys. It does not delete target-only rows or change the legacy checkpoint. Review compatibility and test with a disposable target before running against an existing destination. The one-million-row transaction limit still applies.
5. Inspect the destination metrics and watermark in the run details and execution log. After a failure, fix the cause and use **Retry step**. The next attempt checks the destination receipt and resumes from the last committed checkpoint. If older records were backdated beyond the lookback, widen it to include them. Adjusting the lookback keeps the existing checkpoint. Use a separately reviewed full-source upsert when the needed replay is larger than the incremental window.

Incremental Upsert uses the existing PostgreSQL and SQL Server destination drivers. MongoDB and OpenSearch remain supported source drivers. Late changes outside the replay window require reconciliation. Source deletions require a separate reconciliation process.

- Drain agents before service updates and review interrupted writes before retrying. Use transaction receipts, stable run IDs, target audit rows and idempotent upserts or window replacement. Restarted agents sweep their own orphaned Docker containers. Keep Docker endpoints and execution accounts on their intended trust boundaries.
- Use `ETL_LOG_RETENTION_DAYS` on workers to prune old logs for finished runs. It defaults to preserving logs. History and lease records remain. Set lifecycle policies separately for archives and object storage. Scope cleanup to owned work directories. Review native work folders after a crash.
- Evaluate a dedicated Redis deployment with AOF, `appendfsync everysec`, durable storage, Redis ACLs, RDB or other backups, and a restore exercise. Shared Redis configuration changes require separate approval. [Redis persistence](https://redis.io/docs/latest/manual/persistence/)
- Back up CX metadata, object storage and configuration. Store the ETL encryption key securely and separately. Restore off-network with scheduling disabled. Verify destination state for active runs and reissue credentials before controlled reconnect.
- For missing heartbeats, check CA trust, reverse-proxy scheme, endpoint path and token status. For runtime errors, check local capability reporting and the runtime ID mapping. For an entry path checksum mismatch, restore the reviewed source or publish and approve its successor.

## Production approval checklist

- Verify TLS, proxy restrictions, rotation, project access, least-privilege accounts, dependency pins and default-disabled native execution.
- Complete the development test matrix, reconcile ET and MOI outputs and confirm the approved Caché connector against a real development endpoint.
- Exercise Windows and Linux service shutdown and recovery, Redis restart and restore, cancellation, Docker cleanup, retention and transaction replay.
- Verify backup restoration, log access, alerting and rollback, and record the approved owner for the cutover.
- Obtain separate approval before connecting to production data, activating a replacement schedule or changing shared infrastructure.

## End-to-end operator walkthrough

Use a disposable CX environment with its own metadata database, storage location, Redis instance or queue prefix, and an empty sample database target. Use one ETL administrator and a second user outside the project to exercise the permission checks.

1. Open **Overview** and confirm metadata and Redis health. Confirm which runtimes and storage services the environment can reach before choosing a job location.
2. Create a **Project** and grant the development role access. Sign in as the second user and confirm that the project and its jobs are absent and their direct detail requests are denied.
3. In **Database Connections**, save separate least-privilege source and target credentials. Run **Test connection**. For an agent target, confirm that the same address is reachable from the agent host.
4. In **Runtime Environments**, prepare the approved interpreter or sandbox image and its dependencies. Keep native execution disabled for hosts that do not need it. Use an isolated agent account and approve native versions individually.
5. In **Object Storage**, add a disposable bucket prefix or an approved central folder. In **Files**, upload a sample, list it, preview it and verify that traversal and a repeated upload are denied. Set central file-event triggers on this storage. Agent-local folders are scanned by time-based jobs.
6. In **Script Workspace**, save or register the script and validate its version. Approve native execution if applicable, complete a successful test run against disposable data and then publish. Pin the approved version for a parity test. Check that its source fingerprint and local agent copy agree.
7. In **Execution Agents**, register the project agent, start its process with the disposable credential and confirm that its heartbeat, runtime list, folder aliases and concurrency are reported. Verify that a credential from another project cannot claim the run.
8. In **ETL Jobs**, choose the version, runtime, connection aliases, target locks and execution location. Run the job and inspect its result. Create a schedule in **Schedules & Triggers** and check that one occurrence produces one execution. Create a separate central file trigger and verify that it consumes a sample only once.
9. In **Workflows**, add an intake or transfer and a downstream script, connect success or failure branches, and exercise both paths with valid and rejected rows. Check the destination count and receipt after retrying a failed step.
10. In **Execution History**, open each run and check timestamps, runtime, status, redacted live logs, row counts and retry behavior. Cancel a slow job. Disconnect an agent after pickup and reconcile the target before any manual retry.
11. Open **Settings** as a super administrator. Check the creation defaults, labelled deployment controls, and refresh diagnostics. Verify the queue and worker readiness independently. Use a disposable registered storage location to check connectivity and preview retention with a date containing finished fixture runs.
12. Open an existing disposable **CX Designer** workflow group and the **Analytics** dashboard list. Confirm that authenticated navigation and the corresponding list queries work. If an approved development BI backend is available, verify a sample chart from the same instance.

Record each environment, route, credential role, input fingerprint, observed data result and failed check. A successful page render is distinct from a passed write, schedule, worker recovery or database parity test.

## Scheduled file processing

In **Schedules & Triggers → File triggers**, pick the project, its storage location, and a published central job. Set **Scheduled file processing** and choose a frequency and time zone. For a local root of `D:\VoiceWrapUp`, use `Input`, `Processed`, and `Failed` as relative folder values. A daily schedule with hour `2`, minute `0`, and timezone `Asia/Kolkata` starts the scan at 02:00 in Kolkata. The scan observes the stability interval before staging input. Temporary upload extensions are excluded. Producers that write directly into the incoming folder should upload under a temporary name and rename after completion.

For Python and Node.js loads, report `ETL_METRICS {"transaction":"committed"}` only after the destination commits. Before failing, report `ETL_METRICS {"transaction":"rolled_back"}` only after rollback is confirmed, or `ETL_METRICS {"transaction":"not_started"}` only if no destination transaction or write was attempted. With **Validate source columns** enabled, CX records a missing mandatory column as a pre-execution rejection and applies the failure policy immediately. A successful exit can serve as confirmation when **Successful exit confirms committed load** is enabled and the script exits successfully only after commit. SQL runs with commit enabled use the database driver's transaction result. A worker interruption, timeout, or missing outcome leaves the source for reconciliation. Manual Workspace tests use temporary copies.

Use **Move**, **Copy**, or **Keep in Input** independently for success and failure. New archives go directly into the configured Processed or Failed folder with the source filename. A collision adds a file-run suffix before the extension. File History records the archive path, execution ID and any movement error. CX verifies the archived bytes before removing a source. Local moves use a recoverable quarantine file. S3 moves require a successful conditional-deletion probe on the registered endpoint and delete permission on the scoped prefix. Copy works where conditional deletion is unavailable. Move is unavailable for direct native directory intake. An enabled downstream workflow that references the intake retains the original for downstream steps. Failed script runs are archived after retries are exhausted and the outcome is known safe. Use **Needs reconciliation** to review uncertain transaction outcomes and **Archive failed** to review a terminal storage error.

The trigger list shows the previous scan, next scheduled scan, and latest file execution. File Management shows each file's movement status and destination. Empty scheduled scans record **No files available** in Execution History. Agent-local intake continues to use a time-based agent job. Central Object Storage file triggers use the central Docker or approved native runtime.

## Phase 6.2 administrator settings

1. Open **ETL Scheduler → Settings** as a CX super administrator with ETL access. Set defaults for new scripts, jobs, and schedules. Agent preferences select an agent within the project. When an agent is revoked, new jobs in that project default to the central worker.
2. Save the changes. CX records the setter and changed fields in **Audit Logs**. If another administrator saved first, reload the latest settings before reapplying your edits. **Reset to Defaults** clears stored overrides after confirmation. Changes affect newly created records, and running executions continue with their own settings.
3. Check **Redis and workers** and **System diagnostics**. A live server heartbeat alone is insufficient for worker readiness. A worker process on an older deployment may lack readiness information. **Offline** means a check detected an unreachable service or absent worker. **Degraded** indicates a partial problem. **Unavailable** covers timeout, an unconfigured dependency, or inability to determine the state. Each response includes its check time.
4. Review deployment controls on the relevant service. `ETL_ENABLED`, `ETL_SCHEDULER_ENABLED`, `ETL_REDIS_URL`, `ETL_WORKER_EMBEDDED`, `ETL_WORKER_CONCURRENCY`, the `ETL_RUN_*` ceilings, Docker settings, and `ETL_NATIVE_*` allowlists remain in deployment configuration. Apply reviewed changes through the usual service deployment process. The page has no infrastructure controls.
5. Register local or SeaweedFS / S3 storage through **Object Storage**. In **Settings**, select a registered location and use **Check connectivity** to test read access from CX. Worker-staged files use `ETL_INPUT_DIR` and `ETL_OUTPUT_DIR`. For Docker these resolve to `/work/input` and `/work/output`. Archived run files use the `output/<execution ID>/<attempt>` prefix. Agent-local paths remain in the agent configuration.
6. Under **Logs and retention**, preview the number of finished executions and eligible log lines older than the selected UTC date. The existing `ETL_LOG_RETENTION_DAYS` variable is evaluated by workers. Review it on every worker deployment before enabling or changing automatic log pruning. Execution history and agent leases remain retained.

For the development PostgreSQL-to-MSSQL POC, the existing five-minute schedule was disabled during Phase 6.2 verification. Read-only checks verified three consecutive historical successes, 22 log lines on the latest run, and nine primary-keyed destination rows. The disposable PostgreSQL-to-SQL Server workflow regression passed independently. Leave the original schedule disabled until explicitly approved for another live occurrence.

Authenticated Chrome verified the eight Settings sections, save and reload, confirmed reset, and manager access denial. The connection badges showed **OK** and **Failed** on a disposable project in both Database Connections and Projects. The local storage probe and retention preview passed backend fixture checks. Live SeaweedFS and Linux Docker storage remain separate acceptance checks for the Phase 6.2 environment.

## Phase 6.1 project acceptance checks

### ET Ethio Telecom AACC pilot

1. Copy the reviewed `AACC.py` into an approved development script folder. Leave the original unchanged. Prepare a separate Python environment with pandas, psycopg2, python-dotenv and tenacity. The pilot used versions 2.3.3, 2.9.11, 1.1.1 and 9.1.2 respectively.
2. Create two empty PostgreSQL development databases with matching `ethio."eAgentLoginStat"` and `ethio."DataMovementLog"` test schemas. Prepare distinct input, processed and error folders for the baseline and CX agent. Configure those aliases in the agent profile and map its connection variables as in the Windows example.
3. Place equivalent Windows-1252 `eAgentLoginStat_20261215.csv` samples in the baseline and agent folders. The pilot used four input records, including one exact duplicate, two login times for one test agent and one for another. Run the baseline with the disposable database connection. On Windows, clear inherited aliases that differ only in case, such as an application `PORT` and the legacy database `port`, before launching it.
4. Register the file in CX, prepare the interpreter, save and validate the version, approve native execution, run a test against disposable data, publish the version and create an agent job. Reserve a separate preview folder or reset the disposable preview data before comparing the agent output.
5. Compare the ordered target rows and the movement audit. Both pilot runs loaded three rows. For the test agent's 10:23 login, both preserved the previous login at 10:01 and produced the 10:15 interval bucket. The other agent kept a null previous login, and the Windows-1252 text survived unchanged. The job moved the CSV to the processed folder with no error file.

The central parser tests verified CSV.GZ and Excel inputs separately. Add representative samples and disposable target schemas for each actual legacy loader before claiming equivalent ET results for those formats.

### MOI acceptance gate

Use the Java scheduler mappings above to make the same read windows and ordered target row extracts available to both implementations. A safe dry run uses a copy of the source data, the same configured timezone, two disposable targets and scheduled writes disabled. Compare actual row counts, values, transaction outcomes and the interval boundary at midnight. Then cover yesterday's reconciliation, a multi-day recovery window, a repeated interval refresh and the IVR summary procedures. The Phase 6.1 synthetic replacement tests cover the CX side of those windows. Obtain an approved development Caché source and the relevant Java inputs and target schema before signing off the parity check.
