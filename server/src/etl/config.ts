import path from "path";

// ETL Scheduler configuration. Everything comes from the server environment (.env);
// no credentials or client-specific values are hard-coded here.

const bool = (value: string | undefined, fallback: boolean) =>
  value === undefined || value === "" ? fallback : !["false", "0", "no", "off"].includes(value.trim().toLowerCase());

// Semicolon- or newline-separated list (paths may contain ':' on Windows and ',' anywhere).
const list = (value: string | undefined) => String(value || "").split(/[;\r\n]+/).map((v) => v.trim()).filter(Boolean);

const int = (value: string | undefined, fallback: number) => {
  const n = Number(value);
  return Number.isFinite(n) && n > 0 ? Math.floor(n) : fallback;
};

export const etlConfig = {
  enabled: bool(process.env.ETL_ENABLED, true),

  // Redis for BullMQ. DB 0 is reserved for the ETL scheduler (Superset uses 1-4, see superset/docker-compose.yml).
  redisUrl: process.env.ETL_REDIS_URL || process.env.REDIS_URL || "redis://127.0.0.1:6379/0",
  queuePrefix: process.env.ETL_QUEUE_PREFIX || "cx-etl",

  // Docker Engine API, used by the server only (never exposed to browsers).
  // Empty = platform default (Windows named pipe / /var/run/docker.sock), or DOCKER_HOST if set.
  dockerSocket: process.env.ETL_DOCKER_SOCKET || "",
  // How a script container reaches services on the Docker host (replaces localhost in connections).
  dockerHostGateway: process.env.ETL_DOCKER_HOST_GATEWAY || "host.docker.internal",
  runtimeImages: {
    python: process.env.ETL_PYTHON_IMAGE || "python:3.12-slim",
    node: process.env.ETL_NODE_IMAGE || "node:22-alpine",
  },
  // Base images a runtime may use. Default: official python / node images only.
  allowedBaseImages: new RegExp(process.env.ETL_ALLOWED_BASE_IMAGES || "^(python|node):[0-9][0-9A-Za-z._-]*$"),
  runtimeImagePrefix: process.env.ETL_RUNTIME_IMAGE_PREFIX || "cx-etl-runtime",

  // Sandbox limits for one execution container.
  limits: {
    defaultTimeoutSec: int(process.env.ETL_RUN_TIMEOUT_SEC, 300),
    maxTimeoutSec: int(process.env.ETL_RUN_MAX_TIMEOUT_SEC, 3600),
    defaultMemoryMb: int(process.env.ETL_RUN_MEMORY_MB, 512),
    maxMemoryMb: int(process.env.ETL_RUN_MAX_MEMORY_MB, 4096),
    defaultCpus: Number(process.env.ETL_RUN_CPUS) > 0 ? Number(process.env.ETL_RUN_CPUS) : 1,
    maxCpus: Number(process.env.ETL_RUN_MAX_CPUS) > 0 ? Number(process.env.ETL_RUN_MAX_CPUS) : 4,
    pids: int(process.env.ETL_RUN_PIDS, 256),
    validateTimeoutSec: int(process.env.ETL_VALIDATE_TIMEOUT_SEC, 60),
    buildTimeoutSec: int(process.env.ETL_BUILD_TIMEOUT_SEC, 1800),
  },
  maxConcurrentRuns: int(process.env.ETL_MAX_CONCURRENT_RUNS, 3),
  maxLogLines: int(process.env.ETL_MAX_LOG_LINES, 20000),
  maxLineLength: int(process.env.ETL_MAX_LOG_LINE_LENGTH, 4000),
  maxScriptBytes: int(process.env.ETL_MAX_SCRIPT_BYTES, 1024 * 1024),

  // Native execution (Phase 2.1): runs scripts with interpreters on the CX host instead of Docker.
  // OFF by default. Only interpreters listed here can be registered, and trusted scripts / working
  // directories must be inside the allowed folders. These values come from the server .env only.
  native: {
    enabled: bool(process.env.ETL_NATIVE_ENABLED, false),
    executables: list(process.env.ETL_NATIVE_EXECUTABLES),
    allowedDirs: list(process.env.ETL_NATIVE_ALLOWED_DIRS),
    // Where the server keeps venvs, node_modules folders and per-run work folders.
    root: process.env.ETL_NATIVE_ROOT || path.resolve(process.cwd(), "storage", "etl-native"),
    // pip / npm installs while preparing an environment (not during runs).
    installTimeoutSec: int(process.env.ETL_NATIVE_INSTALL_TIMEOUT_SEC, 1800),
  },

  // Phase 3: jobs and schedules on BullMQ (Redis). The metadata DB stays the source of truth;
  // BullMQ job schedulers are re-created from it at every start.
  queue: {
    // Scheduling on/off for this server (manual runs and schedules need Redis).
    schedulerEnabled: bool(process.env.ETL_SCHEDULER_ENABLED, true),
    // Run a worker inside the CX server process. Set false when a separate `npm run etl:worker` process runs jobs.
    workerEmbedded: bool(process.env.ETL_WORKER_EMBEDDED, true),
    // Jobs one worker process runs at the same time (different ETL jobs; one job never overlaps itself).
    workerConcurrency: int(process.env.ETL_WORKER_CONCURRENCY, 3),
    // Shortest allowed schedule interval (custom cron with a seconds field included).
    minIntervalSec: int(process.env.ETL_SCHEDULE_MIN_INTERVAL_SEC, 60),
    // Distributed job / target-table locks: TTL, renewed every TTL/3 while the run is alive.
    lockTtlMs: int(process.env.ETL_LOCK_TTL_MS, 30000),
    // How often a run waiting for a lock (overlap policy 'queue' or a busy target table) checks again.
    lockRetryMs: int(process.env.ETL_LOCK_RETRY_MS, 5000),
    // Default grace period for a late (missed) schedule occurrence before the missed-schedule policy applies.
    missedGraceSec: int(process.env.ETL_MISSED_GRACE_SEC, 300),
    // Finished BullMQ jobs kept in Redis (history itself is kept in the metadata DB).
    keepFinished: int(process.env.ETL_QUEUE_KEEP_FINISHED, 500),
    // Worker liveness heartbeat (used by restart recovery to tell live workers from dead ones).
    heartbeatSec: int(process.env.ETL_WORKER_HEARTBEAT_SEC, 10),
  },

  healthTimeoutMs: int(process.env.ETL_HEALTH_TIMEOUT_MS, 3000),
};

// URL without the password, for display.
export const redactUrl = (url: string) => {
  try {
    const u = new URL(url);
    if (u.password) u.password = "***";
    if (u.username) u.username = "***";
    return u.toString();
  } catch {
    return "(invalid URL)";
  }
};

export const logRetentionDays = () => {
  const days = Number(process.env.ETL_LOG_RETENTION_DAYS);
  return Number.isInteger(days) && days > 0 && days <= 3650 ? days : null;
};
