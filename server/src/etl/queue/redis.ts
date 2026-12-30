// Redis for the ETL scheduler: connections, the cross-process event / control bus, distributed
// locks and worker heartbeats. All keys live under etlConfig.queuePrefix (default "cx-etl") so
// they never mix with other users of the same Redis database.
import crypto from "crypto";
import os from "os";
import IORedis, { Redis, RedisOptions } from "ioredis";
import { etlConfig, redactUrl } from "../config";
import { errorText } from "../util";

const prefix = () => etlConfig.queuePrefix;
export const key = (...parts: (string | number)[]) => [prefix(), ...parts].join(":");

// Identifies this process (server or standalone worker) in locks, executions and container labels.
export const instanceId = `${os.hostname()}-${process.pid}-${crypto.randomBytes(3).toString("hex")}`.slice(0, 120);

type Role = "server" | "worker";
let role: Role = "server";
export const setProcessRole = (r: Role) => { role = r; };
export const processRole = () => role;

const connections: Redis[] = [];
let lastError = "";

// BullMQ needs maxRetriesPerRequest: null on worker connections; commands then wait while Redis
// reconnects, so callers that answer users use withTimeout().
export const createConnection = (name: string, extra: RedisOptions = {}) => {
  const conn = new IORedis(etlConfig.redisUrl, {
    maxRetriesPerRequest: null,
    enableReadyCheck: true,
    connectionName: `cx-etl-${name}`,
    retryStrategy: (times) => Math.min(times * 500, 5000),
    ...extra,
  });
  conn.on("error", (e) => {
    const msg = errorText(e);
    if (msg !== lastError) console.error(`[ETL] Redis (${redactUrl(etlConfig.redisUrl)}): ${msg}`);
    lastError = msg;
  });
  conn.on("ready", () => { lastError = ""; });
  connections.push(conn);
  return conn;
};

let shared: Redis | null = null;
export const redis = () => (shared ||= createConnection("shared"));
export const redisReady = () => !!shared && shared.status === "ready";

export const withTimeout = async <T>(p: Promise<T>, ms = 5000, what = "Redis"): Promise<T> => {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      p,
      new Promise<T>((_, reject) => { timer = setTimeout(() => reject(new Error(`${what} is not reachable (${redactUrl(etlConfig.redisUrl)})`)), ms); }),
    ]);
  } finally {
    if (timer) clearTimeout(timer);
  }
};

export const waitReady = async (ms = 8000) => {
  const r = redis();
  if (r.status === "ready") return true;
  return withTimeout(new Promise<boolean>((resolve) => r.once("ready", () => resolve(true))), ms).catch(() => false);
};

// ── Event / control bus ───────────────────────────────────────────────────────────────────────
// Live log lines and status changes travel worker → every CX server process (which forwards them
// to GraphQL subscriptions). Cancel requests travel server → every worker.
type Handler = (msg: any) => void;
let sub: Redis | null = null;
const handlers: Record<string, Handler[]> = {};

const ensureSubscriber = async () => {
  if (sub) return sub;
  sub = createConnection("bus");
  sub.on("message", (channel: string, raw: string) => {
    let msg: any;
    try { msg = JSON.parse(raw); } catch { return; }
    for (const h of handlers[channel] || []) {
      try { h(msg); } catch (e) { console.error(`[ETL] bus handler: ${errorText(e)}`); }
    }
  });
  return sub;
};

export const subscribe = async (channel: "events" | "control", handler: Handler) => {
  const ch = key("bus", channel);
  const s = await ensureSubscriber();
  if (!handlers[ch]) {
    handlers[ch] = [];
    await s.subscribe(ch);
  }
  handlers[ch].push(handler);
};

export const publish = async (channel: "events" | "control", msg: any) => {
  await redis().publish(key("bus", channel), JSON.stringify(msg));
};

// Publisher used by job runs: sends execution events over Redis so any server process can show them.
export const busPublisher = {
  publish: async (topic: string, payload: any) => {
    try {
      await publish("events", { topic, payload });
    } catch (e) {
      console.error(`[ETL] event publish failed: ${errorText(e)}`);
    }
  },
};

// ── Distributed locks (SET NX PX + token-checked renew / release) ─────────────────────────────
const RENEW = `if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("PEXPIRE", KEYS[1], ARGV[2]) else return 0 end`;
const RELEASE = `if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("DEL", KEYS[1]) else return 0 end`;

export const acquireLock = async (name: string, token: string, ttlMs = etlConfig.queue.lockTtlMs) =>
  (await redis().set(name, token, "PX", ttlMs, "NX")) === "OK";

export const renewLock = async (name: string, token: string, ttlMs = etlConfig.queue.lockTtlMs) =>
  Number(await redis().eval(RENEW, 1, name, token, String(ttlMs))) === 1;

export const releaseLock = async (name: string, token: string) => Number(await redis().eval(RELEASE, 1, name, token)) === 1;

export const lockOwner = (name: string) => redis().get(name);

// Lock values are "<instanceId>|<executionId>". A lock whose owner process is no longer alive
// (crash / kill: no heartbeat) is taken over instead of waiting for its TTL.
export const lockToken = (executionId: number) => `${instanceId}|${executionId}`;
export const lockExecution = (owner: string | null) => (owner && owner.includes("|") ? Number(owner.split("|")[1]) || null : null);

export const acquireOrTakeOver = async (name: string, token: string, ttlMs = etlConfig.queue.lockTtlMs) => {
  if (await acquireLock(name, token, ttlMs)) return true;
  const owner = await lockOwner(name);
  if (owner === token) return renewLock(name, token, ttlMs);
  if (owner && owner.includes("|") && !(await instanceAlive(owner.split("|")[0]))) {
    await releaseLock(name, owner); // compare-delete: only if still held by the dead owner
    return acquireLock(name, token, ttlMs);
  }
  return false;
};

// Renews held locks every TTL/3 until released. If a renewal finds a lock gone (Redis restarted,
// or the process was paused longer than the TTL), onLost is called once.
export class LockSet {
  private held: string[] = [];
  private timer: NodeJS.Timeout | null = null;
  private lostReported = false;
  constructor(private token: string, private onLost?: (name: string) => void) {}

  adopt(names: string[]) {
    for (const n of names) if (!this.held.includes(n)) this.held.push(n);
    if (this.timer) return;
    const every = Math.max(1000, Math.floor(etlConfig.queue.lockTtlMs / 3));
    this.timer = setInterval(() => {
      for (const name of this.held) {
        renewLock(name, this.token).then((ok) => {
          if (!ok && !this.lostReported) { this.lostReported = true; this.onLost?.(name); }
        }).catch(() => undefined);
      }
    }, every);
    this.timer.unref?.();
  }

  async releaseAll() {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    const names = this.held.splice(0);
    for (const n of names) await releaseLock(n, this.token).catch(() => undefined);
  }
}

// ── Worker / server liveness ──────────────────────────────────────────────────────────────────
let heartbeat: NodeJS.Timeout | null = null;

export const startHeartbeat = (workerRunning: () => boolean = () => false) => {
  if (heartbeat) return;
  const beat = () => {
    const activeWorker = workerRunning();
    return redis().set(key("instance", instanceId), JSON.stringify({ role, pid: process.pid, host: os.hostname(),
      at: new Date().toISOString(), workerRunning: activeWorker, workerConcurrency: activeWorker ? etlConfig.queue.workerConcurrency : null,
    }), "PX", etlConfig.queue.heartbeatSec * 3000).catch(() => undefined);
  };
  void beat();
  heartbeat = setInterval(beat, etlConfig.queue.heartbeatSec * 1000);
  heartbeat.unref?.();
};

export const instanceAlive = async (id: string | null | undefined) => {
  if (!id) return false;
  if (id === instanceId) return true;
  return (await redis().exists(key("instance", id))) === 1;
};

export const liveInstances = async (signal?: AbortSignal) => {
  const out: { id: string; role: string; host: string; pid: number; at: string; workerRunning?: boolean; workerConcurrency?: number | null }[] = [];
  let cursor = "0";
  do {
    signal?.throwIfAborted();
    const [next, keys] = await redis().scan(cursor, "MATCH", key("instance", "*"), "COUNT", 200);
    cursor = next;
    for (const k of keys) {
      signal?.throwIfAborted();
      const raw = await redis().get(k);
      if (!raw) continue;
      try { out.push({ id: k.slice(key("instance", "").length), ...JSON.parse(raw) }); } catch { /* ignore */ }
    }
  } while (cursor !== "0");
  return out;
};

export const closeRedis = async () => {
  if (heartbeat) clearInterval(heartbeat);
  heartbeat = null;
  await redis().del(key("instance", instanceId)).catch(() => undefined);
  for (const c of connections.splice(0)) c.disconnect();
  shared = null;
  sub = null;
};
