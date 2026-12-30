import fs from "fs";
import net from "net";
import models from "../models";
import { ETL_MODEL_NAMES } from "../models/etl/etl-models";
import { etlConfig, redactUrl } from "./config";
import { docker, imageExists } from "./docker/sandbox";

export type CheckStatus = "ok" | "warning" | "error" | "not_configured";

export interface HealthCheck {
  key: string;
  label: string;
  status: CheckStatus;
  message: string;
  details?: Record<string, unknown>;
  latencyMs?: number;
}

const timed = async (fn: () => Promise<Omit<HealthCheck, "latencyMs">>): Promise<HealthCheck> => {
  const started = Date.now();
  const result = await fn();
  return { ...result, latencyMs: Date.now() - started };
};

const errorText = (e: any) => String(e?.message || e || "Unknown error").slice(0, 300);

// ---------- metadata database ----------
export const checkMetadata = () =>
  timed(async () => {
    const results = await Promise.allSettled(ETL_MODEL_NAMES.map((name) => {
      const model = models[name];
      return model.findOne({ attributes: [model.primaryKeyAttribute], raw: true });
    }));
    const missing = ETL_MODEL_NAMES.filter((_, i) => results[i].status === "rejected");
    if (missing.length === ETL_MODEL_NAMES.length) {
      return {
        key: "metadata", label: "Metadata database", status: "error",
        message: "ETL metadata tables are not available. Restart the CX server to apply migrations.",
        details: { error: errorText((results[0] as PromiseRejectedResult).reason) },
      };
    }
    if (missing.length) {
      return { key: "metadata", label: "Metadata database", status: "error", message: `Missing tables for: ${missing.join(", ")}` };
    }
    return {
      key: "metadata", label: "Metadata database", status: "ok",
      message: `${ETL_MODEL_NAMES.length} ETL metadata tables available`,
    };
  });

// ---------- Redis (BullMQ backend) ----------
// Minimal RESP PING so Phase 1 needs no Redis client dependency (BullMQ arrives in Phase 3).
const redisPing = (url: string, timeoutMs: number) =>
  new Promise<string>((resolve, reject) => {
    const u = new URL(url);
    const db = u.pathname.replace("/", "") || "0";
    const commands: string[][] = [];
    if (u.password) commands.push(u.username ? ["AUTH", decodeURIComponent(u.username), decodeURIComponent(u.password)] : ["AUTH", decodeURIComponent(u.password)]);
    commands.push(["SELECT", db], ["PING"]);
    const payload = commands.map((c) => `*${c.length}\r\n${c.map((a) => `$${Buffer.byteLength(a)}\r\n${a}\r\n`).join("")}`).join("");
    const socket = net.connect({ host: u.hostname || "127.0.0.1", port: Number(u.port) || 6379 });
    let buffer = "";
    const done = (error: Error | null, value?: string) => {
      socket.destroy();
      error ? reject(error) : resolve(value as string);
    };
    socket.setTimeout(timeoutMs, () => done(new Error(`No answer within ${timeoutMs} ms`)));
    socket.on("error", (e) => done(e));
    socket.on("connect", () => socket.write(payload));
    socket.on("data", (chunk) => {
      buffer += chunk.toString("utf8");
      const lines = buffer.split("\r\n").filter(Boolean);
      const err = lines.find((l) => l.startsWith("-"));
      if (err) return done(new Error(err.slice(1)));
      if (lines.length >= commands.length) done(null, lines[lines.length - 1].replace(/^\+/, ""));
    });
  });

const checkRedis = () =>
  timed(async () => {
    const target = redactUrl(etlConfig.redisUrl);
    try {
      const reply = await redisPing(etlConfig.redisUrl, etlConfig.healthTimeoutMs);
      if (reply !== "PONG") return { key: "redis", label: "Redis (scheduler queue)", status: "warning", message: `Unexpected reply from ${target}`, details: { url: target } };
      // Phase 3: is any worker process alive to run jobs?
      let workers = 0;
      try {
        const { liveInstances, redisReady } = await import("./queue/redis");
        if (redisReady()) workers = (await liveInstances()).filter((i: any) => i.role === "worker" || (i.role === "server" && etlConfig.queue.workerEmbedded)).length;
      } catch {
        workers = 0;
      }
      return {
        key: "redis", label: "Redis (scheduler queue)", status: workers ? "ok" : "warning",
        message: workers ? `Reachable at ${target}; ${workers} worker process(es) running` : `Reachable at ${target}, but no ETL worker is running (jobs stay queued)`,
        details: { url: target, prefix: etlConfig.queuePrefix, workers },
      };
    } catch (e) {
      return { key: "redis", label: "Redis (scheduler queue)", status: "error", message: `Not reachable at ${target}: ${errorText(e)}`, details: { url: target } };
    }
  });

// ---------- Docker engine and runtime images (Docker Engine API, no CLI) ----------
export const checkDocker = () =>
  timed(async () => {
    try {
      const v: any = await withTimeout(docker().version(), etlConfig.healthTimeoutMs * 2);
      const linux = v.Os === "linux";
      return {
        key: "docker", label: "Docker engine", status: linux ? "ok" : "warning",
        message: linux ? `Docker ${v.Version} (${v.Os}/${v.Arch})` : `Docker ${v.Version} runs ${v.Os} containers; ETL runtimes need Linux containers`,
        details: { version: v.Version, os: v.Os, arch: v.Arch },
      };
    } catch (e) {
      return { key: "docker", label: "Docker engine", status: "error", message: `Docker is not available to the CX server: ${errorText(e)}` };
    }
  });

// Built-in runtime of a language: ready when its image is built (Phase 2 runtimes).
const checkImage = (language: "python" | "node", label: string) =>
  timed(async () => {
    const r: any = await models.etl_runtime.findOne({ where: { language, is_builtin: true } }).catch(() => null);
    if (!r) return { key: `runtime_${language}`, label, status: "warning", message: "No built-in runtime defined" };
    if (r.status === "ready" && r.built_image && (await imageExists(r.built_image))) {
      return { key: `runtime_${language}`, label, status: "ok", message: `${r.name} is built (${r.built_image})`, details: { runtime: r.name } };
    }
    const base = await imageExists(r.image);
    return {
      key: `runtime_${language}`, label, status: "warning",
      message: `${r.name} is ${r.status === "building" ? "being built" : "not built yet"}${base ? "" : `; base image ${r.image} not pulled`}. Build it under Runtime Environments`,
      details: { runtime: r.name },
    };
  });

const withTimeout = <T>(p: Promise<T>, ms: number) =>
  Promise.race([p, new Promise<T>((_, reject) => setTimeout(() => reject(new Error(`No answer within ${ms} ms`)), ms))]);

// Docker state changes rarely; cache it briefly so polling the health API does not start
// three docker processes every time.
const DOCKER_CACHE_MS = 10000;
let dockerCache: { at: number; checks: HealthCheck[] } | null = null;
const dockerChecks = async (): Promise<HealthCheck[]> => {
  if (dockerCache && Date.now() - dockerCache.at < DOCKER_CACHE_MS) return dockerCache.checks;
  const engine = await checkDocker();
  const checks = engine.status === "error"
    ? [engine, ...(["python", "node"] as const).map((l): HealthCheck => ({
        key: `runtime_${l}`, label: l === "python" ? "Python runtime" : "Node.js runtime",
        status: "error", message: "Docker is not available",
      }))]
    : [engine, ...(await Promise.all([checkImage("python", "Python runtime"), checkImage("node", "Node.js runtime")]))];
  dockerCache = { at: Date.now(), checks };
  return checks;
};

// ---------- object storage ----------
const checkStorage = () =>
  timed(async () => {
    try {
      const [local, object] = await Promise.all([
        models.etl_storage_location.count({ where: { mode: "local" } }),
        models.etl_storage_location.count({ where: { mode: "s3" } }),
      ]);
      return local + object
        ? { key: "storage", label: "File storage", status: "ok", message: "Storage locations configured" }
        : { key: "storage", label: "File storage", status: "not_configured", message: "Configure an approved local folder or S3 bucket in Object Storage." };
    } catch {
      return { key: "storage", label: "File storage", status: "error", message: "Storage metadata is unavailable" };
    }
  });

// ---------- native execution (Phase 2.1, off by default) ----------
const checkNative = (): HealthCheck => {
  const n = etlConfig.native;
  if (!n.enabled) {
    return { key: "native", label: "Native execution", status: "not_configured", message: "Disabled (default). Scripts run in Docker. Set ETL_NATIVE_ENABLED=true with ETL_NATIVE_EXECUTABLES to allow host interpreters." };
  }
  const found = n.executables.filter((e) => fs.existsSync(e));
  const missing = n.executables.length - found.length;
  return {
    key: "native", label: "Native execution",
    status: found.length && !missing ? "ok" : "warning",
    message: !n.executables.length
      ? "Enabled, but no interpreters are approved (ETL_NATIVE_EXECUTABLES is empty)"
      : `Enabled: ${found.length} approved interpreter(s)${missing ? `, ${missing} not found` : ""}; ${n.allowedDirs.length} allowed folder(s)`,
    details: { interpreters: found.length, allowedDirs: n.allowedDirs.length },
  };
};

export const etlHealth = async () => {
  if (!etlConfig.enabled) {
    return { status: "disabled", module: "etl-scheduler", phase: 4, checkedAt: new Date().toISOString(), checks: [] as HealthCheck[] };
  }
  // Network checks first and in parallel. The docker CLI checks run afterwards: starting a child
  // process blocks Node's event loop on Windows, which would otherwise stall the socket checks.
  const [metadata, redis, storage] = await Promise.all([checkMetadata(), checkRedis(), checkStorage()]);
  const [engine, python, node] = await dockerChecks();
  const native = checkNative();
  const checks = [metadata, redis, engine, python, node, native, storage];
  // The module itself works when its metadata is available; the other services are needed by later phases.
  // Native execution is optional: when it is disabled it does not count against the overall status.
  const metadataOk = checks[0].status === "ok";
  const allOk = checks.every((c) => c.status === "ok" || c.status === "not_configured");
  return {
    status: !metadataOk ? "error" : allOk ? "ok" : "degraded",
    module: "etl-scheduler",
    phase: 4,
    checkedAt: new Date().toISOString(),
    checks,
  };
};
