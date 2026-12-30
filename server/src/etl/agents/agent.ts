import fs from "fs/promises";
import path from "path";
import { hostname } from "os";
import { execFile } from "child_process";
import { promisify } from "util";
import { setTimeout as wait } from "timers/promises";
import { createHash } from "crypto";
import { runSql, ConnectionSpec } from "../connections/drivers";
import { docker, imageExists, runSandboxed, sweepContainers } from "../docker/sandbox";
import { cleanEnv, isInside, runProcess } from "../native/host";
import { maskSecrets } from "../crypto";
import { parseMetrics, RunMetrics } from "./metrics";

const exec = promisify(execFile);
type Runtime = { executable?: string; image?: string; modules?: string; language: "python" | "node"; mode: "native" | "venv" | "docker" };
type Profile = { file?: string; workingDirectory?: string; folders?: Record<string, string>; connectionVariables?: Record<string, string> };
type Config = {
  url: string; stateDirectory: string; directories?: Record<string, string>; runtimes?: Record<string, Runtime>;
  scripts?: Record<string, Profile>; concurrency?: number; native?: boolean; docker?: boolean; sql?: boolean;
};
type Work = {
  id: number; scriptId: number; source: string; sourceHash: string; lease: string; leaseMs: number;
  mode: "native" | "venv" | "docker" | "sql"; language: "python" | "node" | "sql"; runtimeId: number;
  nativeApproved: boolean; env: Record<string, string>; params: Record<string, unknown>;
  timeoutMs: number; cpus: number; memoryMb: number; sql?: ConnectionSpec; commit: boolean;
};
type Line = { stream: "stdout" | "stderr" | "system"; message: string };
type Outcome = { status: string; error?: string; exitCode?: number | null; metrics: RunMetrics & { written?: number } };

const sha = (value: string) => createHash("sha256").update(value).digest("hex");
const reported = (error: unknown) => error instanceof Error ? error.message : String(error);
const absolute = async (value: string) => {
  if (!path.isAbsolute(value)) throw new Error("Agent paths must be absolute");
  return fs.realpath(value);
};
const allowedVariable = (key: string) =>
  /^[A-Za-z_][A-Za-z0-9_]{0,100}$/.test(key) &&
  !/^(?:ETL_|NODE_|PYTHON|LD_|DYLD_|BASH_ENV$|ENV$|PATH$|PATHEXT$|HOME$|TMP|TEMP$|SYSTEMROOT$|WINDIR$|COMSPEC$|APPDATA$|LOCALAPPDATA$|USERPROFILE$|JAVA_TOOL_OPTIONS$|JDK_JAVA_OPTIONS$|CLASSPATH$)/i.test(key);

const lockState = async (state: string) => {
  const file = path.join(state, "agent.lock");
  const acquire = () => fs.writeFile(file, String(process.pid), { flag: "wx", mode: 0o600 });
  try { await acquire(); }
  catch (error: any) {
    if (error.code !== "EEXIST") throw error;
    const pid = Number(await fs.readFile(file, "utf8"));
    if (!Number.isSafeInteger(pid) || pid < 1) throw new Error("Invalid agent state lock");
    try { process.kill(pid, 0); throw new Error("An agent already uses this state directory"); }
    catch (probe: any) { if (probe.code !== "ESRCH") throw probe; }
    await fs.unlink(file);
    await acquire();
  }
  return () => fs.unlink(file);
};

export const startAgent = async (config: Config, credential: string) => {
  const base = new URL(config.url);
  const local = process.env.ETL_AGENT_LOOPBACK_HTTP === "true" && ["127.0.0.1", "[::1]"].includes(base.hostname);
  if ((!local || base.protocol !== "http:") && base.protocol !== "https:") throw new Error("The agent requires HTTPS");
  if (base.username || base.password || base.search || base.hash) throw new Error("Invalid CX agent URL");
  const id = /^([1-9]\d{0,8})\.[a-f0-9]{64}$/.exec(credential)?.[1];
  if (!id) throw new Error("Set ETL_AGENT_TOKEN to the provisioned credential");
  const concurrency = config.concurrency ?? 1;
  if (!Number.isInteger(concurrency) || concurrency < 1 || concurrency > 16) throw new Error("Concurrency must be between 1 and 16");
  if (!path.isAbsolute(config.stateDirectory)) throw new Error("Set an absolute agent state directory");
  await fs.mkdir(config.stateDirectory, { recursive: true, mode: 0o700 });
  const state = await absolute(config.stateDirectory);
  const unlock = await lockState(state);
  const labels = { "cx.etl.kind": "agent", "cx.etl.agent": id, "cx.etl.site": sha(base.href).slice(0, 24) };
  const active = new Map<number, { cancel: () => void; done: Promise<void> }>();
  let stopping = false;
  const shutdown = () => {
    stopping = true;
    for (const run of active.values()) run.cancel();
  };
  process.once("SIGINT", shutdown);
  process.once("SIGTERM", shutdown);

  try {
    const directories = new Map(await Promise.all(Object.entries(config.directories || {}).map(async ([key, value]) => {
      const dir = await absolute(value);
      if (!(await fs.stat(dir)).isDirectory()) throw new Error("Agent directory is not a folder");
      return [key, dir] as const;
    })));
    const allowedPath = async (value: string) => {
      const file = await absolute(value);
      if (![...directories.values()].some((root) => file === root || isInside(file, root))) throw new Error("Script path is outside the approved agent directories");
      return file;
    };
    const runtimes = new Map<string, Runtime>();
    const runtimeInfo: string[] = [];
    let dockerReady = false;
    if (config.docker === true) {
      try { await docker().ping(); await sweepContainers(labels); dockerReady = true; }
      catch { console.error("Docker is unavailable"); }
    }
    for (const [runtimeId, runtime] of Object.entries(config.runtimes || {})) {
      try {
        if (!["python", "node"].includes(runtime.language)) throw new Error("Invalid language");
        if (runtime.mode === "docker") {
          if (!dockerReady || !runtime.image || !/@sha256:[a-f0-9]{64}$/.test(runtime.image) || !await imageExists(runtime.image)) throw new Error("Pinned image unavailable");
          runtimes.set(runtimeId, runtime);
          runtimeInfo.push(runtimeId + " Docker " + runtime.language);
        } else if (config.native === true && ["native", "venv"].includes(runtime.mode) && runtime.executable) {
          // Invoke the configured venv path. Resolving the symlink for launch can bypass a Linux venv.
          await absolute(runtime.executable);
          if (process.platform === "win32" && path.extname(runtime.executable).toLowerCase() !== ".exe") throw new Error("Expected a Windows executable");
          const v = await exec(runtime.executable, ["--version"], { timeout: 4000, windowsHide: true, env: cleanEnv({ home: state, binDirs: [] }) });
          const output = (v.stdout || v.stderr).trim();
          if (!(runtime.language === "python" ? /^Python \d/.test(output) : /^v\d/.test(output))) throw new Error("Interpreter mismatch");
          const modules = runtime.modules && runtime.language === "node" ? await absolute(runtime.modules) : undefined;
          if (modules && !(await fs.stat(modules)).isDirectory()) throw new Error("Expected a module directory");
          runtimes.set(runtimeId, { ...runtime, modules });
          runtimeInfo.push(runtimeId + " " + runtime.mode + " " + output);
        }
      } catch { console.error("Runtime " + runtimeId + " failed its local capability check"); }
    }
    const request = async (endpoint: string, body: unknown) => {
      const url = new URL(base);
      url.pathname = base.pathname.replace(/\/$/, "") + endpoint;
      const res = await fetch(url, {
        method: "POST", redirect: "error", signal: AbortSignal.timeout(3500),
        headers: { authorization: "Bearer " + credential, "content-type": "application/json" }, body: JSON.stringify(body),
      });
      return { code: res.status, data: res.ok ? await res.json() as any : null };
    };

    const processWork = (work: Work, receivedAt: number) => {
      const controller = new AbortController();
      const signal = controller.signal;
      let expiry: NodeJS.Timeout | undefined;
      let outcome: Outcome | undefined;
      let dropped = false;
      let cancelled = false;
      const lines: Line[] = [];
      const metrics: Outcome["metrics"] = {};
      const secrets = Object.entries(work.env).filter(([key]) => !key.startsWith("ETL_") || /_(PASSWORD|URI)$/.test(key)).map(([, value]) => value);
      if (work.sql?.password) secrets.push(work.sql.password);
      if (work.sql?.uri) secrets.push(work.sql.uri);
      const renew = (ms: number, requestStarted: number) => {
        clearTimeout(expiry);
        const left = ms - (performance.now() - requestStarted) - 1000;
        if (left <= 0) controller.abort();
        else expiry = setTimeout(() => controller.abort(), left);
      };
      renew(work.leaseMs, receivedAt);
      const onLine = (stream: Line["stream"], content: string) => {
        if (stream === "stdout") parseMetrics(content, metrics);
        if (lines.length >= 500) { dropped = true; return; }
        lines.push({ stream, message: maskSecrets(content, secrets).slice(0, 4000) });
      };
      const bind = (kill: () => Promise<void>) => {
        const stop = () => { void kill().catch(() => undefined); };
        signal.addEventListener("abort", stop, { once: true });
        if (signal.aborted) stop();
      };
      const execute = async (): Promise<Outcome> => {
        const started = performance.now();
        let folder: string | undefined;
        let sqlTimedOut = false;
        try {
          signal.throwIfAborted();
          if (sha(work.source) !== work.sourceHash) throw new Error("Published script fingerprint mismatch");
          if (!Number.isSafeInteger(work.timeoutMs) || work.timeoutMs < 1000 || work.timeoutMs > 86_400_000) throw new Error("Invalid execution timeout");
          if (work.mode === "sql") {
            if (config.sql !== true || work.language !== "sql" || !work.sql) throw new Error("SQL execution is disabled on this agent");
            const timer = setTimeout(() => { sqlTimedOut = true; controller.abort(); }, work.timeoutMs);
            try {
              const params = { ...work.params };
              for (const key of ["window_start", "window_end"]) {
                const value = params[key];
                if (typeof value === "string" && /^\d{4}-\d{2}-\d{2}T.*Z$/.test(value)) params[key] = new Date(value);
              }
              const result = await runSql(work.sql, work.source, params, { timeoutMs: work.timeoutMs, commit: work.commit },
                (handle) => bind(() => handle.cancel()), (line) => onLine("system", line));
              metrics.extracted = result.resultSets.reduce((total, row) => total + row.rowCount, 0);
              metrics.written = result.rowsAffected;
              signal.throwIfAborted();
              return { status: "success", exitCode: 0, metrics };
            } finally { clearTimeout(timer); }
          }
          const runtime = runtimes.get(String(work.runtimeId));
          if (!runtime || runtime.mode !== work.mode || runtime.language !== work.language) throw new Error("The approved runtime is unavailable on this agent");
          const entry = work.language === "python" ? "main.py" : "index.js";
          const env = Object.fromEntries(Object.entries(work.env).filter(([name]) =>
            allowedVariable(name) || /^ETL_[A-Z0-9_]+$/.test(name)));
          if (work.mode === "docker") {
            if (!runtime.image) throw new Error("The pinned Docker runtime is unavailable");
            signal.throwIfAborted();
            const result = await runSandboxed({
              image: runtime.image, cmd: work.language === "python" ? ["python", "-u", entry] : ["node", entry],
              files: [{ path: entry, content: work.source }],
              env: { ...env, HOME: "/tmp", ETL_WORK_DIR: "/work", ETL_INPUT_DIR: "/work/input", ETL_OUTPUT_DIR: "/work/output" },
              symlinks: work.language === "node" ? [{ path: "node_modules", target: "/opt/etl/node_modules" }] : [],
              network: "none", timeoutMs: work.timeoutMs, memoryMb: work.memoryMb, cpus: work.cpus, labels, onLine,
              onStarted: (handle) => bind(handle.kill),
            });
            signal.throwIfAborted();
            return { status: result.timedOut ? "timeout" : result.exitCode === 0 ? "success" : "failed",
              error: result.oomKilled ? "Docker memory limit exceeded" : result.exitCode === 0 ? undefined : "Container exited with code " + result.exitCode,
              exitCode: result.exitCode, metrics };
          }
          if (config.native !== true || !runtime.executable || !work.nativeApproved) throw new Error("Native execution requires local opt-in and CX approval");
          const profile = config.scripts?.[work.scriptId];
          if (profile?.file && sha(await fs.readFile(await allowedPath(profile.file), "utf8")) !== work.sourceHash) {
            throw new Error("The local file has changed since version approval");
          }
          for (const [name, key] of Object.entries(profile?.folders || {})) {
            if (!allowedVariable(name) && !["ETL_INPUT_DIR", "ETL_OUTPUT_DIR"].includes(name)) throw new Error("Invalid folder variable");
            const dir = directories.get(key);
            if (!dir) throw new Error("Unknown approved folder alias");
            env[name] = dir;
          }
          for (const [name, source] of Object.entries(profile?.connectionVariables || {})) {
            if (!allowedVariable(name) || !/^ETL_CONN_[A-Z0-9_]+$/.test(source) || !Object.prototype.hasOwnProperty.call(env, source)) throw new Error("Invalid connection variable mapping");
            env[name] = env[source];
          }
          folder = await fs.mkdtemp(path.join(state, "run-"));
          env.ETL_WORK_DIR = folder;
          const source = path.join(folder, entry);
          await fs.writeFile(source, work.source, { flag: "wx", mode: 0o600 });
          if (runtime.modules) await fs.symlink(runtime.modules, path.join(folder, "node_modules"), process.platform === "win32" ? "junction" : "dir");
          for (const kind of ["input", "output"]) {
            const key = "ETL_" + kind.toUpperCase() + "_DIR";
            if (!profile?.folders?.[key]) {
              env[key] = path.join(folder, kind);
              await fs.mkdir(env[key]);
            }
          }
          const cwd = profile?.workingDirectory ? await allowedPath(profile.workingDirectory) : folder;
          if (work.language === "python") {
            env.PYTHONNOUSERSITE = "1";
            if (profile?.workingDirectory) env.PYTHONPATH = cwd;
          }
          signal.throwIfAborted();
          const result = await runProcess({
            exe: runtime.executable, args: work.language === "python" ? ["-u", source] : [source], cwd,
            env: cleanEnv({ home: folder, binDirs: [path.dirname(runtime.executable)], extra: env }),
            timeoutMs: Math.max(1, work.timeoutMs - (performance.now() - started)), memoryMb: work.memoryMb,
            onLine, onStarted: (handle) => bind(handle.kill),
          });
          signal.throwIfAborted();
          return { status: result.timedOut ? "timeout" : result.exitCode === 0 ? "success" : "failed",
            error: result.memoryExceeded ? "Native memory limit exceeded" : result.exitCode === 0 ? undefined : "Process exited with code " + result.exitCode,
            exitCode: result.exitCode, metrics };
        } catch (error) {
          return { status: sqlTimedOut ? "timeout" : cancelled ? "cancelled" : signal.aborted ? "interrupted" : "failed",
            error: signal.aborted ? "Execution stopped. Verify destination changes before retrying." : maskSecrets(reported(error), secrets), metrics };
        } finally {
          if (folder) await fs.rm(folder, { recursive: true, force: true }).catch(() => undefined);
        }
      };
      const execution = execute().then((result) => { outcome = result; });
      const done = (async () => {
        let batch = 1;
        let pending: { lease: string; batch: number; lines: Line[]; outcome?: Outcome } | undefined;
        let failures = 0;
        try {
          for (;;) {
            if (!pending) {
              if (outcome && dropped && lines.length < 500) {
                lines.push({ stream: "system", message: "Some output was dropped because the upload buffer was full" });
                dropped = false;
              }
              pending = { lease: work.lease, batch, lines: lines.splice(0, 20), outcome: !lines.length && !dropped ? outcome : undefined };
            }
            const requestStarted = performance.now();
            try {
              const { code, data } = await request("/runs/" + work.id, pending);
              if ([401, 404, 410].includes(code)) break;
              if (code !== 200) throw new Error("CX rejected an execution update");
              if (pending.outcome) break;
              if (data.stop) { cancelled = data.cancelled === true; controller.abort(); }
              else if (!signal.aborted) renew(data.leaseMs, requestStarted);
              batch++;
              pending = undefined;
              failures = 0;
            } catch {
              if (++failures >= 6 && signal.aborted && outcome) break;
            }
            await wait(outcome && !pending ? 50 : 850);
          }
        } finally {
          controller.abort();
          clearTimeout(expiry);
          await execution;
        }
      })();
      active.set(work.id, { done, cancel: () => controller.abort() });
      void done.finally(() => active.delete(work.id));
    };

    while (!stopping) {
      const pollStarted = performance.now();
      try {
        const result = await request("/poll", {
          platform: process.platform, hostname: hostname(), version: "1.0.0", runtimes: runtimeInfo, directories: [...directories.keys()],
          docker: dockerReady, sql: config.sql === true, native: config.native === true, available: active.size < concurrency,
        });
        if (result.code === 401) { console.error("Agent credentials were revoked or rotated"); shutdown(); break; }
        const work = result.data?.work as Work | undefined;
        if (work && !stopping && !active.has(work.id)) processWork(work, pollStarted);
      } catch { if (!stopping) console.error("CX agent polling failed. Retrying."); }
      await wait(1500);
    }
  } finally {
    shutdown();
    await Promise.allSettled([...active.values()].map((run) => run.done));
    process.removeListener("SIGINT", shutdown);
    process.removeListener("SIGTERM", shutdown);
    await unlock();
  }
};

if (require.main === module) {
  const main = async () => {
    const configFile = process.argv[2];
    if (!configFile) throw new Error("Supply the path to the agent JSON configuration");
    const config: Config = JSON.parse((await fs.readFile(configFile, "utf8")).replace(/^\uFEFF/, ""));
    await startAgent(config, process.env.ETL_AGENT_TOKEN || "");
  };
  void main().catch((error) => { console.error(reported(error)); process.exitCode = 1; });
}
