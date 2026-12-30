// Native execution on the CX host (Phase 2.1): allow-listed interpreters and folders, a clean
// environment, and child processes that are always stopped (with their children) on timeout / cancel.
// No shell is ever used: every process is spawned with an executable path and an argument list.
import { execFile, spawn } from "child_process";
import fs from "fs";
import path from "path";
import { etlConfig } from "../config";
import { fail } from "../util";

export const IS_WINDOWS = process.platform === "win32";
export type NativeMode = "native" | "venv";
export const NATIVE_MODES: NativeMode[] = ["native", "venv"];
export const isNativeMode = (mode?: string | null): mode is NativeMode => mode === "native" || mode === "venv";

const norm = (p: string) => (IS_WINDOWS ? path.resolve(p).toLowerCase() : path.resolve(p));
const real = (p: string) => {
  try {
    return fs.realpathSync.native(p);
  } catch {
    return null;
  }
};
export const isInside = (child: string, parent: string) => {
  const rel = path.relative(norm(parent), norm(child));
  return rel === "" || (!!rel && !rel.startsWith("..") && !path.isAbsolute(rel));
};

export const requireNativeEnabled = () => {
  if (!etlConfig.native.enabled) fail("Native execution is disabled on this server (ETL_NATIVE_ENABLED=false). Use a Docker runtime, or ask the server administrator to enable it");
};

// An interpreter path is accepted only if it is (after resolving links) one of ETL_NATIVE_EXECUTABLES.
export const approvedExecutable = (p: unknown) => {
  const value = String(p || "").trim();
  if (!value) fail("Choose an approved interpreter");
  if (!path.isAbsolute(value)) fail("The interpreter must be an absolute path");
  const target = real(value);
  if (!target) fail(`Interpreter not found: ${value}`);
  const ok = etlConfig.native.executables.some((e) => {
    const r = real(e);
    return r && norm(r) === norm(target!);
  });
  if (!ok) fail(`'${value}' is not an approved interpreter. Approved interpreters are set in ETL_NATIVE_EXECUTABLES on the server`);
  return value;
};

// A folder is accepted only if it exists and lies inside one of ETL_NATIVE_ALLOWED_DIRS (links resolved).
export const allowedDirectory = (p: unknown) => {
  const value = String(p || "").trim();
  if (!value) return null;
  if (!path.isAbsolute(value)) fail("The working directory must be an absolute path");
  const target = real(value);
  if (!target || !fs.statSync(target).isDirectory()) fail(`Folder not found: ${value}`);
  const ok = etlConfig.native.allowedDirs.some((d) => {
    const r = real(d);
    return r && isInside(target!, r);
  });
  if (!ok) fail(`'${value}' is outside the folders allowed in ETL_NATIVE_ALLOWED_DIRS`);
  return path.resolve(value);
};

const SCRIPT_EXT: Record<string, string[]> = { python: [".py"], node: [".js", ".mjs", ".cjs"] };

// A trusted script: a file inside the runtime's working directory (no '..', no links leaving it).
export const resolveTrustedFile = (workingDir: string | null | undefined, relPath: unknown, language: string) => {
  if (!workingDir) fail("The runtime has no working directory for trusted scripts");
  const rel = String(relPath || "").trim().replace(/\\/g, "/");
  if (!rel) fail("Choose the script file");
  if (path.isAbsolute(rel) || /^[A-Za-z]:/.test(rel) || rel.split("/").some((part) => part === ".." || part === "")) fail("Use a path relative to the working directory, without '..'");
  if (!SCRIPT_EXT[language]?.includes(path.extname(rel).toLowerCase())) fail(`A ${language} script must end with ${SCRIPT_EXT[language]?.join(" / ")}`);
  const base = real(workingDir!);
  const full = real(path.join(workingDir!, rel));
  if (!base || !full) fail(`File not found: ${rel}`);
  if (!isInside(full!, base!)) fail("The file is outside the working directory");
  const st = fs.statSync(full!);
  if (!st.isFile()) fail(`Not a file: ${rel}`);
  if (st.size > etlConfig.maxScriptBytes) fail(`The file is larger than ${etlConfig.maxScriptBytes} bytes`);
  return { relPath: rel, fullPath: full!, read: () => fs.readFileSync(full!, "utf8") };
};

// Script files under a working directory, for the trusted-script picker (bounded walk).
export const listScriptFiles = (workingDir: string, language: string, max = 500) => {
  const out: string[] = [];
  const exts = SCRIPT_EXT[language] || [];
  const walk = (dir: string, depth: number) => {
    if (depth > 4 || out.length >= max) return;
    let entries: fs.Dirent[] = [];
    try {
      entries = fs.readdirSync(dir, { withFileTypes: true });
    } catch {
      return;
    }
    for (const e of entries) {
      if (out.length >= max) return;
      if (e.name.startsWith(".") || ["node_modules", "__pycache__", "venv", ".venv", "site-packages"].includes(e.name)) continue;
      const full = path.join(dir, e.name);
      if (e.isDirectory()) walk(full, depth + 1);
      else if (e.isFile() && exts.includes(path.extname(e.name).toLowerCase())) out.push(path.relative(workingDir, full).replace(/\\/g, "/"));
    }
  };
  walk(workingDir, 0);
  return out.sort();
};

// Folders the server owns for native runs (venvs, node_modules, per-run work folders).
export const nativeDir = (...parts: string[]) => {
  const dir = path.join(etlConfig.native.root, ...parts);
  fs.mkdirSync(dir, { recursive: true });
  return dir;
};
export const removeNativeDir = (dir: string | null | undefined) => {
  // Only ever deletes below ETL_NATIVE_ROOT.
  if (!dir || !isInside(dir, etlConfig.native.root) || norm(dir) === norm(etlConfig.native.root)) return;
  fs.rmSync(dir, { recursive: true, force: true, maxRetries: 3 });
};

// A clean environment: nothing from the CX server's own environment (DB passwords, JWT secret …)
// except what an interpreter needs to start, plus proxy / package-index settings for installs.
const PASS_THROUGH = ["HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy", "PIP_INDEX_URL", "PIP_EXTRA_INDEX_URL", "PIP_TRUSTED_HOST", "NPM_CONFIG_REGISTRY"];
export const cleanEnv = (opts: { home: string; binDirs: string[]; extra?: Record<string, string>; forInstall?: boolean }) => {
  const env: Record<string, string> = {};
  const tmp = path.join(opts.home, "tmp");
  fs.mkdirSync(tmp, { recursive: true });
  if (IS_WINDOWS) {
    const sysRoot = process.env.SystemRoot || "C:\\Windows";
    Object.assign(env, {
      SystemRoot: sysRoot, windir: sysRoot, PATHEXT: process.env.PATHEXT || ".COM;.EXE;.BAT;.CMD",
      PATH: [...opts.binDirs, path.join(sysRoot, "System32")].join(";"),
      TEMP: tmp, TMP: tmp, USERPROFILE: opts.home, HOME: opts.home, APPDATA: path.join(opts.home, "AppData"), LOCALAPPDATA: path.join(opts.home, "AppData", "Local"),
      NUMBER_OF_PROCESSORS: process.env.NUMBER_OF_PROCESSORS || "1",
    });
  } else {
    Object.assign(env, { PATH: [...opts.binDirs, "/usr/local/bin", "/usr/bin", "/bin"].join(":"), HOME: opts.home, TMPDIR: tmp, LANG: "C.UTF-8", LC_ALL: "C.UTF-8" });
  }
  if (opts.forInstall) for (const k of PASS_THROUGH) if (process.env[k]) env[k] = process.env[k]!;
  Object.assign(env, { PYTHONUNBUFFERED: "1", PYTHONIOENCODING: "utf-8", PYTHONDONTWRITEBYTECODE: "1", PIP_DISABLE_PIP_VERSION_CHECK: "1", PIP_NO_INPUT: "1" });
  return { ...env, ...(opts.extra || {}) };
};

export const killTree = (pid: number | undefined) =>
  new Promise<void>((resolve) => {
    if (!pid) return resolve();
    if (IS_WINDOWS) {
      execFile("taskkill", ["/PID", String(pid), "/T", "/F"], { windowsHide: true, timeout: 1500 }, () => resolve());
    } else {
      try {
        process.kill(-pid, "SIGKILL"); // whole process group (spawned detached)
      } catch {
        try { process.kill(pid, "SIGKILL"); } catch { /* already gone */ }
      }
      resolve();
    }
  });

export interface ProcessOptions {
  exe: string; args: string[]; cwd: string; env: Record<string, string>; timeoutMs: number; memoryMb?: number;
  onLine?: (stream: "stdout" | "stderr", line: string) => void;
  onStarted?: (h: { kill: () => Promise<void> }) => void;
}
export interface ProcessResult { exitCode: number | null; timedOut: boolean; killed: boolean; memoryExceeded: boolean; durationMs: number }

const splitter = (stream: "stdout" | "stderr", onLine?: ProcessOptions["onLine"]) => {
  let buffer = "";
  const emit = (line: string) => onLine?.(stream, line.length > etlConfig.maxLineLength ? `${line.slice(0, etlConfig.maxLineLength)} … [line truncated]` : line);
  return {
    data: (chunk: Buffer) => {
      buffer += chunk.toString("utf8");
      let i: number;
      while ((i = buffer.indexOf("\n")) >= 0) {
        emit(buffer.slice(0, i).replace(/\r$/, ""));
        buffer = buffer.slice(i + 1);
      }
      if (buffer.length > etlConfig.maxLineLength * 4) { emit(buffer); buffer = ""; }
    },
    end: () => { if (buffer) emit(buffer.replace(/\r$/, "")); buffer = ""; },
  };
};

// Resident memory of a process on Linux (/proc). Not available on Windows (see known limitations).
const rssMb = (pid: number) => {
  try {
    const m = /VmRSS:\s+(\d+)\s+kB/.exec(fs.readFileSync(`/proc/${pid}/status`, "utf8"));
    return m ? Number(m[1]) / 1024 : 0;
  } catch {
    return 0;
  }
};

// Supervisor (Phase 3): every native process runs under a tiny Node.js supervisor that is connected
// to the CX process by an IPC channel. If the CX server / worker stops for any reason (crash, kill,
// restart), the channel closes and the supervisor kills the script with all its child processes.
// Runs with the same Node.js binary as CX; it receives only the executable, argument list and
// working folder over IPC (never a shell command line).
const SUPERVISOR = `
const { spawn, execFile } = require("child_process");
const W = process.platform === "win32";
let child = null, finished = false;
const killChild = (cb) => {
  if (!child || finished) return cb && cb();
  if (W) {
    const force = () => { try { child.kill("SIGKILL"); } catch {} };
    const fallback = setTimeout(force, 500);
    fallback.unref();
    execFile("taskkill", ["/PID", String(child.pid), "/T", "/F"], { windowsHide: true, timeout: 1500 }, () => {
      clearTimeout(fallback);
      force();
      if (cb) cb();
    });
  }
  else { try { process.kill(-process.pid, "SIGKILL"); } catch (e) { try { child.kill("SIGKILL"); } catch (e2) {} } if (cb) cb(); }
};
process.stdout.on("error", () => {}); process.stderr.on("error", () => {});
process.on("disconnect", () => { if (!finished) killChild(() => process.exit(137)); });
process.on("message", (m) => {
  if (m && m.type === "start" && !child) {
    const env = Object.assign({}, process.env);
    delete env.NODE_CHANNEL_FD; delete env.NODE_CHANNEL_SERIALIZATION_MODE; delete env.NODE_UNIQUE_ID;
    try {
      child = spawn(m.exe, m.args, { cwd: m.cwd, env, shell: false, windowsHide: true, stdio: ["ignore", "pipe", "pipe"] });
    } catch (e) { process.stderr.write("Could not start the process: " + e.message + "\\n"); finished = true; process.exitCode = 127; process.disconnect(); return; }
    child.stdout.pipe(process.stdout); child.stderr.pipe(process.stderr);
    child.on("error", (e) => { process.stderr.write("Could not start the process: " + e.message + "\\n"); });
    child.on("close", (code) => { finished = true; process.exitCode = code === null ? 137 : code; try { process.send({ type: "exit", code }); } catch (e) {} setImmediate(() => { try { process.disconnect(); } catch (e) {} }); });
    try { process.send({ type: "started", pid: child.pid }); } catch (e) {}
  } else if (m && m.type === "kill") killChild();
});
`;

export const runProcess = (o: ProcessOptions) =>
  new Promise<ProcessResult>((resolve) => {
    const started = Date.now();
    let timedOut = false;
    let killed = false;
    let memoryExceeded = false;
    let scriptPid: number | undefined;
    let exitCode: number | null | undefined;
    let child: ReturnType<typeof spawn>;
    try {
      // The supervisor is spawned with the script's clean environment and detached: on Linux it gets its
      // own process group; on Windows it stays out of Node's kill-on-close job object. (Inside that job it
      // would be killed together with a crashed CX process before it could stop the script, and the
      // script's own child processes - which break away from the job - would keep running.)
      child = spawn(process.execPath, ["-e", SUPERVISOR], {
        cwd: o.cwd, env: o.env, shell: false, windowsHide: true, detached: true, stdio: ["ignore", "pipe", "pipe", "ipc"],
      });
    } catch (e: any) {
      o.onLine?.("stderr", `Could not start ${path.basename(o.exe)}: ${e?.message || e}`);
      return resolve({ exitCode: null, timedOut: false, killed: false, memoryExceeded: false, durationMs: 0 });
    }
    const out = splitter("stdout", o.onLine);
    const err = splitter("stderr", o.onLine);
    child.stdout!.on("data", out.data);
    child.stderr!.on("data", err.data);
    child.on("message", (m: any) => {
      if (m?.type === "started") scriptPid = m.pid;
      if (m?.type === "exit") exitCode = m.code;
    });
    child.send({ type: "start", exe: o.exe, args: o.args, cwd: o.cwd }, () => undefined);
    let stopping: Promise<void> | undefined;
    const stop = () => stopping ??= (async () => {
      try { child.send({ type: "kill" }); } catch { /* channel closed */ }
      if (IS_WINDOWS) {
        // Give the supervisor a chance to stop its interpreter before taking down the supervisor tree.
        await new Promise<void>((resolve) => {
          if (child.exitCode !== null || child.signalCode !== null) return resolve();
          const closed = () => { clearTimeout(timer); resolve(); };
          const timer = setTimeout(() => { child.removeListener("close", closed); resolve(); }, 2000);
          child.once("close", closed);
        });
        if (child.exitCode !== null || child.signalCode !== null) return;
      }
      await killTree(child.pid);
      if (IS_WINDOWS && child.exitCode === null && child.signalCode === null) {
        try { child.kill("SIGKILL"); } catch { /* already gone */ }
      }
    })();
    const kill = async () => { killed = true; await stop(); };
    o.onStarted?.({ kill });
    const timer = setTimeout(() => { timedOut = true; void stop(); }, o.timeoutMs);
    const memTimer = !IS_WINDOWS && o.memoryMb
      ? setInterval(() => {
        if (scriptPid && rssMb(scriptPid) > o.memoryMb!) { memoryExceeded = true; void stop(); }
      }, 1000)
      : null;
    let done = false;
    const finish = (code: number | null) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      if (memTimer) clearInterval(memTimer);
      out.end();
      err.end();
      const result = exitCode !== undefined ? exitCode : code;
      resolve({ exitCode: killed || timedOut || memoryExceeded ? (result ?? null) : result, timedOut, killed, memoryExceeded, durationMs: Date.now() - started });
    };
    child.on("error", (e) => { o.onLine?.("stderr", `Could not start ${path.basename(o.exe)}: ${e.message}`); finish(null); });
    child.on("close", (code) => finish(code === 127 && exitCode === undefined ? null : code));
  });

// Runs a short helper command (version check, venv creation, pip / npm install) and collects its output.
export const runCollect = async (exe: string, args: string[], cwd: string, env: Record<string, string>, timeoutMs: number, onLine?: (line: string) => void) => {
  const lines: string[] = [];
  const r = await runProcess({ exe, args, cwd, env, timeoutMs, onLine: (_, l) => { if (lines.length < 2000) lines.push(l); onLine?.(l); } });
  return { ...r, output: lines.join("\n") };
};

// Interpreter info for the Runtime page: which approved executables exist and what they are.
export const describeExecutables = async () => {
  const home = nativeDir("probe");
  return Promise.all(etlConfig.native.executables.map(async (exe) => {
    const exists = !!real(exe);
    let version = "";
    let language: "python" | "node" | null = null;
    if (exists) {
      const env = cleanEnv({ home, binDirs: [path.dirname(exe)] });
      const r = await runCollect(exe, ["--version"], home, env, 10000).catch(() => null);
      version = (r?.output || "").trim().split("\n")[0] || "";
      language = /^python/i.test(version) ? "python" : /^v\d+/.test(version) ? "node" : null;
    }
    return { path: exe, exists, version, language };
  }));
};
