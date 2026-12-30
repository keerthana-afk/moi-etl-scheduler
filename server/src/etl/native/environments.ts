// Prepares native runtimes once (like a Docker image build) and reuses them for every run:
//   venv   + python : python -m venv <dir>, pip install -r requirements.txt (approved packages only)
//   native + python : checks the interpreter and that every approved package is already installed
//   native + node   : npm install of the approved packages into <dir>/node_modules (install scripts off)
import crypto from "crypto";
import fs from "fs";
import path from "path";
import { etlConfig } from "../config";
import { errorText, fail } from "../util";
import { approvedExecutable, cleanEnv, IS_WINDOWS, nativeDir, removeNativeDir, requireNativeEnabled, runCollect } from "./host";

const ENV_VERSION = "1";
const READY_MARKER = ".cx-etl-ready";
const MAX_LOG = 200_000;

export const nativeHash = (r: { mode: string; language: string; executable_path: string; packages: string[] }) =>
  crypto.createHash("sha256").update(JSON.stringify([ENV_VERSION, r.mode, r.language, r.executable_path, [...(r.packages || [])].sort()])).digest("hex");

const venvPython = (dir: string) => (IS_WINDOWS ? path.join(dir, "Scripts", "python.exe") : path.join(dir, "bin", "python"));

const npmCli = (nodeExe: string) => {
  const dir = path.dirname(nodeExe);
  const candidates = [
    path.join(dir, "node_modules", "npm", "bin", "npm-cli.js"), // Windows installer layout
    path.join(dir, "..", "lib", "node_modules", "npm", "bin", "npm-cli.js"), // Linux / macOS layout
  ];
  const found = candidates.find((c) => fs.existsSync(c));
  if (!found) fail(`npm was not found next to ${nodeExe}; it is needed to install packages`);
  return found!;
};

const nodePackageJson = (packages: string[]) => {
  const dependencies: Record<string, string> = {};
  for (const p of packages) {
    const m = /^((@[^/]+\/)?[^@]+)(@(.+))?$/.exec(p)!;
    dependencies[m[1]] = m[4] || "latest";
  }
  return JSON.stringify({ name: "cx-etl-native-env", private: true, dependencies }, null, 2);
};

// What a run needs: the interpreter to start and extra environment (NODE_PATH).
export const nativeLaunch = (r: any) => {
  if (r.mode === "venv") {
    if (!r.env_path || !fs.existsSync(venvPython(r.env_path))) fail(`The virtual environment of '${r.name}' is missing. Build it under Runtime Environments`);
    return { exe: venvPython(r.env_path), binDirs: [path.dirname(venvPython(r.env_path))], env: { VIRTUAL_ENV: r.env_path, PYTHONNOUSERSITE: "1" } as Record<string, string> };
  }
  const exe = approvedExecutable(r.executable_path);
  const env: Record<string, string> = {};
  if (r.language === "node" && (r.packages || []).length) {
    if (!r.env_path || !fs.existsSync(path.join(r.env_path, "node_modules"))) fail(`The packages of '${r.name}' are not installed. Build it under Runtime Environments`);
    env.NODE_PATH = path.join(r.env_path, "node_modules");
  }
  if (r.language === "node") env.NODE_ENV = "production";
  return { exe, binDirs: [path.dirname(exe)], env };
};

export const envReady = (r: any) => !!r.env_path && fs.existsSync(path.join(r.env_path, READY_MARKER));

// Builds (or reuses) the environment. `update(values)` stores status / log on the runtime row.
export const prepareNativeEnvironment = async (r: any, force: boolean, update: (v: any) => Promise<void>) => {
  requireNativeEnabled();
  const exe = approvedExecutable(r.executable_path);
  const packages: string[] = r.packages || [];
  const hash = nativeHash({ mode: r.mode, language: r.language, executable_path: exe, packages });
  const needsDir = r.mode === "venv" || (r.language === "node" && packages.length > 0);
  const dir = needsDir ? path.join(etlConfig.native.root, "envs", `${r.name}-${hash.slice(0, 12)}`) : null;

  let log = "";
  const append = (s: string) => { log = (log + s + "\n").slice(-MAX_LOG); };
  let lastWrite = 0;
  const flush = async (force2 = false) => {
    if (force2 || Date.now() - lastWrite > 2000) { lastWrite = Date.now(); await update({ build_log: log }).catch(() => undefined); }
  };

  if (!force && r.build_hash === hash && (!dir || fs.existsSync(path.join(dir, READY_MARKER)))) {
    append(`Environment for '${r.name}' is already prepared (cached)${dir ? `: ${dir}` : ""}.`);
    await update({ status: "ready", build_log: `${r.build_log || ""}\n${log}`.slice(-MAX_LOG) });
    return;
  }

  const home = nativeDir("home", r.name);
  const timeoutMs = etlConfig.native.installTimeoutSec * 1000;
  const step = async (label: string, cmd: string, args: string[], cwd: string, binDirs: string[], extra: Record<string, string> = {}) => {
    append(`> ${label}`);
    await flush(true);
    const res = await runCollect(cmd, args, cwd, cleanEnv({ home, binDirs, extra, forInstall: true }), timeoutMs, (l) => { append(l); void flush(); });
    if (res.timedOut) throw new Error(`${label}: timed out`);
    if (res.exitCode !== 0) throw new Error(`${label}: exit code ${res.exitCode}`);
    return res.output;
  };

  try {
    await update({ status: "building", build_log: `Preparing ${r.mode} runtime '${r.name}' (${r.language})\n` });
    append(`Preparing ${r.mode} runtime '${r.name}' with ${exe}`);
    const version = (await step("Interpreter version", exe, ["--version"], home, [path.dirname(exe)])).trim().split("\n")[0];

    if (dir) {
      removeNativeDir(dir);
      fs.mkdirSync(dir, { recursive: true });
    }
    if (r.mode === "venv") {
      await step("Create virtual environment", exe, ["-m", "venv", dir!], home, [path.dirname(exe)]);
      const py = venvPython(dir!);
      if (packages.length) {
        fs.writeFileSync(path.join(dir!, "requirements.txt"), packages.join("\n") + "\n");
        await step("pip install -r requirements.txt", py, ["-m", "pip", "install", "--no-input", "--disable-pip-version-check", "-r", path.join(dir!, "requirements.txt")], dir!, [path.dirname(py)]);
      }
      await step("Installed packages", py, ["-m", "pip", "freeze", "--disable-pip-version-check"], dir!, [path.dirname(py)]);
    } else if (r.language === "python") {
      if (packages.length) {
        const names = packages.map((p) => p.split(/[\s\[<>=!~]/)[0]);
        const out = await step("Check approved packages are installed", exe, ["-m", "pip", "show", "--disable-pip-version-check", ...names], home, [path.dirname(exe)]).catch((e) => { throw new Error(`${errorText(e)}. Native Python uses the packages already installed for this interpreter; install them there, or use a virtual environment runtime`); });
        const found = new Set(Array.from(out.matchAll(/^Name:\s*(.+)$/gm)).map((m) => m[1].trim().toLowerCase().replace(/[-_.]+/g, "-")));
        const missing = names.filter((n) => !found.has(n.toLowerCase().replace(/[-_.]+/g, "-")));
        if (missing.length) throw new Error(`Not installed for this interpreter: ${missing.join(", ")}`);
      }
    } else if (packages.length) {
      fs.writeFileSync(path.join(dir!, "package.json"), nodePackageJson(packages));
      await step("npm install (install scripts disabled)", exe, [npmCli(exe), "install", "--omit=dev", "--ignore-scripts", "--no-audit", "--no-fund"], dir!, [path.dirname(exe)]);
    }

    if (dir) fs.writeFileSync(path.join(dir, READY_MARKER), new Date().toISOString());
    const previous = r.env_path;
    append(`Ready: ${version}${dir ? ` (${dir})` : ""}`);
    await update({ status: "ready", build_hash: hash, env_path: dir, built_at: new Date(), build_log: log });
    if (previous && previous !== dir) removeNativeDir(previous);
  } catch (e) {
    append(`Preparation failed: ${errorText(e)}`);
    await update({ status: "failed", build_log: log }).catch(() => undefined);
  }
};
