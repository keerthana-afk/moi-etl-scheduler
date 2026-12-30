// Runs one approved script version with a native runtime (host Python, Python venv or host Node.js).
// Editor scripts are written to a per-run work folder that is deleted afterwards; trusted file scripts
// run in their working directory after their content is checked against the approved version.
import fs from "fs";
import path from "path";
import { ENTRY, verifyFileVersion } from "../scripts";
import { cleanEnv, nativeDir, ProcessResult, removeNativeDir, runProcess } from "./host";
import { nativeLaunch } from "./environments";

// Variables that change how the interpreter starts or where it loads code from are not taken from scripts.
const RESERVED = /^(PATH|PATHEXT|SYSTEMROOT|WINDIR|COMSPEC|TEMP|TMP|TMPDIR|HOME|USERPROFILE|APPDATA|LOCALAPPDATA|VIRTUAL_ENV|PYTHON[A-Z0-9_]*|NODE_[A-Z0-9_]*|NPM_[A-Z0-9_]*|LD_[A-Z0-9_]*|DYLD_[A-Z0-9_]*)$/i;

export interface NativeRunOptions {
  executionId: number;
  runtime: any;
  version: any;
  env: Record<string, string>;
  fileEnv?: Record<string, string>;
  timeoutMs: number;
  memoryMb: number;
  log: (message: string, level?: string) => void;
  onLine: (stream: "stdout" | "stderr", line: string) => void;
  onStarted: (h: { kill: () => Promise<void> }) => void;
}

export const runNativeScript = async (o: NativeRunOptions): Promise<ProcessResult> => {
  const language = o.version.language as "python" | "node";
  const launch = nativeLaunch(o.runtime);
  const runDir = nativeDir("runs", String(o.executionId));
  const dirs = { input: path.join(runDir, "input"), output: path.join(runDir, "output"), home: path.join(runDir, "home") };
  Object.values(dirs).forEach((d) => fs.mkdirSync(d, { recursive: true }));

  try {
    let scriptPath: string;
    let cwd: string;
    if (o.version.source_type === "file") {
      const file = verifyFileVersion(o.version, o.runtime);
      scriptPath = file.fullPath;
      cwd = o.runtime.working_directory;
      o.log(`Trusted script ${o.version.source_path} (content matches version ${o.version.version}); working directory ${cwd}`);
    } else {
      scriptPath = path.join(runDir, ENTRY[language]);
      fs.writeFileSync(scriptPath, o.version.source);
      cwd = runDir;
    }

    const userEnv: Record<string, string> = {};
    const skipped: string[] = [];
    for (const [k, v] of Object.entries(o.env)) {
      if (RESERVED.test(k)) skipped.push(k);
      else userEnv[k] = v;
    }
    if (skipped.length) o.log(`Not passed to a native run (reserved): ${skipped.join(", ")}`, "warn");

    const env = cleanEnv({
      home: dirs.home,
      binDirs: launch.binDirs,
      extra: { ...userEnv, ...launch.env, ETL_INPUT_DIR: dirs.input, ETL_OUTPUT_DIR: dirs.output, ETL_WORK_DIR: runDir, ...o.fileEnv },
    });
    o.log(`Interpreter ${launch.exe}`);
    return await runProcess({
      exe: launch.exe,
      args: language === "python" ? ["-u", scriptPath] : [scriptPath],
      cwd, env, timeoutMs: o.timeoutMs, memoryMb: o.memoryMb, onLine: o.onLine, onStarted: o.onStarted,
    });
  } finally {
    try {
      removeNativeDir(runDir);
    } catch (e: any) {
      o.log(`Could not remove the work folder: ${e?.message || e}`, "warn");
    }
  }
};
