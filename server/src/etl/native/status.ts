// What the Runtime / Workspace pages need to know about native execution on this server.
import fs from "fs";
import models from "../../models";
import { etlConfig } from "../config";
import { fail, mustFind } from "../util";
import { describeExecutables, isNativeMode, listScriptFiles, requireNativeEnabled } from "./host";

let cache: { at: number; value: any } | null = null;

export const nativeStatus = async (canApprove: boolean) => {
  const n = etlConfig.native;
  const base = {
    enabled: n.enabled, platform: process.platform, canApprove,
    modes: [
      { mode: "docker", label: "Docker container", available: true },
      { mode: "native", label: "Native interpreter on the CX host", available: n.enabled },
      { mode: "venv", label: "Python virtual environment on the CX host", available: n.enabled },
    ],
  };
  if (!n.enabled) return { ...base, executables: [], allowedDirs: [] };
  if (!cache || Date.now() - cache.at > 60_000) {
    cache = {
      at: Date.now(),
      value: {
        executables: await describeExecutables(),
        allowedDirs: n.allowedDirs.map((p) => ({ path: p, exists: fs.existsSync(p) })),
      },
    };
  }
  return { ...base, ...cache.value };
};

export const nativeScriptFiles = async (runtimeId: number) => {
  requireNativeEnabled();
  const r: any = await mustFind(models.etl_runtime, runtimeId, "Runtime");
  if (!isNativeMode(r.mode)) fail("Trusted script files are only for native runtimes");
  if (!r.working_directory) return { workingDirectory: null, files: [] };
  return { workingDirectory: r.working_directory, files: listScriptFiles(r.working_directory, r.language) };
};
