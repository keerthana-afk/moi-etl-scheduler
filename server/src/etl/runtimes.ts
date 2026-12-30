// Runtime environments: an allow-listed base image + approved packages, built once into a cached image.
import crypto from "crypto";
import tar from "tar-stream";
import models from "../models";
import { etlConfig } from "./config";
import { docker, ensureBaseImage, imageExists } from "./docker/sandbox";
import { errorText, fail, intIn, mustFind, plain, text, unique } from "./util";
import { allowedDirectory, approvedExecutable, isNativeMode, removeNativeDir, requireNativeEnabled } from "./native/host";
import { envReady, nativeHash, prepareNativeEnvironment } from "./native/environments";
import { resolveProjectId } from "./projects";

export type RuntimeLanguage = "python" | "node";
export type RuntimeMode = "docker" | "native" | "venv";
export const RUNTIME_MODES: RuntimeMode[] = ["docker", "native", "venv"];
const NATIVE_ONLY_ADMIN = "Only administrators with the 'Approve native ETL execution' permission can change native runtimes";
const DOCKERFILE_VERSION = "2";

// One package per entry. Strict patterns: values end up in requirements.txt / package.json only.
const PY_REQ = /^[A-Za-z0-9][A-Za-z0-9._-]*(\[[A-Za-z0-9,._-]+\])?(\s*(==|>=|<=|~=|!=|<|>)\s*[A-Za-z0-9.*+!_-]+(\s*,\s*(==|>=|<=|~=|!=|<|>)\s*[A-Za-z0-9.*+!_-]+)*)?$/;
const NODE_PKG = /^((@[a-z0-9-~][a-z0-9-._~]*\/)?[a-z0-9-~][a-z0-9-._~]*)(@([0-9A-Za-z.^~*+<>=|-]+))?$/;

export const pyName = (req: string) => req.split(/[\s\[<>=!~]/)[0].toLowerCase().replace(/[-_.]+/g, "-");
const pyPin = (req: string) => /==\s*([A-Za-z0-9.*+!_-]+)\s*$/.exec(req)?.[1] || null;

export const parsePackages = (language: RuntimeLanguage, input: unknown): string[] => {
  const list = (Array.isArray(input) ? input : String(input || "").split(/\r?\n/))
    .map((l) => String(l).replace(/#.*$/, "").trim())
    .filter(Boolean);
  if (list.length > 200) fail("A runtime can have at most 200 packages");
  for (const p of list) {
    if (language === "python" && !PY_REQ.test(p)) fail(`'${p}' is not a valid requirement (e.g. pandas==2.2.3)`);
    if (language === "node" && !NODE_PKG.test(p)) fail(`'${p}' is not a valid package (e.g. axios@1.7.9)`);
  }
  const names = list.map((p) => (language === "python" ? pyName(p) : NODE_PKG.exec(p)![1]));
  const dup = names.find((n, i) => names.indexOf(n) !== i);
  if (dup) fail(`Package '${dup}' is listed twice`);
  return list;
};

const toJson = (r: any) => {
  const p = plain(r);
  return {
    id: p.id, name: p.name, language: p.language, version: p.version, mode: p.mode || "docker",
    baseImage: isNativeMode(p.mode) ? null : p.image,
    executablePath: p.executable_path ?? null, workingDirectory: p.working_directory ?? null, projectId: p.project_id ?? null,
    envPath: p.env_path ?? null, approvedBy: p.approved_by ?? null, approvedAt: p.approved_at ?? null,
    nativeDisabled: isNativeMode(p.mode) && !etlConfig.native.enabled,
    packages: p.packages || [], limits: p.limits || {}, status: p.status, isBuiltin: !!p.is_builtin,
    builtImage: p.built_image, builtAt: p.built_at, updatedAt: p.updated_at,
  };
};

export const listRuntimes = async () => {
  const rows = await models.etl_runtime.findAll({ order: [["language", "ASC"], ["name", "ASC"]] });
  return Promise.all(rows.map(async (r: any) => {
    const j = toJson(r);
    // A ready runtime whose image / environment was deleted outside CX must be rebuilt.
    if (isNativeMode(j.mode)) {
      const needsDir = j.mode === "venv" || (j.language === "node" && j.packages.length > 0);
      if (j.status === "ready" && needsDir && !envReady(r)) return { ...j, status: "missing_image" };
      return j;
    }
    if (j.status === "ready" && j.builtImage && !(await imageExists(j.builtImage))) return { ...j, status: "missing_image" };
    return j;
  }));
};

export const getRuntime = async (id: number) => {
  const r: any = await mustFind(models.etl_runtime, id, "Runtime");
  return { ...toJson(r), buildLog: r.build_log || "" };
};

const limitsFrom = (input: any) => {
  const l = etlConfig.limits;
  return {
    memoryMb: intIn(input?.memoryMb, "Memory (MB)", 64, l.maxMemoryMb, l.defaultMemoryMb),
    cpus: Math.min(l.maxCpus, Math.max(0.1, Number(input?.cpus) || l.defaultCpus)),
    timeoutSec: intIn(input?.timeoutSec, "Timeout (s)", 5, l.maxTimeoutSec, l.defaultTimeoutSec),
  };
};

export const saveRuntime = async (input: any, userId: number | null, canApprove = false) => {
  const existing: any = input?.id ? await mustFind(models.etl_runtime, input.id, "Runtime") : null;
  const mode = (existing?.mode || input?.mode || "docker") as RuntimeMode;
  if (!RUNTIME_MODES.includes(mode)) fail("Execution mode must be docker, native or venv");
  if (existing && input?.mode && input.mode !== mode) fail("The execution mode of a runtime cannot be changed; create a new runtime");
  if (isNativeMode(mode)) return saveNativeRuntime(input, existing, mode, userId, canApprove);
  const language = (existing?.language || input?.language) as RuntimeLanguage;
  if (!["python", "node"].includes(language)) fail("Language must be python or node");
  const version = text(input?.version ?? existing?.version, "Version", 30, true)!;
  if (!/^[0-9][0-9A-Za-z._-]*$/.test(version)) fail("Version must look like 3.11 or 22");
  const baseImage = text(input?.baseImage, "Base image", 255) || (language === "python" ? `python:${version}-slim` : `node:${version}-alpine`);
  if (!etlConfig.allowedBaseImages.test(baseImage)) fail(`Base image '${baseImage}' is not allowed (allowed: ${etlConfig.allowedBaseImages.source})`);
  if (!baseImage.startsWith(language === "python" ? "python:" : "node:")) fail(`A ${language} runtime needs a ${language} base image`);
  const values: any = {
    name: existing?.is_builtin ? existing.name : text(input?.name, "Runtime name", 100, true),
    language,
    version: existing?.is_builtin ? existing.version : version,
    image: existing?.is_builtin ? existing.image : baseImage,
    packages: parsePackages(language, input?.packages ?? existing?.packages),
    limits: limitsFrom(input?.limits ?? existing?.limits),
    updated_by: userId,
  };
  if (!/^[a-z0-9][a-z0-9._-]{0,99}$/.test(values.name)) fail("Runtime name: lower-case letters, digits, '.', '_' or '-'");
  const changed = !existing || buildHash(values) !== existing.build_hash;
  if (changed && existing?.status === "building") fail("The runtime is being built; wait until the build finishes");
  if (changed) values.status = "pending";
  const saved = await unique(
    async () => (existing ? existing.update(values) : models.etl_runtime.create({ ...values, created_by: userId, is_builtin: false })),
    `A runtime named '${values.name}' already exists`,
  );
  return toJson(saved);
};

// Native runtimes: an approved interpreter (ETL_NATIVE_EXECUTABLES), optional working directory for
// trusted scripts (inside ETL_NATIVE_ALLOWED_DIRS) and approved packages. Administrators only.
const saveNativeRuntime = async (input: any, existing: any, mode: RuntimeMode, userId: number | null, canApprove: boolean) => {
  requireNativeEnabled();
  if (!canApprove) fail(NATIVE_ONLY_ADMIN);
  const language = (existing?.language || input?.language) as RuntimeLanguage;
  if (!["python", "node"].includes(language)) fail("Language must be python or node");
  if (mode === "venv" && language !== "python") fail("Virtual environments are for Python. A native Node.js runtime installs its packages into its own folder");
  const version = text(input?.version ?? existing?.version, "Version", 30) || "host";
  if (!/^[0-9A-Za-z][0-9A-Za-z._-]*$/.test(version)) fail("Version must look like 3.11 or 22");
  const values: any = {
    name: text(input?.name ?? existing?.name, "Runtime name", 100, true),
    language, mode, version,
    image: `${mode}:${language}`,
    executable_path: approvedExecutable(input?.executablePath ?? existing?.executable_path),
    working_directory: input && "workingDirectory" in input ? allowedDirectory(input.workingDirectory) : existing?.working_directory ?? null,
    project_id: input && "projectId" in input ? await resolveProjectId(input.projectId) : existing?.project_id ?? null,
    packages: parsePackages(language, input?.packages ?? existing?.packages),
    limits: limitsFrom(input?.limits ?? existing?.limits),
    updated_by: userId, approved_by: userId, approved_at: new Date(),
  };
  if (!/^[a-z0-9][a-z0-9._-]{0,99}$/.test(values.name)) fail("Runtime name: lower-case letters, digits, '.', '_' or '-'");
  const changed = !existing || nativeHash(values) !== existing.build_hash;
  if (changed && existing?.status === "building") fail("The runtime is being prepared; wait until it finishes");
  if (changed) values.status = "pending";
  const saved = await unique(
    async () => (existing ? existing.update(values) : models.etl_runtime.create({ ...values, created_by: userId, is_builtin: false })),
    `A runtime named '${values.name}' already exists`,
  );
  return toJson(saved);
};

export const deleteRuntime = async (id: number, canApprove = false) => {
  const r: any = await mustFind(models.etl_runtime, id, "Runtime");
  if (r.is_builtin) fail("Built-in runtimes cannot be deleted");
  if (isNativeMode(r.mode) && !canApprove) fail(NATIVE_ONLY_ADMIN);
  const used = await models.etl_script.count({ where: { runtime_id: id } });
  if (used) fail(`${used} script(s) use this runtime`);
  if (r.status === "building") fail("Wait until the build finishes");
  await r.destroy();
  if (isNativeMode(r.mode)) removeNativeDir(r.env_path);
  else if (r.built_image) await docker().getImage(r.built_image).remove().catch(() => undefined);
  return true;
};

const buildHash = (r: { language: string; image: string; packages: string[] }) =>
  crypto.createHash("sha256").update(JSON.stringify([DOCKERFILE_VERSION, r.language, r.image, [...(r.packages || [])].sort()])).digest("hex");

const dockerfile = (language: RuntimeLanguage, base: string) =>
  language === "python"
    ? `FROM ${base}
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_NO_CACHE_DIR=1
COPY requirements.txt /opt/etl/requirements.txt
RUN python --version && if [ -s /opt/etl/requirements.txt ]; then pip install --no-cache-dir -r /opt/etl/requirements.txt; fi
RUN pip freeze > /opt/etl/installed.txt && cat /opt/etl/installed.txt
RUN mkdir -p /work && chown 65534:65534 /work
WORKDIR /work
USER 65534:65534
`
    : `FROM ${base}
WORKDIR /opt/etl
COPY package.json /opt/etl/package.json
RUN node --version && npm install --omit=dev --no-audit --no-fund --ignore-scripts
RUN npm ls --depth=0 || true
ENV NODE_PATH=/opt/etl/node_modules NODE_ENV=production
RUN mkdir -p /work && chown 65534:65534 /work
WORKDIR /work
USER 65534:65534
`;

const nodePackageJson = (packages: string[]) => {
  const dependencies: Record<string, string> = {};
  for (const p of packages) {
    const m = NODE_PKG.exec(p)!;
    dependencies[m[1]] = m[4] || "latest";
  }
  return JSON.stringify({ name: "cx-etl-runtime", private: true, dependencies }, null, 2);
};

const building = new Set<number>();
const MAX_BUILD_LOG = 200_000;

// Starts a build in the background; the runtime row shows the status and the log.
export const buildRuntime = async (id: number, force = false, canApprove = false) => {
  const r: any = await mustFind(models.etl_runtime, id, "Runtime");
  if (building.has(id) || r.status === "building") fail("This runtime is already being built");
  if (isNativeMode(r.mode)) {
    requireNativeEnabled();
    if (!canApprove) fail(NATIVE_ONLY_ADMIN);
    const update = async (v: any) => { await r.update(v); };
    const cached = !force && r.status === "ready" && r.build_hash === nativeHash({ mode: r.mode, language: r.language, executable_path: r.executable_path, packages: r.packages || [] })
      && (envReady(r) || !(r.mode === "venv" || (r.language === "node" && (r.packages || []).length)));
    building.add(id);
    const job = prepareNativeEnvironment(r, force, update).finally(() => building.delete(id));
    if (cached) await job;
    else await r.update({ status: "building" });
    return toJson(r);
  }
  const hash = buildHash({ language: r.language, image: r.image, packages: r.packages || [] });
  const tag = `${etlConfig.runtimeImagePrefix}/${r.name}:${hash.slice(0, 12)}`;
  if (!force && (await imageExists(tag))) {
    await r.update({ status: "ready", built_image: tag, build_hash: hash, built_at: r.built_at || new Date(), build_log: `${r.build_log || ""}\nImage ${tag} already built (cached).`.slice(-MAX_BUILD_LOG) });
    return toJson(r);
  }
  building.add(id);
  await r.update({ status: "building", build_log: `Building ${tag} from ${r.image}\n` });
  void runBuild(r, tag, hash).finally(() => building.delete(id));
  return toJson(r);
};

const runBuild = async (r: any, tag: string, hash: string) => {
  let log = `Building ${tag} from ${r.image}\n`;
  const append = (s: string) => {
    log = (log + s).slice(-MAX_BUILD_LOG);
  };
  const previous = r.built_image;
  try {
    await ensureBaseImage(r.image);
    const pack = tar.pack();
    pack.entry({ name: "Dockerfile" }, dockerfile(r.language, r.image));
    if (r.language === "python") pack.entry({ name: "requirements.txt" }, (r.packages || []).join("\n") + "\n");
    else pack.entry({ name: "package.json" }, nodePackageJson(r.packages || []));
    pack.finalize();
    const stream = await docker().buildImage(pack as any, {
      t: tag, forcerm: true, labels: { "cx.etl.runtime": r.name, "cx.etl.hash": hash },
    });
    let lastWrite = Date.now();
    await Promise.race([
      new Promise<void>((resolve, reject) =>
        docker().modem.followProgress(
          stream,
          (err: any, output: any[]) => {
            const e = err || output?.find((o) => o.error);
            e ? reject(new Error(e.error || e.message || String(e))) : resolve();
          },
          (event: any) => {
            if (event.stream) append(event.stream);
            if (event.error) append(`ERROR: ${event.error}\n`);
            if (Date.now() - lastWrite > 2000) {
              lastWrite = Date.now();
              void r.update({ build_log: log }).catch(() => undefined);
            }
          },
        ),
      ),
      new Promise<void>((_, reject) => setTimeout(() => reject(new Error("Build timed out")), etlConfig.limits.buildTimeoutSec * 1000)),
    ]);
    append(`\nBuilt ${tag}\n`);
    await r.update({ status: "ready", built_image: tag, build_hash: hash, built_at: new Date(), build_log: log });
    if (previous && previous !== tag) await docker().getImage(previous).remove().catch(() => undefined);
  } catch (e) {
    append(`\nBuild failed: ${errorText(e)}\n`);
    await r.update({ status: "failed", build_log: log }).catch(() => undefined);
  }
};

// After a restart, a build that was running cannot finish.
export const recoverRuntimeBuilds = async () => {
  const [count] = await models.etl_runtime.update(
    { status: "failed" },
    { where: { status: "building" } },
  );
  return count;
};

// The image a script runs in: the built runtime image (must be ready).
export const readyImage = async (runtimeId: number) => {
  const r: any = await mustFind(models.etl_runtime, runtimeId, "Runtime");
  if (isNativeMode(r.mode)) fail(`Runtime '${r.name}' is a ${r.mode} runtime, not a Docker image`);
  if (r.status !== "ready" || !r.built_image) fail(`Runtime '${r.name}' is not built yet. Build it under Runtime Environments`);
  if (!(await imageExists(r.built_image))) fail(`The image of runtime '${r.name}' is missing. Rebuild it under Runtime Environments`);
  return { runtime: r, image: r.built_image as string };
};

// Checks a script's requirements.txt / package.json against the runtime's approved packages.
// A native runtime ready to run: enabled on this server and prepared.
export const readyNativeRuntime = async (runtimeId: number) => {
  const r: any = await mustFind(models.etl_runtime, runtimeId, "Runtime");
  if (!isNativeMode(r.mode)) fail(`Runtime '${r.name}' is a Docker runtime`);
  requireNativeEnabled();
  if (r.status !== "ready") fail(`Runtime '${r.name}' is not prepared yet. Build it under Runtime Environments`);
  return r;
};

export const checkDependencies = (language: RuntimeLanguage, dependencies: string | null | undefined, runtime: any): string[] => {
  const errors: string[] = [];
  const approved: string[] = runtime?.packages || [];
  const text = String(dependencies || "").trim();
  if (!text) return errors;
  if (language === "python") {
    const approvedByName = new Map(approved.map((p) => [pyName(p), p]));
    text.split(/\r?\n/).forEach((raw, i) => {
      const line = raw.replace(/#.*$/, "").trim();
      if (!line) return;
      if (line.startsWith("-") || /:\/\//.test(line)) {
        errors.push(`requirements.txt line ${i + 1}: options, URLs and other files are not allowed`);
        return;
      }
      if (!PY_REQ.test(line)) {
        errors.push(`requirements.txt line ${i + 1}: '${line}' is not a valid requirement`);
        return;
      }
      const name = pyName(line);
      const ok = approvedByName.get(name);
      if (!ok) errors.push(`requirements.txt line ${i + 1}: '${name}' is not approved in runtime '${runtime.name}'. Add it there and rebuild`);
      else if (pyPin(line) && pyPin(ok) && pyPin(line) !== pyPin(ok)) errors.push(`requirements.txt line ${i + 1}: '${name}' ${pyPin(line)} requested, runtime has ${pyPin(ok)}`);
    });
  } else {
    let pkg: any;
    try {
      pkg = JSON.parse(text);
    } catch (e) {
      return [`package.json is not valid JSON: ${errorText(e)}`];
    }
    const names = new Set(approved.map((p) => NODE_PKG.exec(p)?.[1]));
    for (const name of Object.keys(pkg?.dependencies || {})) {
      if (!names.has(name)) errors.push(`package.json: '${name}' is not approved in runtime '${runtime.name}'. Add it there and rebuild`);
    }
    if (pkg?.scripts && Object.keys(pkg.scripts).length) errors.push("package.json: 'scripts' are not run; remove them");
  }
  return errors;
};
