// Isolated script containers through the Docker Engine API (no shell, no docker CLI).
// Used only by the CX server; nothing here is reachable from the browser directly.
import Docker from "dockerode";
import { createHash } from "crypto";
import { PassThrough, Readable } from "stream";
import { createReadStream } from "fs";
import { pipeline } from "stream/promises";
import type { StagedInput } from "../files/staging";
import tar from "tar-stream";
import { etlConfig } from "../config";
import { instanceId } from "../queue/redis";

export const SANDBOX_USER = "65534:65534"; // nobody:nogroup
export const LABEL = "cx.etl";
export const dockerQueueScope = { "cx.etl.queue": createHash("sha256").update(etlConfig.queuePrefix).digest("hex") };

let client: Docker | null = null;
export const docker = () => {
  if (!client) client = etlConfig.dockerSocket ? new Docker({ socketPath: etlConfig.dockerSocket }) : new Docker();
  return client;
};

export const imageExists = async (image: string) => {
  try {
    await docker().getImage(image).inspect();
    return true;
  } catch {
    return false;
  }
};

// Pulls an allow-listed base image if it is not present yet.
export const ensureBaseImage = async (image: string) => {
  if (await imageExists(image)) return;
  if (!etlConfig.allowedBaseImages.test(image)) throw new Error(`Base image '${image}' is not allowed`);
  const stream = await docker().pull(image);
  await new Promise<void>((resolve, reject) =>
    docker().modem.followProgress(stream, (err: any) => (err ? reject(err) : resolve())),
  );
};

export interface SandboxFile {
  path: string; // relative to /work
  content: string;
  mode?: number;
}

export interface SandboxOptions {
  image: string;
  cmd: string[];
  files: SandboxFile[];
  env: Record<string, string>;
  network: "none" | "bridge";
  memoryMb: number;
  cpus: number;
  timeoutMs: number;
  labels?: Record<string, string>;
  symlinks?: { path: string; target: string }[];
  stagedInputs?: StagedInput[];
  onOutput?: (archive: Readable) => Promise<void>;
  onLine?: (stream: "stdout" | "stderr", line: string) => void;
  onStarted?: (handle: SandboxHandle) => void;
  onLaunching?: () => void;
}

export interface SandboxHandle {
  containerId: string;
  kill: () => Promise<void>;
}

export interface SandboxResult {
  exitCode: number | null;
  timedOut: boolean;
  killed: boolean;
  durationMs: number;
  oomKilled: boolean;
}

// The work folder as a tar archive owned by the sandbox user (no host mounts).
const workArchive = (files: SandboxFile[], symlinks: { path: string; target: string }[] = [], staged: StagedInput[] = []) => {
  const pack = tar.pack();
  const [uid, gid] = SANDBOX_USER.split(":").map(Number);
  const dirs = new Set<string>(["work", "work/input", "work/output"]);
  for (const f of [...files, ...staged]) {
    const parts = `work/${f.path}`.split("/");
    for (let i = 2; i < parts.length; i++) dirs.add(parts.slice(0, i).join("/"));
  }
  for (const d of Array.from(dirs).sort()) pack.entry({ name: `${d}/`, type: "directory", mode: 0o755, uid, gid });
  for (const f of files) {
    if (f.path.includes("..") || f.path.startsWith("/")) throw new Error(`Invalid file path '${f.path}'`);
    pack.entry({ name: `work/${f.path}`, mode: f.mode ?? 0o644, uid, gid }, f.content);
  }
  for (const s of symlinks) pack.entry({ name: `work/${s.path}`, type: "symlink", linkname: s.target, uid, gid });
  const append = async () => {
    for (const f of staged) {
      const entry = pack.entry({ name: `work/${f.path}`, mode: 0o444, size: f.size, uid, gid });
      await pipeline(createReadStream(f.filename), entry);
    }
    pack.finalize();
  };
  void append().catch((e) => pack.destroy(e));
  return pack;
};

const lineSplitter = (stream: "stdout" | "stderr", onLine?: SandboxOptions["onLine"]) => {
  const pass = new PassThrough();
  let buffer = "";
  const emit = (line: string) => onLine?.(stream, line.length > etlConfig.maxLineLength ? `${line.slice(0, etlConfig.maxLineLength)} … [line truncated]` : line);
  pass.on("data", (chunk: Buffer) => {
    buffer += chunk.toString("utf8");
    let i: number;
    while ((i = buffer.indexOf("\n")) >= 0) {
      emit(buffer.slice(0, i).replace(/\r$/, ""));
      buffer = buffer.slice(i + 1);
    }
    if (buffer.length > etlConfig.maxLineLength * 4) {
      emit(buffer);
      buffer = "";
    }
  });
  pass.on("end", () => buffer && emit(buffer));
  return pass;
};

export const runSandboxed = async (o: SandboxOptions): Promise<SandboxResult> => {
  const d = docker();
  const memory = Math.round(o.memoryMb * 1024 * 1024);
  const container = await d.createContainer({
    Image: o.image,
    Cmd: o.cmd,
    Env: Object.entries(o.env).map(([k, v]) => `${k}=${v}`),
    WorkingDir: "/work",
    User: SANDBOX_USER,
    Labels: { [LABEL]: o.labels?.["cx.etl.kind"] === "agent" ? "1" : "2", "cx.etl.instance": instanceId, ...(o.labels || {}), ...dockerQueueScope },
    Tty: false,
    AttachStdout: true,
    AttachStderr: true,
    OpenStdin: false,
    NetworkDisabled: o.network === "none",
    HostConfig: {
      NetworkMode: o.network,
      ExtraHosts: o.network === "bridge" ? [`${etlConfig.dockerHostGateway}:host-gateway`] : undefined,
      Memory: memory,
      MemorySwap: memory, // no swap beyond the memory limit
      NanoCpus: Math.round(o.cpus * 1e9),
      PidsLimit: etlConfig.limits.pids,
      CapDrop: ["ALL"],
      SecurityOpt: ["no-new-privileges"],
      Privileged: false,
      Tmpfs: { "/tmp": "rw,nosuid,nodev,size=64m" },
      AutoRemove: false,
      LogConfig: { Type: "none", Config: {} }, // output is streamed to CX, not kept by Docker
    },
  });

  let killed = false;
  let timedOut = false;
  const kill = async () => {
    killed = true;
    await container.kill({ signal: "SIGKILL" }).catch(() => undefined);
  };
  const started = Date.now();
  try {
    const archive = workArchive(o.files, o.symlinks, o.stagedInputs);
    try { await container.putArchive(archive as any, { path: "/" }); }
    finally { archive.destroy(); }
    const stream: any = await container.attach({ stream: true, stdout: true, stderr: true });
    const out = lineSplitter("stdout", o.onLine);
    const err = lineSplitter("stderr", o.onLine);
    d.modem.demuxStream(stream, out, err);
    const streamDone = new Promise<void>((resolve) => {
      stream.on("end", resolve);
      stream.on("close", resolve);
      stream.on("error", () => resolve());
    });
    o.onLaunching?.();
    await container.start();
    o.onStarted?.({ containerId: container.id, kill });

    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<"timeout">((resolve) => {
      timer = setTimeout(() => resolve("timeout"), o.timeoutMs);
    });
    const outcome = await Promise.race([container.wait(), timeout]);
    clearTimeout(timer);
    if (outcome === "timeout") {
      timedOut = true;
      await kill();
      killed = false;
    }
    const final: any = outcome === "timeout" ? await container.wait().catch(() => ({ StatusCode: null })) : outcome;
    await Promise.race([streamDone, new Promise((r) => setTimeout(r, 2000))]);
    out.end();
    err.end();
    const state: any = await container.inspect().then((i) => i.State).catch(() => ({}));
    if (o.onOutput && final?.StatusCode === 0 && !timedOut && !killed && !state.OOMKilled) {
      await o.onOutput(await container.getArchive({ path: "/work/output" }) as Readable);
    }
    return {
      exitCode: typeof final?.StatusCode === "number" ? final.StatusCode : null,
      timedOut,
      killed,
      durationMs: Date.now() - started,
      oomKilled: !!state?.OOMKilled,
    };
  } finally {
    await container.remove({ force: true }).catch(() => undefined);
  }
};

// Removes ETL containers left behind (e.g. the server stopped mid-run). Returns how many were removed.
// Removes leftover ETL containers. With `shouldRemove`, only containers it approves (by labels) are removed,
// e.g. containers of CX processes that are no longer alive.
export const sweepContainers = async (filter: Record<string, string> = {}, shouldRemove?: (labels: Record<string, string>) => Promise<boolean> | boolean) => {
  const marker = filter["cx.etl.queue"] ? "2" : "1";
  const labels = [`${LABEL}=${marker}`, ...Object.entries(filter).map(([k, v]) => `${k}=${v}`)];
  const list = await docker().listContainers({ all: true, filters: { label: labels } });
  let removed = 0;
  for (const c of list) {
    if (shouldRemove && !(await shouldRemove(c.Labels || {}))) continue;
    await docker().getContainer(c.Id).remove({ force: true }).catch(() => undefined);
    removed++;
  }
  return removed;
};
