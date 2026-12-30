import { createHash } from "crypto";
import { createReadStream, createWriteStream, promises as fs } from "fs";
import { tmpdir } from "os";
import path from "path";
import { Readable, Transform } from "stream";
import { pipeline } from "stream/promises";
import tar from "tar-stream";
import models from "../../models";
import { Viewer } from "../access";
import { etlConfig } from "../config";
import { fail, mustFind } from "../util";
import { locationFor, storageFor } from "./service";
import { bounded, FileMetadata, fingerprint, joinKey, keyPath, LocalStorage, maxFileBytes, sha256, Storage } from "./storage";

const stagePrefix = "cx-etl-run-" + sha256(etlConfig.queuePrefix).slice(0, 12) + "-";

export interface StagedInput {
  path: string;
  filename: string;
  size: number;
}

export interface TestFileSelection {
  locationId: number;
  keys: string[];
}

const fileName = (key: string) => key.slice(key.lastIndexOf("/") + 1);
const TEST_FILE_LIMIT = 50;

export const authorizeTestFiles = async (selection: TestFileSelection, projectId: number | null, viewer?: Viewer) => {
  if (!projectId || !viewer) return fail("Assign the script to a project before selecting input files");
  if (!Array.isArray(selection.keys) || !selection.keys.length || selection.keys.length > TEST_FILE_LIMIT) {
    fail(`Select between 1 and ${TEST_FILE_LIMIT} input files`);
  }
  const keys = selection.keys.map((key) => {
    try { return keyPath(key); }
    catch { return fail("Select valid file paths from the storage location"); }
  });
  if (new Set(keys.map((key) => fileName(key).normalize("NFC").toLowerCase())).size !== keys.length) {
    fail("Select files with distinct filenames. Test inputs are copied into one directory.");
  }
  const location: any = await locationFor(viewer, selection.locationId);
  if (location.project_id !== projectId) fail("Select a storage location in the script's project");
  return { locationId: location.id as number, keys };
};

type WorkspaceFile = { file: FileMetadata; relative: string; hash: string };

export class FileWorkspace {
  private constructor(
    private readonly directory: string,
    private readonly storage: Storage,
    private readonly files: WorkspaceFile[],
    private readonly config: any,
    private readonly outputKey: string,
    private readonly directInput: string | null,
    readonly inputs: StagedInput[],
  ) {}

  get confirmExit() { return this.config.confirmExit === true; }
  get requiresCommit() { return this.config.successPolicy === "move" || this.config.disposition === "archive"; }
  get output() { return path.join(this.directory, "output"); }

  static async prepare(execution: any, native: boolean, sql: boolean, signal: AbortSignal) {
    const rows: any[] = await models.etl_file_run.findAll({ where: { execution_id: execution.id }, order: [["id", "ASC"]] });
    if (!rows.length) throw new Error("File execution has no inputs");
    const first = rows[0];
    const config = first.metadata.config;
    const trigger: any = await mustFind(models.etl_file_trigger, first.trigger_id, "File trigger");
    const location: any = await mustFind(models.etl_storage_location, first.location_id, "Storage location");
    const job: any = await mustFind(models.etl_job, execution.job_id, "Job");
    if (!trigger.enabled || trigger.job_id !== execution.job_id || location.project_id !== execution.project_id
      || job.project_id !== execution.project_id) throw new Error("The job or storage scope changed after the file was queued");
    const storage = await storageFor(location);
    const files = rows.map((row) => {
      const file = row.metadata.file as FileMetadata;
      const relative = keyPath(config.incoming ? file.key.slice(config.incoming.length + 1) : file.key);
      return { file, relative, hash: row.fingerprint };
    });
    await models.etl_file_run.update({ status: "processing" }, { where: { execution_id: execution.id } });
    const direct = native && config.nativeDirectory && storage instanceof LocalStorage
      ? await storage.resolve(config.incoming, false, true) : null;
    return FileWorkspace.stage(execution, storage, files, config, direct, sql, signal);
  }

  static async prepareTest(execution: any, selection: TestFileSelection, signal: AbortSignal) {
    const location: any = await mustFind(models.etl_storage_location, selection.locationId, "Storage location");
    if (!execution.project_id || location.project_id !== execution.project_id) fail("Select a storage location in the script's project");
    const storage = await storageFor(location);
    const files: WorkspaceFile[] = [];
    let totalBytes = 0;
    for (const key of selection.keys) {
      signal.throwIfAborted();
      const file = await storage.stat(key, signal);
      totalBytes += file.size;
      if (totalBytes > maxFileBytes()) fail("Selected input files exceed the configured storage size limit");
      files.push({ file, relative: fileName(key), hash: "" });
    }
    return FileWorkspace.stage(execution, storage, files, {}, null, false, signal);
  }

  private static async stage(execution: any, storage: Storage, files: WorkspaceFile[], config: any, direct: string | null, sql: boolean, signal: AbortSignal) {
    const directory = await fs.mkdtemp(path.join(tmpdir(), stagePrefix + execution.id + "-"));
    try {
      const inputs: StagedInput[] = [];
      await fs.mkdir(path.join(directory, "output"));
      for (const item of files) {
        signal.throwIfAborted();
        if (direct || sql) {
          if (await fingerprint(storage, item.file, signal) !== item.hash) throw new Error("The original file has changed");
          continue;
        }
        const filename = path.join(directory, "input", ...item.relative.split("/"));
        await fs.mkdir(path.dirname(filename), { recursive: true });
        const hash = createHash("sha256");
        const checksum = new Transform({ transform(chunk, _, done) { hash.update(chunk); done(null, chunk); } });
        await pipeline(await storage.open(item.file, signal), bounded(maxFileBytes(), item.file.size), checksum,
          createWriteStream(filename, { flags: "wx", mode: 0o600 }), { signal });
        const copiedHash = hash.digest("hex");
        if ((item.hash && copiedHash !== item.hash) || (await storage.stat(item.file.key, signal)).version !== item.file.version) throw new Error("The original file has changed");
        item.hash = copiedHash;
        inputs.push({ path: "input/" + item.relative, filename, size: item.file.size });
      }
      return new FileWorkspace(directory, storage, files, config, "output/" + execution.id + "/" + execution.attempt, direct, inputs);
    } catch (e) {
      await fs.rm(directory, { recursive: true, force: true });
      throw e;
    }
  }

  environment(mode: "native" | "docker" | "sql") {
    const input = mode === "native" ? this.directInput || path.join(this.directory, "input") : mode === "docker" ? "/work/input" : "";
    const output = mode === "native" ? this.output : mode === "docker" ? "/work/output" : "";
    const paths = this.files.map((item) => ({
      ...item.file, fingerprint: item.hash,
      path: !input ? item.file.key : mode === "native" ? path.join(input, item.relative) : input + "/" + item.relative,
    }));
    return {
      ETL_INPUT_DIR: input, ETL_OUTPUT_DIR: output, ETL_INPUT_FILE: paths.length === 1 ? paths[0].path : "",
      ETL_INPUT_FILES: JSON.stringify(paths), ETL_FILE_KEY: paths.length === 1 ? paths[0].key : "",
      ETL_FILE_FINGERPRINT: paths.length === 1 ? paths[0].fingerprint : "",
    };
  }

  async saveNativeOutput() {
    let bytes = 0;
    let count = 0;
    const visit = async (relative: string, depth: number) => {
      if (depth > 20) throw new Error("Output has too many nested directories");
      for (const entry of await fs.readdir(path.join(this.output, relative), { withFileTypes: true })) {
        const key = joinKey(relative, entry.name);
        if (entry.isDirectory()) { await visit(key, depth + 1); continue; }
        if (!entry.isFile()) throw new Error("Output contains an unsupported entry");
        const filename = path.join(this.output, key);
        const st = await fs.lstat(filename);
        bytes += st.size;
        if (!st.isFile() || st.nlink > 1 || bytes > maxFileBytes() || ++count > 1000) throw new Error("Output exceeds transfer limits");
        await this.storage.put(joinKey(this.outputKey, key), createReadStream(filename), st.size);
      }
    };
    await visit("", 0);
  }

  async saveDockerOutput(archive: Readable) {
    const extract = tar.extract();
    let bytes = 0;
    let count = 0;
    extract.on("entry", (header, stream, next) => {
      const copy = async () => {
        const relative = header.name.replace(/\/$/, "");
        if (header.type === "directory" && relative === "output") { stream.resume(); return; }
        if (!relative.startsWith("output/")) throw new Error("Invalid Docker output entry");
        const key = keyPath(relative.slice("output/".length));
        if (++count > 1000) throw new Error("Too many output entries");
        if (header.type === "directory") { stream.resume(); return; }
        if (header.type !== "file" || !Number.isSafeInteger(header.size) || header.size! < 0) throw new Error("Output contains an unsupported entry");
        bytes += header.size!;
        if (bytes > maxFileBytes()) throw new Error("Output exceeds transfer limits");
        await this.storage.put(joinKey(this.outputKey, key), stream as unknown as Readable, header.size);
      };
      void copy().then(() => next(), (e) => { extract.destroy(e); });
    });
    await pipeline(archive, bounded(maxFileBytes() + 8 * 1024 ** 2), extract);
  }

  async close() { await fs.rm(this.directory, { recursive: true, force: true }); }
}

export const sweepFileWorkspaces = async (activeWorker: (id: string | null) => Promise<boolean>) => {
  const root = tmpdir();
  const cutoff = Date.now() - 15 * 60_000;
  for (const entry of await fs.readdir(root, { withFileTypes: true })) {
    const match = entry.name.startsWith(stagePrefix) && /^(\d+)-[a-zA-Z0-9]{6}$/.exec(entry.name.slice(stagePrefix.length));
    if (!match || !entry.isDirectory()) continue;
    const directory = path.join(root, entry.name);
    const info = await fs.lstat(directory).catch(() => null);
    if (!info?.isDirectory() || info.mtimeMs > cutoff) continue;
    const execution: any = await models.etl_execution.findByPk(Number(match[1]));
    if (execution?.status === "running" && await activeWorker(execution.worker_id)) continue;
    await fs.rm(directory, { recursive: true, force: true });
  }
};
