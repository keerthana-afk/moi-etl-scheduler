import { createHash, randomUUID } from "crypto";
import { createReadStream, createWriteStream, promises as fs } from "fs";
import path from "path";
import { Readable, Transform } from "stream";
import { pipeline } from "stream/promises";
import { DeleteObjectCommand, GetObjectCommand, HeadObjectCommand, ListObjectsV2Command, PutObjectCommand, S3Client } from "@aws-sdk/client-s3";
import { Upload } from "@aws-sdk/lib-storage";

export const setting = (key: string, fallback: number) => {
  const value = Number(process.env[key]);
  return Number.isSafeInteger(value) && value > 0 ? value : fallback;
};
export const maxFileBytes = () => setting("ETL_FILE_MAX_BYTES", 512 * 1024 ** 2);
export const maxExpandedBytes = () => setting("ETL_FILE_MAX_EXPANDED_BYTES", 1024 ** 3);
export const keyPath = (key: unknown, empty = false): string => {
  if (empty && key === "") return "";
  if (typeof key !== "string" || !key || key.length > 700) throw new Error("Invalid storage path");
  for (const part of key.split("/")) {
    if (!part || part.length > 240 || part === "." || part === ".." || /[\\:\x00-\x1f<>|?*"\x7f]/.test(part)
      || /[ .]$/.test(part) || /^(con|prn|aux|nul|com[0-9¹²³]|lpt[0-9¹²³])(?:\.|$)/i.test(part)
      || part.startsWith(".cx-upload-")) throw new Error("Invalid storage path");
  }
  return key;
};
export const joinKey = (parent: string, child: string) => keyPath(parent ? parent + "/" + child : child);
export const sha256 = (data: string) => createHash("sha256").update(data).digest("hex");
export const inside = (root: string, candidate: string) => {
  const rel = path.relative(root, candidate);
  return rel !== ".." && !rel.startsWith(".." + path.sep) && !path.isAbsolute(rel);
};
export const bounded = (limit: number, expected?: number) => {
  let size = 0;
  return new Transform({
    transform(chunk, _, done) {
      size += chunk.length;
      done(size > limit ? new Error("File exceeds the configured size limit") : null, chunk);
    },
    flush(done) { done(expected != null && size !== expected ? new Error("File size changed during transfer") : null); },
  });
};
export interface FileMetadata {
  key: string;
  size: number;
  modifiedAt: string;
  createdAt: string | null;
  version: string;
}
export interface Storage {
  list(prefix: string, deep?: boolean, cursor?: string): Promise<{ files: FileMetadata[]; folders: string[]; next: string | null }>;
  stat(key: string, signal?: AbortSignal): Promise<FileMetadata>;
  open(file: FileMetadata, signal?: AbortSignal): Promise<Readable>;
  put(key: string, source: Readable, size?: number): Promise<void>;
  folder(key: string): Promise<void>;
}
export const approvedRoots = () => (process.env.ETL_LOCAL_STORAGE_ROOTS || "").split(";").map((p) => p.trim()).filter(path.isAbsolute);
export const approvedDirectory = async (folder: string) => {
  if (!path.isAbsolute(folder)) throw new Error("Enter an absolute approved directory");
  const target = await fs.realpath(folder);
  for (const configured of approvedRoots()) {
    const root = await fs.realpath(configured).catch(() => null);
    if (root && inside(root, target) && (await fs.stat(target)).isDirectory()) return target;
  }
  throw new Error("Directory is outside ETL_LOCAL_STORAGE_ROOTS");
};

export class LocalStorage implements Storage {
  constructor(readonly root: string) {}

  async resolve(key: string, create = false, directory = false) {
    let current = this.root;
    const parts = keyPath(key, true).split("/").filter(Boolean);
    for (const [index, part] of parts.entries()) {
      current = path.join(current, part);
      const dir = index < parts.length - 1 || directory;
      if (dir && create) await fs.mkdir(current).catch((e) => { if (e.code !== "EEXIST") throw e; });
      const st = await fs.lstat(current).catch((e) => { if (e.code !== "ENOENT" || !create || dir) throw e; });
      if (st && (st.isSymbolicLink() || (dir ? !st.isDirectory() : !st.isFile() || st.nlink > 1)
        || !inside(this.root, await fs.realpath(current)))) throw new Error("Unsupported filesystem entry");
    }
    return current;
  }

  private metadata(key: string, st: import("fs").BigIntStats): FileMetadata {
    return {
      key, size: Number(st.size), modifiedAt: new Date(Number(st.mtimeMs)).toISOString(),
      createdAt: Number(st.birthtimeMs) > 0 ? new Date(Number(st.birthtimeMs)).toISOString() : null,
      version: [st.dev, st.ino, st.size, st.mtimeNs, st.ctimeNs].join(":"),
    };
  }

  async stat(key: string) {
    const filename = await fs.realpath(await this.resolve(key));
    const st = await fs.stat(filename, { bigint: true });
    if (!st.isFile() || Number(st.nlink) > 1) throw new Error("Expected a regular file");
    if (!inside(this.root, filename)) throw new Error("File is outside the storage directory");
    return this.metadata(path.relative(this.root, filename).split(path.sep).join("/"), st);
  }

  async open(file: FileMetadata) {
    const handle = await fs.open(await this.resolve(file.key), "r");
    try {
      const st = await handle.stat({ bigint: true });
      if (!st.isFile() || Number(st.nlink) > 1 || this.metadata(file.key, st).version !== file.version) throw new Error("File changed before transfer");
      return handle.createReadStream();
    } catch (e) { await handle.close(); throw e; }
  }

  async list(prefix: string, deep = false, cursor?: string) {
    const files: FileMetadata[] = [];
    const folders: string[] = [];
    let last: string | null = null;
    const visit = async (key: string, depth: number): Promise<boolean> => {
      if (depth > 25) throw new Error("Folder nesting limit exceeded");
      const entries = await fs.readdir(await this.resolve(key, false, true), { withFileTypes: true });
      const order = (e: (typeof entries)[number]) => e.name + (deep && e.isDirectory() ? "/" : "");
      entries.sort((a, b) => order(a) < order(b) ? -1 : 1);
      for (const entry of entries) {
        let name: string;
        try { name = joinKey(key, entry.name); } catch { continue; }
        if (entry.isDirectory() && deep) {
          if (await visit(name, depth + 1)) return true;
        } else if ((entry.isDirectory() || entry.isFile()) && (!cursor || name > cursor)) {
          if (files.length + folders.length >= 250) return true;
          if (entry.isDirectory()) folders.push(name);
          else {
            try { files.push(await this.stat(name)); }
            catch (e: any) { if (e.code === "ENOENT" || e.message === "Unsupported filesystem entry") continue; throw e; }
          }
          last = name;
        }
      }
      return false;
    };
    const more = await visit(prefix, 0);
    return { files, folders, next: more ? last : null };
  }

  async put(key: string, source: Readable, size?: number) {
    const destination = await this.resolve(key, true);
    const temporary = path.join(path.dirname(destination), ".cx-upload-" + randomUUID());
    try {
      await pipeline(source, bounded(maxFileBytes(), size), createWriteStream(temporary, { flags: "wx", mode: 0o600 }));
      await this.resolve(key, true);
      await fs.link(temporary, destination);
    } finally { await fs.unlink(temporary).catch(() => undefined); }
  }
  async folder(key: string) { await this.resolve(key, true, true); }

  // The verified archive already exists. Quarantine the source so a producer replacing the input
  // between checks cannot cause a new file to be deleted. Keep the quarantine recoverable by row id.
  async removeArchivedSource(file: FileMetadata, hash: string, rowId: number) {
    const source = await this.resolve(file.key, true);
    const held = path.join(path.dirname(source), `.cx-upload-move-${rowId}`);
    const inspect = (filename: string) => fs.lstat(filename, { bigint: true }).catch((error) => {
      if (error.code === "ENOENT") return null;
      throw error;
    });
    if (!(await inspect(held))) {
      if (!(await inspect(source))) return; // Recovery after the verified move already completed.
      if (await fingerprint(this, file) !== hash) throw new Error("The source has changed");
      await fs.rename(source, held);
    }
    const stat = await inspect(held);
    const same = stat?.isFile() && Number(stat.nlink) === 1 && this.metadata(file.key, stat).version.split(":").slice(0, -1).join(":")
      === file.version.split(":").slice(0, -1).join(":");
    if (!same) {
      if (stat?.isFile() && !stat.isSymbolicLink()) {
        await fs.link(held, source); // Fails if a new upload already occupies the original path.
        await fs.unlink(held);
      }
      throw new Error("The source changed during the move. Review the input and archive.");
    }
    const digest = createHash("sha256");
    await pipeline(createReadStream(held), bounded(maxFileBytes(), file.size), digest);
    if (digest.digest("hex") !== hash) {
      await fs.link(held, source);
      await fs.unlink(held);
      throw new Error("The source changed during the move");
    }
    await fs.unlink(held);
  }
}

const conditionalDeleteChecks = new Map<string, Promise<void>>();

export class ObjectStorage implements Storage {
  private readonly client: S3Client;
  constructor(private readonly endpoint: string, private readonly bucket: string, private readonly prefix: string, region: string,
    credentials: { accessKeyId: string; secretAccessKey: string }) {
    this.client = new S3Client({
      endpoint, region, credentials, forcePathStyle: true,
      requestChecksumCalculation: "WHEN_REQUIRED", responseChecksumValidation: "WHEN_REQUIRED",
      requestHandler: { requestTimeout: 30_000, connectionTimeout: 5_000 },
    });
  }
  private key(key: string) { return (this.prefix ? this.prefix + "/" : "") + keyPath(key, true); }
  async checkConnectivity(signal: AbortSignal) {
    await this.client.send(new ListObjectsV2Command({ Bucket: this.bucket, Prefix: this.key(""), MaxKeys: 1 }), { abortSignal: signal });
  }

  async list(prefix: string, deep = false, cursor?: string) {
    const result = await this.client.send(new ListObjectsV2Command({
      Bucket: this.bucket, Prefix: this.key(prefix) + (prefix ? "/" : ""), Delimiter: deep ? undefined : "/",
      MaxKeys: 250, ContinuationToken: cursor,
    }));
    const offset = this.prefix ? this.prefix.length + 1 : 0;
    const valid = (value: string) => { try { return keyPath(value); } catch { return ""; } };
    const folders = (result.CommonPrefixes || []).map((p) => valid((p.Prefix || "").slice(offset, -1))).filter(Boolean);
    const files = (result.Contents || []).flatMap((item) => {
      const key = valid((item.Key || "").slice(offset));
      return key ? [{ key, size: item.Size || 0, modifiedAt: item.LastModified?.toISOString() || "", createdAt: null, version: item.ETag || "" }] : [];
    });
    return { folders, files, next: result.NextContinuationToken || null };
  }
  async stat(key: string, signal?: AbortSignal): Promise<FileMetadata> {
    const item = await this.client.send(new HeadObjectCommand({ Bucket: this.bucket, Key: this.key(key) }), { abortSignal: signal });
    return {
      key, size: item.ContentLength || 0, modifiedAt: item.LastModified?.toISOString() || "",
      createdAt: item.LastModified?.toISOString() || null, version: item.ETag || "",
    };
  }
  async open(file: FileMetadata, signal?: AbortSignal) {
    const result = await this.client.send(new GetObjectCommand({
      Bucket: this.bucket, Key: this.key(file.key), IfMatch: file.version || undefined,
    }), { abortSignal: signal });
    return result.Body as Readable;
  }
  async put(key: string, source: Readable, size?: number) {
    const body = bounded(maxFileBytes(), size);
    const transfer = new Upload({
      client: this.client, queueSize: 2, partSize: 8 * 1024 ** 2,
      params: { Bucket: this.bucket, Key: this.key(key), Body: body, ContentLength: size, IfNoneMatch: "*" },
    });
    await Promise.all([pipeline(source, body), transfer.done()]).catch(async (e) => {
      body.destroy();
      await transfer.abort().catch(() => undefined);
      throw e;
    });
  }
  async folder(key: string) {
    await this.client.send(new PutObjectCommand({ Bucket: this.bucket, Key: this.key(key) + "/", Body: "", IfNoneMatch: "*" }));
  }

  async checkConditionalDelete() {
    const target = JSON.stringify([this.endpoint, this.bucket]);
    let check = conditionalDeleteChecks.get(target);
    if (!check) {
      check = this.probeConditionalDelete().catch((error) => {
        conditionalDeleteChecks.delete(target);
        throw error;
      });
      if (conditionalDeleteChecks.size < 100) conditionalDeleteChecks.set(target, check);
    }
    await check;
  }

  private async probeConditionalDelete() {
    // Some compatible endpoints ignore If-Match on DeleteObject. Probe a disposable object
    // before allowing any source deletion. An endpoint that ignores it can only delete the probe.
    const key = this.key("processing/delete-check-" + randomUUID());
    const object = { Bucket: this.bucket, Key: key };
    await this.client.send(new PutObjectCommand({ ...object, Body: "CX ETL conditional delete check", IfNoneMatch: "*" }));
    try {
      const result = await this.client.send(new DeleteObjectCommand({ ...object, IfMatch: '"00000000000000000000000000000000"' }))
        .then(() => 0, (error) => error.$metadata?.httpStatusCode);
      if (result !== 412) throw new Error("The S3 endpoint did not verify conditional deletion. Select Copy for this location.");
    } finally { await this.client.send(new DeleteObjectCommand(object)); }
  }

  async removeArchivedSource(file: FileMetadata, hash: string) {
    const stat = () => this.stat(file.key).catch((error) => {
      if (error.$metadata?.httpStatusCode === 404) return null;
      throw error;
    });
    const current = await stat();
    if (!current) return;
    if (!file.version || file.modifiedAt !== current.modifiedAt || await fingerprint(this, file) !== hash) {
      throw new Error("The original object changed before removal");
    }
    await this.checkConditionalDelete();
    await this.client.send(new DeleteObjectCommand({ Bucket: this.bucket, Key: this.key(file.key), IfMatch: file.version }));
    const remaining = await stat();
    if (remaining?.version === file.version && remaining.modifiedAt === file.modifiedAt) throw new Error("The original object is still present after deletion");
  }
}

export const fingerprint = async (storage: Storage, file: FileMetadata, signal?: AbortSignal) => {
  if (file.size > maxFileBytes()) throw new Error("File exceeds the configured size limit");
  const hash = createHash("sha256");
  await pipeline(await storage.open(file, signal), bounded(maxFileBytes(), file.size), hash, { signal });
  if ((await storage.stat(file.key, signal)).version !== file.version) throw new Error("File changed during validation");
  return hash.digest("hex");
};
