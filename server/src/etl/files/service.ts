import { col, fn, Op, Transaction } from "sequelize";
import models, { sequelize } from "../../models";
import { assertProject, canSee, Viewer } from "../access";
import { decryptJson, encryptJson } from "../crypto";
import { mustFind } from "../util";
import { optionsFrom, preview } from "./records";
import { approvedDirectory, approvedRoots, inside, keyPath, LocalStorage, ObjectStorage } from "./storage";

export const locationFor = async (viewer: Viewer, id: number) => {
  const location: any = await mustFind(models.etl_storage_location, id, "Storage location");
  assertProject(viewer, location.project_id, "Storage location");
  await mustFind(models.etl_project, location.project_id, "Project");
  return location;
};

export const storageFor = async (location: any) => {
  const c = location.config;
  if (location.mode === "local") return new LocalStorage(await approvedDirectory(c.directory));
  return new ObjectStorage(c.endpoint, c.bucket, c.prefix, c.region, decryptJson(location.secret));
};

const locationView = (row: any, admin: boolean) => ({
  id: row.id, projectId: row.project_id, name: row.name, mode: row.mode, ...(admin ? { config: row.config } : {}),
});

export const listLocations = async (viewer: Viewer) => ({
  administrator: viewer.all,
  approvedRoots: viewer.all ? approvedRoots() : [],
  locations: (await models.etl_storage_location.findAll({ order: [["name", "ASC"]] }))
    .filter((r: any) => canSee(viewer, r.project_id)).map((r: any) => locationView(r, viewer.all)),
});

export const saveLocation = async (viewer: Viewer, input: any) => {
  if (!viewer.all) throw new Error("Only a super administrator can configure storage");
  const name = String(input.name || "").trim();
  if (!name || name.length > 150) throw new Error("Enter a storage name up to 150 characters");
  const project: any = await mustFind(models.etl_project, Number(input.projectId), "Project");
  const existing = input.id ? await locationFor(viewer, Number(input.id)) : null;
  if (existing && (existing.project_id !== project.id || existing.mode !== input.mode)) throw new Error("The project and storage type are fixed after creation");
  let config: Record<string, string>;
  let secret: string | null = null;
  if (input.mode === "local") {
    config = { directory: await approvedDirectory(String(input.directory || "")) };
  } else if (input.mode === "s3") {
    const url = new URL(String(input.endpoint || ""));
    if (!["http:", "https:"].includes(url.protocol) || url.username || url.password || url.pathname !== "/" || url.search || url.hash) {
      throw new Error("Enter an HTTP or HTTPS S3 endpoint without a path or credentials");
    }
    const bucket = String(input.bucket || "");
    if (!/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/.test(bucket)) throw new Error("Enter a valid bucket name");
    config = { endpoint: url.origin, bucket, prefix: keyPath(input.prefix || "", true), region: String(input.region || "us-east-1") };
    if (!/^[a-z0-9-]{1,40}$/.test(config.region)) throw new Error("Enter a valid S3 region");
    if (input.accessKeyId || input.secretAccessKey) {
      if (!input.accessKeyId || !input.secretAccessKey) throw new Error("Provide both S3 credentials");
      secret = encryptJson({ accessKeyId: String(input.accessKeyId), secretAccessKey: String(input.secretAccessKey) });
    } else secret = existing?.secret || null;
    if (!secret) throw new Error("S3 credentials are required");
  } else throw new Error("Select local or S3 storage");
  if (existing && Object.keys(config).some((key) => config[key] !== existing.config[key])) throw new Error("Create a new storage location to change its source");
  try { await (await storageFor({ mode: input.mode, config, secret })).list(""); }
  catch { throw new Error("Unable to list the storage location. Verify the directory or the endpoint, bucket and credentials."); }
  return sequelize.transaction({ isolationLevel: Transaction.ISOLATION_LEVELS.SERIALIZABLE }, async (transaction) => {
    const rows: any[] = await models.etl_storage_location.findAll({ where: { mode: input.mode }, transaction });
    for (const row of rows) {
      if (row.id === existing?.id) continue;
      const other = row.config;
      const overlaps = input.mode === "local"
        ? inside(other.directory, config.directory) || inside(config.directory, other.directory)
        : other.endpoint === config.endpoint && other.bucket === config.bucket
          && (!config.prefix || !other.prefix || other.prefix === config.prefix || other.prefix.startsWith(config.prefix + "/") || config.prefix.startsWith(other.prefix + "/"));
      if (overlaps) throw new Error("The location overlaps a configured storage location");
    }
    const attributes = { name, project_id: project.id, mode: input.mode, config, secret };
    const saved = existing ? await existing.update(attributes, { transaction }) : await models.etl_storage_location.create(attributes, { transaction });
    return locationView(saved, true);
  });
};

export const listFiles = async (viewer: Viewer, id: number, folder: string, cursor?: string) => {
  const location = await locationFor(viewer, id);
  const storage = await storageFor(location);
  const result = await storage.list(keyPath(folder || "", true), false, cursor);
  const keys = result.files.map((f) => f.key);
  const newest: { id: number }[] = keys.length ? await models.etl_file_run.findAll({
    where: { location_id: id, file_key: { [Op.in]: keys } },
    attributes: [[fn("MAX", col("id")), "id"]], group: ["file_key"], raw: true,
  }) : [];
  const rows: any[] = newest.length ? await models.etl_file_run.findAll({
    where: { id: { [Op.in]: newest.map((row) => row.id) } },
  }) : [];
  const recent = new Map<string, any>();
  for (const r of rows) if (!recent.has(r.file_key)) recent.set(r.file_key, r);
  return {
    ...result,
    files: result.files.map(({ version, ...file }) => {
      const run = recent.get(file.key);
      const current = run?.metadata?.file?.version === version && run?.metadata?.file?.modifiedAt === file.modifiedAt;
      return { ...file, status: current ? run.status : "incoming", executionId: current ? run.execution_id : null };
    }),
  };
};

export const fileHistory = async (viewer: Viewer, id: number, before?: number) => {
  await locationFor(viewer, id);
  const rows: any[] = await models.etl_file_run.findAll({
    where: { location_id: id, ...(before ? { id: { [Op.lt]: before } } : {}) },
    limit: 100, order: [["id", "DESC"]],
  });
  return rows.map((r) => ({
    id: r.id, key: r.file_key, fingerprint: r.fingerprint, status: r.status, executionId: r.execution_id,
    triggerId: r.trigger_id, error: r.error, startedAt: r.createdAt, updatedAt: r.updatedAt, counts: r.metadata?.counts,
    previousExecutions: r.metadata?.previousExecutions || [], movement: r.metadata?.movement ?? null,
  }));
};

export const previewFile = async (viewer: Viewer, id: number, key: string, options: unknown) => {
  const storage = await storageFor(await locationFor(viewer, id));
  return preview(storage, await storage.stat(keyPath(key)), optionsFrom(options));
};

export const addFolder = async (viewer: Viewer, id: number, key: string) => {
  await (await storageFor(await locationFor(viewer, id))).folder(keyPath(key));
  return true;
};
