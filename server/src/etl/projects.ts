import { col, fn, Op } from "sequelize";
import models from "../models";
import { assertProject, canSee, parseRoleIds, Viewer } from "./access";
import { fail, mustFind, plain, text, unique } from "./util";

const COLORS = /^(blue|purple|green|orange|red|cyan|pink|gold|#[0-9a-f]{6})$/i;

const toJson = (p: any) => {
  const r = plain(p);
  return {
    id: r.id, name: r.name, description: r.description, color: r.color, accessRoleIds: parseRoleIds(r.access_role_ids),
    createdAt: r.created_at, updatedAt: r.updated_at,
  };
};

const countBy = async (model: any) => {
  const rows: any[] = await model.findAll({
    attributes: ["project_id", [fn("COUNT", col("id")), "n"]],
    where: { project_id: { [Op.ne]: null } },
    group: ["project_id"],
    raw: true,
  });
  return new Map<number, number>(rows.map((r) => [r.project_id, Number(r.n)]));
};

export const listProjects = async (viewer?: Viewer) => {
  const [projects, scripts, connections, jobs] = await Promise.all([
    models.etl_project.findAll({ order: [["name", "ASC"]] }),
    countBy(models.etl_script),
    countBy(models.etl_connection),
    countBy(models.etl_job),
  ]);
  return projects.filter((p: any) => !viewer || canSee(viewer, p.id)).map((p: any) => ({
    ...toJson(p),
    scriptCount: scripts.get(p.id) || 0,
    connectionCount: connections.get(p.id) || 0,
    jobCount: jobs.get(p.id) || 0,
  }));
};

// Role ids allowed to see a project (empty = every ETL user). Only existing roles are kept.
const accessRoles = async (input: unknown) => {
  if (input === undefined) return undefined;
  const ids = Array.isArray(input) ? input.map(Number).filter((n) => Number.isInteger(n) && n > 0) : parseRoleIds(input);
  if (!ids.length) return null;
  const found: any[] = await models.role.findAll({ where: { id: ids }, attributes: ["id"], raw: true });
  if (found.length !== new Set(ids).size) fail("Select existing roles for project access");
  return [...new Set(ids)].sort((a, b) => a - b).join(",");
};

export const saveProject = async (input: any, userId: number | null, viewer?: Viewer) => {
  if (input?.id && viewer) assertProject(viewer, (await mustFind(models.etl_project, input.id, "Project")).id, "This project");
  const name = text(input?.name, "Project name", 150, true)!;
  const description = text(input?.description, "Description", 1000);
  const color = text(input?.color, "Colour", 20);
  if (color && !COLORS.test(color)) fail("Select a valid folder colour");
  const values: any = { name, description, color, updated_by: userId };
  const roles = await accessRoles(input?.accessRoleIds);
  if (roles !== undefined) values.access_role_ids = roles;
  const saved = await unique(
    async () => (input?.id ? (await mustFind(models.etl_project, input.id, "Project")).update(values) : models.etl_project.create({ ...values, created_by: userId })),
    `A project named '${name}' already exists`,
  );
  return toJson(saved);
};

export const deleteProject = async (id: number, viewer?: Viewer) => {
  const project = await mustFind(models.etl_project, id, "Project");
  if (viewer) assertProject(viewer, project.id, "This project");
  const [scripts, connections, jobs, buckets, runtimes, storage, workflows, agents] = await Promise.all([
    models.etl_script.count({ where: { project_id: id } }),
    models.etl_connection.count({ where: { project_id: id } }),
    models.etl_job.count({ where: { project_id: id } }),
    models.etl_bucket.count({ where: { project_id: id } }),
    models.etl_runtime.count({ where: { project_id: id } }),
    models.etl_storage_location.count({ where: { project_id: id } }),
    models.etl_workflow.count({ where: { project_id: id } }),
    models.etl_agent.count({ where: { project_id: id } }),
  ]);
  if (scripts + connections + jobs + buckets > 0) fail("Move or delete the project's scripts and connections before deleting it");
  if (runtimes > 0) fail("A runtime belongs to this project; change or delete it first");
  if (storage > 0) fail("A storage location belongs to this project");
  if (workflows > 0) fail("A workflow belongs to this project");
  if (agents > 0) fail("This project has execution agents and their audit history");
  await project.destroy();
  return true;
};

export const resolveProjectId = async (value: unknown) => {
  if (value === undefined || value === null || value === "") return null;
  return (await mustFind(models.etl_project, value, "Project")).id as number;
};
