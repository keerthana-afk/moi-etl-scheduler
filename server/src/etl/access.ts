// Project-level access (Phase 3). A project may list the roles allowed to see it (access_role_ids);
// an empty list means every user with ETL permissions. Super-admin roles see every project.
// Items without a project are visible to every ETL user. Applies to projects, scripts, connections,
// jobs, schedules, executions, logs and live log subscriptions.
import models from "../models";
import { fail } from "./util";

export interface Viewer {
  userId: number | null;
  all: boolean;
  projects: Set<number>;
}

export const parseRoleIds = (value: unknown): number[] =>
  String(value || "").split(",").map((v) => Number(v.trim())).filter((n) => Number.isInteger(n) && n > 0);

export const viewerFor = async (ctx: any): Promise<Viewer> => {
  const user = ctx?.user;
  if (!user) fail("Unauthorized user");
  if (ctx.__etlViewer) return ctx.__etlViewer;
  const role: any = user.role_id ? await models.role.findByPk(user.role_id, { attributes: ["id", "is_super_admin"] }) : null;
  const superAdmin = !!role && (role.is_super_admin === true || role.is_super_admin === 1);
  const projects = new Set<number>();
  if (!superAdmin) {
    const rows: any[] = await models.etl_project.findAll({ attributes: ["id", "access_role_ids"], raw: true });
    for (const p of rows) {
      const roles = parseRoleIds(p.access_role_ids);
      if (!roles.length || roles.includes(Number(user.role_id))) projects.add(p.id);
    }
  }
  const viewer = { userId: user.id ?? null, all: superAdmin, projects };
  ctx.__etlViewer = viewer; // once per request
  return viewer;
};

export const canSee = (v: Viewer, projectId: number | null | undefined) => v.all || projectId == null || v.projects.has(Number(projectId));

export const assertProject = (v: Viewer, projectId: number | null | undefined, what = "This item") => {
  if (!canSee(v, projectId)) fail(`${what} belongs to a project you do not have access to`);
};

// For list queries: project ids the viewer may see (null = no restriction).
export const projectFilter = (v: Viewer) => (v.all ? null : [...v.projects]);

export const filterByProject = <T extends { projectId?: number | null }>(v: Viewer, rows: T[]) => rows.filter((r) => canSee(v, r.projectId));
