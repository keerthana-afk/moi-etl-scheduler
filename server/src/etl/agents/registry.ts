import { createHash, randomBytes } from "crypto";
import { col, fn, Op } from "sequelize";
import models from "../../models";
import { canSee, Viewer } from "../access";
import { fail, intIn, mustFind, text, unique } from "../util";

export const WORKER_MS = 10_000;
export const QUEUE_MS = 300_000;
export const digest = (value: string) => createHash("sha256").update(value).digest("hex");
export const token = () => randomBytes(32).toString("hex");
export const dateMs = (value: Date | null) => value ? new Date(value).getTime() : 0;
export const online = (agent: any) => agent.status === "online" && dateMs(agent.last_heartbeat_at) > Date.now() - 30_000;
export const safeError = "Agent execution was interrupted. Destination changes may have committed. Reconcile the destination before retrying.";

const toJson = (row: any, activeExecutions = 0) => ({
  id: row.id, name: row.name, projectId: row.project_id, concurrency: row.concurrency,
  status: row.status === "revoked" ? "revoked" : online(row) ? "online" : "offline",
  lastConnectedAt: row.last_heartbeat_at, capabilities: row.capabilities, version: row.version,
  hostname: row.capabilities?.hostname ?? null, activeExecutions,
});

export const agentsFor = async (viewer: Viewer) => {
  const rows: any[] = await models.etl_agent.findAll({ attributes: { exclude: ["token_hash"] }, order: [["name", "ASC"]] });
  const visible = rows.filter((row) => row.project_id && canSee(viewer, row.project_id));
  if (!visible.length) return [];
  const counts: any[] = await models.etl_agent_run.findAll({
    where: { agent_id: { [Op.in]: visible.map((row) => row.id) }, status: { [Op.in]: ["running", "stopping"] }, lease_until: { [Op.gt]: new Date() } },
    attributes: ["agent_id", [fn("COUNT", col("execution_id")), "count"]], group: ["agent_id"], raw: true,
  });
  const active = new Map(counts.map((row) => [row.agent_id, Number(row.count)]));
  return visible.map((row) => toJson(row, active.get(row.id)));
};

export const agentForProject = async (agentId: number, projectId: number | null) => {
  const agent: any = await mustFind(models.etl_agent, agentId, "Execution agent");
  if (!projectId || agent.project_id !== projectId) fail("Select an execution agent assigned to this project");
  if (agent.status === "revoked") fail("The execution agent is revoked");
  return agent;
};

export const manageAgent = async (viewer: Viewer, input: any) => {
  if (!viewer.all) fail("Only a super administrator can provision execution agents");
  const action = input?.action;
  if (action === "create") {
    const project: any = await mustFind(models.etl_project, input.projectId, "Project");
    const secret = token();
    const name = text(input.name, "Agent name", 150, true)!;
    const row: any = await unique(() => models.etl_agent.create({
      name, project_id: project.id, status: "offline", token_hash: digest(secret),
      concurrency: intIn(input.concurrency, "Agent concurrency", 1, 16, 1),
    }), "This agent name is already in use");
    return { ...toJson(row), token: row.id + "." + secret };
  }
  if (!["rotate", "revoke", "configure"].includes(action)) fail("Invalid agent action");
  const row: any = await mustFind(models.etl_agent, input.id, "Execution agent");
  if (!row.project_id) fail("Provision an agent with a project");
  if (action === "configure") {
    await row.update({ concurrency: intIn(input.concurrency, "Agent concurrency", 1, 16, 1) });
    return toJson(row);
  }
  const secret = action === "rotate" ? token() : null;
  await row.update({ token_hash: secret ? digest(secret) : null, status: secret ? "offline" : "revoked", capabilities: null });
  return { ...toJson(row), token: secret ? row.id + "." + secret : null };
};
