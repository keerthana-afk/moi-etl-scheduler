import express, { Request } from "express";
import { Op } from "sequelize";
import models, { sequelize } from "../../models";
import { etlConfig } from "../config";
import { decryptJson, maskSecrets } from "../crypto";
import { execTopic } from "../executor";
import { busPublisher } from "../queue/redis";
import { dateMs, digest, token } from "./registry";

export const agentRouter = express.Router();
agentRouter.use((req, res, next) => {
  res.set("Cache-Control", "no-store");
  const peer = req.socket.remoteAddress?.replace(/^::ffff:/, "");
  const tlsProxy = peer && process.env.ETL_AGENT_TLS_PROXY_IP === peer && req.get("x-forwarded-proto") === "https";
  const localDev = process.env.ETL_AGENT_LOOPBACK_HTTP === "true" && (peer === "127.0.0.1" || peer === "::1");
  if (!req.secure && !tlsProxy && !localDev) return res.sendStatus(403);
  next();
});
agentRouter.use(express.json({ limit: "512kb" }));

const strings = (values: unknown, length: number): string[] =>
  Array.isArray(values) ? values.slice(0, 64).filter((value) => typeof value === "string").map((value) => value.slice(0, length)) : [];

const credentials = (req: Request) => {
  const match = /^Bearer ([1-9]\d{0,8})\.([a-f0-9]{64})$/.exec(req.get("authorization") || "");
  return match && { id: Number(match[1]), token_hash: digest(match[2]), status: { [Op.ne]: "revoked" } };
};

// Updating the agent first serializes claims and replies for this agent across CX instances.
agentRouter.post("/poll", async (req, res) => {
  const credential = credentials(req);
  if (!credential) return res.sendStatus(401);
  const body = req.body || {};
  const hostname = typeof body.hostname === "string" && /^[a-z0-9_.-]{1,253}$/i.test(body.hostname) ? body.hostname : null;
  const capabilities = {
    hostname,
    platform: String(body.platform || "").slice(0, 32), runtimes: strings(body.runtimes, 100), directories: strings(body.directories, 350),
    docker: body.docker === true, native: body.native === true, sql: body.sql === true,
  };
  const result = await sequelize.transaction(async (transaction) => {
    const [authenticated] = await models.etl_agent.update({
      last_heartbeat_at: new Date(), status: "online", version: String(body.version || "").slice(0, 50), capabilities,
    }, { where: credential, transaction });
    if (!authenticated) return null;
    if (body.available !== true) return { work: null };
    const agent: any = await models.etl_agent.findByPk(credential.id, { transaction });
    const now = new Date();
    const active = await models.etl_agent_run.count({
      where: { agent_id: agent.id, status: { [Op.in]: ["running", "stopping"] }, lease_until: { [Op.gt]: now } }, transaction,
    });
    if (active >= agent.concurrency) return { work: null };
    const pending: any = await models.etl_agent_run.findOne({
      where: { agent_id: agent.id, status: "pending", worker_until: { [Op.gt]: now }, deadline_at: { [Op.gt]: now } },
      order: [["execution_id", "ASC"]], transaction,
    });
    if (!pending) return { work: null };
    const execution: any = await models.etl_execution.findByPk(pending.execution_id, { transaction });
    if (!execution || execution.status !== "running" || execution.cancel_requested || execution.project_id !== agent.project_id) return { work: null };
    const { secrets, ...work } = decryptJson(pending.payload);
    const lease = token();
    const leaseMs = dateMs(pending.worker_until) - Date.now();
    if (leaseMs < 3000) return { work: null };
    const [claimed] = await models.etl_agent_run.update({
      status: "running", credential_hash: digest(lease), started_at: now, lease_until: new Date(Date.now() + leaseMs),
    }, { where: { execution_id: pending.execution_id, status: "pending" }, transaction });
    return { work: claimed ? { ...work, lease, leaseMs } : null };
  });
  return result ? res.json(result) : res.sendStatus(401);
});

agentRouter.post("/runs/:id", async (req, res) => {
  const credential = credentials(req);
  if (!credential) return res.sendStatus(401);
  const id = Number(req.params.id);
  const { lease, batch, lines, outcome } = req.body || {};
  if (!Number.isSafeInteger(id) || id < 1 || typeof lease !== "string" || !/^[a-f0-9]{64}$/.test(lease) ||
      !Number.isSafeInteger(batch) || batch < 1 || !Array.isArray(lines) || lines.length > 50 ||
      lines.some((line) => !line || !["stdout", "stderr", "system"].includes(line.stream) || typeof line.message !== "string")) {
    return res.sendStatus(400);
  }
  if (outcome && !["success", "failed", "cancelled", "timeout", "interrupted"].includes(outcome.status)) return res.sendStatus(400);
  const applied = await sequelize.transaction(async (transaction) => {
    const [authenticated] = await models.etl_agent.update({ last_heartbeat_at: new Date() }, { where: credential, transaction });
    if (!authenticated) return { code: 401 };
    const run: any = await models.etl_agent_run.findOne({
      where: { execution_id: id, agent_id: credential.id, credential_hash: digest(lease) }, transaction,
    });
    if (!run) return { code: 404 };
    if (run.status === "complete") return { code: 200, stop: true, leaseMs: 0 };
    const now = Date.now();
    if (now >= dateMs(run.lease_until) || !["running", "stopping"].includes(run.status)) return { code: 410 };
    if (batch > run.batch + 1) return { code: 409 };
    const execution: any = await models.etl_execution.findByPk(id, { transaction });
    if (!execution || execution.status !== "running") return { code: 410 };
    const stopping = execution.cancel_requested || run.status === "stopping" || dateMs(run.worker_until) <= now || dateMs(run.deadline_at) <= now;
    const leaseMs = stopping ? 0 : Math.max(0, Math.min(dateMs(run.worker_until), dateMs(run.deadline_at)) - now);
    if (batch <= run.batch) return { code: 200, stop: !!stopping, leaseMs: stopping ? 0 : Math.min(leaseMs, dateMs(run.lease_until) - now) };
    const { secrets = [] } = decryptJson(run.payload);
    const counts: Record<string, number> = {};
    for (const key of ["extracted", "transformed", "inserted", "updated", "rejected", "failed", "written"]) {
      const count = outcome?.metrics?.[key];
      if (Number.isSafeInteger(count) && count >= 0) counts[key] = count;
    }
    const [updated] = await models.etl_agent_run.update({
      batch, status: outcome ? "complete" : stopping ? "stopping" : "running",
      lease_until: new Date(stopping ? dateMs(run.lease_until) : now + leaseMs),
      ...(outcome ? { payload: null, result: {
        status: outcome.status, metrics: counts, exitCode: Number.isInteger(outcome.exitCode) ? outcome.exitCode : null,
        error: typeof outcome.error === "string" ? maskSecrets(outcome.error, secrets).slice(0, 4000) : null,
      } } : {}),
    }, { where: { execution_id: id, batch: run.batch, status: run.status }, transaction });
    if (!updated) return { code: 409 };
    const max = await models.etl_execution_log.max("seq", { where: { execution_id: id }, transaction });
    const seq = Number(max) || 0;
    const entries = lines.slice(0, Math.max(0, etlConfig.maxLogLines - seq)).map((line, index) => ({
      execution_id: id, seq: seq + index + 1, stream: line.stream, level: line.stream === "stderr" ? "error" : "info",
      message: maskSecrets(line.message, secrets).slice(0, etlConfig.maxLineLength), logged_at: new Date(),
    }));
    if (entries.length) await models.etl_execution_log.bulkCreate(entries, { transaction });
    return { code: 200, stop: !!stopping, cancelled: !!execution.cancel_requested, leaseMs, entries };
  });
  if (applied.code !== 200) return res.sendStatus(applied.code);
  if (applied.entries?.length) void busPublisher.publish(execTopic(id), { etlExecutionEvents: { executionId: id,
    lines: applied.entries.map((entry) => ({ ...entry, loggedAt: entry.logged_at })),
  } }).catch(() => undefined);
  return res.json({ stop: applied.stop, cancelled: applied.cancelled, leaseMs: applied.leaseMs });
});
