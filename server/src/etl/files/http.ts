import { createHash, timingSafeEqual } from "crypto";
import express, { Request, Response } from "express";
import path from "path";
import { pipeline } from "stream/promises";
import models from "../../models";
import authContext from "../../utils/auth-context";
import { viewerFor } from "../access";
import { etlConfig } from "../config";
import { locationFor, storageFor } from "./service";
import { bounded, keyPath, maxFileBytes } from "./storage";
import { signalObjectArrival } from "./triggers";

export const fileRouter = express.Router();

const permission = async (req: Request, res: Response, write: boolean) => {
  if (!etlConfig.enabled) { res.sendStatus(404); return null; }
  const ctx = await authContext({ req, res });
  if (!ctx.user) { res.sendStatus(401); return null; }
  const permissions: string[] = ctx.user.permissions;
  if (!permissions.includes("manageEtlScheduler") && (write || !permissions.includes("viewEtlScheduler"))) {
    res.sendStatus(403);
    return null;
  }
  return viewerFor(ctx);
};

fileRouter.get("/:id/content", async (req, res) => {
  const viewer = await permission(req, res, false);
  if (!viewer) return;
  try {
    const location = await locationFor(viewer, Number(req.params.id));
    const store = await storageFor(location);
    const file = await store.stat(keyPath(req.query.key));
    if (file.size > maxFileBytes()) { res.sendStatus(413); return; }
    const content = await store.open(file);
    res.attachment(path.posix.basename(file.key));
    res.set({ "Content-Type": "application/octet-stream", "Content-Length": String(file.size), "X-Content-Type-Options": "nosniff", "Cache-Control": "private, no-store" });
    await pipeline(content, bounded(maxFileBytes(), file.size), res);
  } catch {
    if (!res.headersSent && !res.destroyed) res.sendStatus(404);
  }
});

fileRouter.put("/:id/content", async (req, res) => {
  const viewer = await permission(req, res, true);
  if (!viewer) return;
  if (!req.is("application/octet-stream")) { res.sendStatus(415); return; }
  const length = Number(req.get("content-length"));
  if (!Number.isSafeInteger(length) || length < 0) { res.sendStatus(411); return; }
  if (length > maxFileBytes()) { res.sendStatus(413); return; }
  try {
    const location = await locationFor(viewer, Number(req.params.id));
    const store = await storageFor(location);
    await store.put(keyPath(req.query.key), req, length);
    res.status(201).end();
  } catch (error: any) {
    if (!res.headersSent && !res.destroyed) {
      res.status(error.code === "EEXIST" || error.$metadata?.httpStatusCode === 412 ? 409 : 400)
        .json({ message: "Could not upload. Check the storage path, permissions and whether the file already exists." });
    }
  }
});

fileRouter.post("/:id/events", express.json({ limit: "128kb" }), async (req, res) => {
  const secret = process.env.ETL_S3_EVENT_SECRET;
  const submitted = req.get("authorization") || "";
  const digest = (s: string) => createHash("sha256").update(s).digest();
  if (!etlConfig.enabled || !secret || !timingSafeEqual(digest(submitted), digest("Bearer " + secret))) {
    res.sendStatus(401);
    return;
  }
  const location: any = await models.etl_storage_location.findByPk(Number(req.params.id));
  if (!location || location.mode !== "s3") { res.sendStatus(404); return; }
  const notifications = req.body?.Records;
  if (!Array.isArray(notifications)) { res.sendStatus(400); return; }
  const prefix = location.config.prefix;
  if (notifications.some((event) => {
    if (!/^(s3:)?ObjectCreated:/.test(String(event?.eventName || "")) || event?.s3?.bucket?.name !== location.config.bucket) return false;
    try {
      const key = decodeURIComponent(String(event.s3.object.key).replace(/\+/g, " "));
      return !prefix || key.startsWith(prefix + "/");
    } catch { return false; }
  })) signalObjectArrival(location.id);
  res.sendStatus(202);
});
