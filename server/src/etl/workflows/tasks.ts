import models from "../../models";
import { Active, publishStatus, RunLog, RunOutcome } from "../executor";
import { runImport } from "../files/import";
import { locationFor, storageFor } from "../files/service";
import { optionsFrom, preview } from "../files/records";
import { fingerprint, joinKey, keyPath } from "../files/storage";
import { busPublisher, instanceId } from "../queue/redis";
import { errorText } from "../util";
import { WorkflowExecution, workflowViewer } from "./service";
import { transfer } from "./transfer";

interface InputFile { locationId: number; key: string; version?: string; sha256?: string }

const inputFiles = ({ run, node }: WorkflowExecution): InputFile[] => node.config.key
  ? [{ locationId: Number(node.config.locationId), key: keyPath(node.config.key) }]
  : run.context?.files || [];

export const executeTask = async (execution: any, context: WorkflowExecution, state: Active, log: RunLog): Promise<RunOutcome> => {
  const { step, run, node } = context;
  const viewer = workflowViewer(run.project_id);
  const started = new Date();
  const controller = new AbortController();
  state.kill = async () => { controller.abort(); };
  const signal = controller.signal;
  if (state.cancelRequested) controller.abort();
  let timedOut = false;
  const timer = setTimeout(() => { timedOut = true; controller.abort(); }, node.timeoutSec * 1000);
  let summary: Record<string, number> = {};
  let status = "success";
  let error: string | null = null;

  try {
    await execution.update({ status: "running", started_at: started, finished_at: null, worker_id: instanceId });
    await publishStatus(busPublisher, execution);
    log.system("Workflow step: " + node.name);
    signal.throwIfAborted();
    if (node.kind === "transfer") {
      const result = await transfer(viewer, run.project_id, node.config, step.id,
        run.workflow_id + "/" + node.id, new Date(run.started_at || run.createdAt), signal, (message) => log.system(message), run.context?.receiptKey);
      summary = { ...result.metrics };
      if (result.failed) throw new Error(result.failed + " destination(s) failed. Committed destinations will be reused on retry.");
    } else {
      const files = inputFiles(context);
      if (!files.length) throw new Error("This workflow step needs an input file");
      for (const input of files) {
        signal.throwIfAborted();
        const location = await locationFor(viewer, input.locationId);
        if (location.project_id !== run.project_id) throw new Error("File location belongs to a different project");
        const storage = await storageFor(location);
        const file = await storage.stat(input.key);
        if (input.version && input.version !== file.version) throw new Error("Incoming file changed after the workflow was queued");
        if (node.kind === "import") {
          const result = await runImport(viewer, { ...node.config, locationId: input.locationId, key: file.key }, signal);
          if (result.status !== "processed") throw new Error("The file import rolled back. Check the mapping and target constraints.");
          const duplicate = "duplicate" in result && result.duplicate;
          const inserted = duplicate ? result.previousInserted || 0 : result.inserted;
          summary.inserted = (summary.inserted || 0) + inserted;
          summary.rejected = (summary.rejected || 0) + result.rejected;
          summary.extracted = (summary.extracted || 0) + inserted + result.rejected;
          log.system(duplicate ? "Reused the committed file import" : "File import committed " + inserted + " rows");
        } else if (node.kind === "validate") {
          const result = await preview(storage, file, optionsFrom(node.config.options));
          if (!result.fields.length) throw new Error("The file has no columns");
          summary.files = (summary.files || 0) + 1;
          log.system("Validated " + result.fields.length + " columns in " + file.key);
        } else {
          const folder = keyPath(node.config.folder || "processed");
          const destination = joinKey(joinKey(folder, "workflow-" + run.id + "-" + step.id), file.key);
          const digest = input.sha256 || await fingerprint(storage, file, signal);
          const existing = await storage.stat(destination).catch(() => null);
          if (!existing) await storage.put(destination, await storage.open(file), file.size);
          if (await fingerprint(storage, await storage.stat(destination), signal) !== digest) {
            throw new Error("Archived file does not match the original");
          }
          summary.files = (summary.files || 0) + 1;
          log.system("Archived file at " + destination);
        }
      }
    }
    signal.throwIfAborted();
  } catch (e) {
    status = state.cancelRequested ? "cancelled" : timedOut ? "timeout" : "failed";
    error = state.cancelRequested ? "Workflow step cancelled" : timedOut ? "Workflow step timed out" : errorText(e).slice(0, 1000);
    log.system(error, "error");
  } finally {
    clearTimeout(timer);
  }

  await models.etl_workflow_step.update({ summary }, { where: { id: step.id, execution_id: execution.id } });
  await execution.update({
    rows_read: summary.extracted ?? null, rows_written: summary.inserted != null ? summary.inserted + (summary.updated || 0) : null,
    rows_inserted: summary.inserted ?? null, rows_updated: summary.updated ?? null, rows_failed: summary.rejected ?? null,
    duration_ms: Date.now() - started.getTime(),
  });
  return { status, error };
};
