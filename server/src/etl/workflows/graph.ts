import { etlConfig } from "../config";

export type StepKind = "job" | "script" | "transfer" | "import" | "validate" | "archive";
export type EdgeCondition = "success" | "failure" | "always";

export interface Step {
  id: string;
  name: string;
  kind: StepKind;
  jobId?: number;
  scriptId?: number;
  timeoutSec: number;
  retries: number;
  x: number;
  y: number;
  config: any;
}

export interface Dependency { from: string; to: string; when: EdgeCondition }
export interface Definition {
  nodes: Step[];
  edges: Dependency[];
  cron: string | null;
  timezone: string;
  fileTriggerId: number | null;
  fileStep: string | null;
}

const kinds: StepKind[] = ["job", "script", "transfer", "import", "validate", "archive"];
const conditions: EdgeCondition[] = ["success", "failure", "always"];

export const normalizeGraph = (input: any): Pick<Definition, "nodes" | "edges"> => {
  if (!Array.isArray(input?.nodes) || !input.nodes.length || input.nodes.length > 100 || !Array.isArray(input.edges) || input.edges.length > 500) {
    throw new Error("A workflow needs 1–100 steps and at most 500 dependencies");
  }
  if (Buffer.byteLength(JSON.stringify(input)) > 512 * 1024) throw new Error("The workflow exceeds the definition size limit");
  const nodes: Step[] = input.nodes.map((node: any) => {
    if (!node || typeof node.id !== "string" || !/^[A-Za-z0-9_-]{1,64}$/.test(node.id) || !kinds.includes(node.kind)) throw new Error("Invalid workflow step");
    const name = String(node.name ?? "").trim();
    const timeoutSec = Number(node.timeoutSec ?? etlConfig.limits.defaultTimeoutSec);
    const retries = Number(node.retries ?? 0);
    if (!name || name.length > 150 || !Number.isInteger(timeoutSec) || timeoutSec < 1 || timeoutSec > etlConfig.limits.maxTimeoutSec ||
      !Number.isInteger(retries) || retries < 0 || retries > 10) throw new Error("Invalid step name, timeout or retry limit");
    const config = node.config && typeof node.config === "object" && !Array.isArray(node.config) ? node.config : {};
    if (config.agentId != null && (!["job", "script"].includes(node.kind) || !Number.isSafeInteger(config.agentId) || config.agentId < 1)) {
      throw new Error("Select a valid execution agent for a job or script step");
    }
    return {
      id: node.id, name, kind: node.kind, jobId: node.kind === "job" ? Number(node.jobId) : undefined,
      scriptId: node.kind === "script" ? Number(node.scriptId) : undefined, timeoutSec, retries,
      x: Number.isFinite(node.x) ? node.x : 0, y: Number.isFinite(node.y) ? node.y : 0,
      config,
    };
  });
  const counts = new Map(nodes.map((node) => [node.id, 0]));
  if (counts.size !== nodes.length) throw new Error("Workflow step IDs must be unique");
  const pairs = new Set<string>();
  const next = new Map<string, string[]>();
  const edges: Dependency[] = input.edges.map((edge: Dependency) => {
    if (!edge || !counts.has(edge.from) || !counts.has(edge.to) || !conditions.includes(edge.when)) throw new Error("Invalid workflow dependency");
    const pair = edge.from + ":" + edge.to;
    if (pairs.has(pair)) throw new Error("Only one dependency is allowed between two steps");
    pairs.add(pair);
    counts.set(edge.to, counts.get(edge.to)! + 1);
    const outgoing = next.get(edge.from) ?? [];
    outgoing.push(edge.to);
    next.set(edge.from, outgoing);
    return { from: edge.from, to: edge.to, when: edge.when };
  });
  const ready = nodes.filter((node) => counts.get(node.id) === 0).map((node) => node.id);
  for (let index = 0; index < ready.length; index++) {
    for (const child of next.get(ready[index]) || []) {
      const count = counts.get(child)! - 1;
      counts.set(child, count);
      if (count === 0) ready.push(child);
    }
  }
  if (ready.length !== nodes.length) throw new Error("A workflow cannot contain a circular dependency");
  return { nodes, edges };
};

export const terminal = (status: string) => ["success", "failed", "cancelled", "skipped", "timeout"].includes(status);

export const dependencyStatus = (edges: Dependency[], states: ReadonlyMap<string, string>) => {
  const statuses = edges.map((edge) => ({ edge, status: states.get(edge.from) ?? "pending" }));
  if (statuses.some(({ status }) => !terminal(status))) return "pending";
  return statuses.every(({ edge, status }) => status !== "skipped" && (
    edge.when === "always" || (edge.when === "success" ? status === "success" : ["failed", "timeout"].includes(status))
  )) ? "ready" : "skipped";
};

export const descendants = (edges: Dependency[], start: string) => {
  const found = new Set([start]);
  for (const id of found) for (const edge of edges) if (edge.from === id) found.add(edge.to);
  return found;
};
