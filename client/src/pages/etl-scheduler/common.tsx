// Small shared pieces for the ETL Scheduler pages (status tags, labels, formatting).
import { Tag, Tooltip } from "antd";
import dayjs from "dayjs";

export const LANGUAGE_LABEL: Record<string, string> = { python: "Python", node: "Node.js", sql: "SQL" };
export const LANGUAGE_ICON: Record<string, string> = { python: "brand-python", node: "brand-nodejs", sql: "database" };

export const MODE_LABEL: Record<string, string> = { docker: "Docker", native: "Native (host)", venv: "Python venv (host)" };
export const ModeTag = ({ mode }: { mode?: string | null }) => (
  <Tag color={mode === "docker" || !mode ? "blue" : mode === "venv" ? "purple" : "orange"} className="m-0">{MODE_LABEL[mode || "docker"] || mode}</Tag>
);

export const ENGINE_LABEL: Record<string, string> = {
  postgres: "PostgreSQL", mssql: "SQL Server", mysql: "MySQL", mongodb: "MongoDB", opensearch: "OpenSearch",
};

const RUN_COLORS: Record<string, string> = {
  success: "green", failed: "red", timeout: "orange", cancelled: "default", running: "processing", queued: "blue", skipped: "gold",
};
const RUN_LABELS: Record<string, string> = { timeout: "Timed out" };

export const RunStatusTag = ({ status }: { status?: string | null }) =>
  status ? <Tag color={RUN_COLORS[status] || "default"} className="m-0 text-capitalize">{RUN_LABELS[status] || status}</Tag> : <span className="text-gray-400">—</span>;

export const RUN_STATUSES = ["queued", "running", "success", "failed", "cancelled", "skipped", "timeout"];
export const TRIGGER_LABEL: Record<string, string> = { test: "Test run", manual: "Manual", schedule: "Schedule", retry: "Retry", file: "File", "file-scan": "File scan", workflow: "Workflow" };
export const TriggerTypeTag = ({ type }: { type?: string | null }) =>
  type ? <Tag color={type === "schedule" ? "geekblue" : type === "retry" ? "volcano" : type === "test" ? "default" : "cyan"} className="m-0">{TRIGGER_LABEL[type] || type}</Tag> : null;

export const SCHEDULE_STATUS: Record<string, [string, string]> = { active: ["green", "Active"], paused: ["gold", "Paused"], disabled: ["default", "Disabled"] };
export const ScheduleStatusTag = ({ status }: { status: string }) => {
  const [color, label] = SCHEDULE_STATUS[status] || ["default", status];
  return <Tag color={color} className="m-0">{label}</Tag>;
};

export const LOAD_STRATEGY_LABEL: Record<string, string> = {
  read_only: "Read only (no writes)", upsert: "Upsert / merge", delete_insert: "Delete + insert (window)",
  truncate_load: "Truncate + load", append: "Append (not safe to repeat)",
};

const RUNTIME_COLORS: Record<string, [string, string]> = {
  ready: ["green", "Ready"], pending: ["gold", "Not built"], building: ["processing", "Building"],
  failed: ["red", "Build failed"], missing_image: ["orange", "Image missing"],
};
export const RuntimeStatusTag = ({ status }: { status: string }) => {
  const [color, label] = RUNTIME_COLORS[status] || ["default", status];
  return <Tag color={color} className="m-0">{label}</Tag>;
};

export const ValidationTag = ({ status }: { status?: string | null }) =>
  status === "valid" ? <Tag color="green" className="m-0">Valid</Tag>
    : status === "invalid" ? <Tag color="red" className="m-0">Invalid</Tag>
      : <Tag className="m-0">Not validated</Tag>;

export const ConnTestTag = ({ status, message, at }: { status?: string | null; message?: string | null; at?: string | null }) => {
  if (!status) return <span className="text-gray-400">Not tested</span>;
  const passed = status === "ok";
  return (
    <Tooltip title={<>{message}{at ? <div className="opacity-75 mt-1">{fmtTime(at)}</div> : null}</>}>
      <Tag color={passed ? "green" : "red"} className="m-0">{passed ? "OK" : "Failed"}</Tag>
    </Tooltip>
  );
};

export const fmtTime = (t?: string | null) => (t ? dayjs(t).format("DD MMM YYYY HH:mm:ss") : "—");
export const fmtRelative = (t?: string | null) => {
  if (!t) return "";
  const diff = dayjs(t).diff(dayjs(), "second");
  const a = Math.abs(diff);
  const v = a < 60 ? `${a} s` : a < 3600 ? `${Math.round(a / 60)} min` : a < 86400 ? `${Math.round(a / 3600)} h` : `${Math.round(a / 86400)} d`;
  return diff >= 0 ? `in ${v}` : `${v} ago`;
};
export const fmtCount = (n?: number | null) => (n == null ? "—" : n.toLocaleString());
export const fmtDuration = (ms?: number | null) =>
  ms == null ? "—" : ms < 1000 ? `${ms} ms` : ms < 60000 ? `${(ms / 1000).toFixed(1)} s` : `${Math.floor(ms / 60000)} m ${Math.round((ms % 60000) / 1000)} s`;

export const ACTIVE_RUN = ["queued", "running"];
