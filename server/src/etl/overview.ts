import { cast, col, fn, Op, WhereOptions } from "sequelize";
import models, { sequelize } from "../models";
import { assertProject, projectFilter, Viewer } from "./access";
import { etlConfig } from "./config";
import { decorateExecutions, STATUSES } from "./history";
import { nextRuns, serverTimezone } from "./schedule";
import { fail } from "./util";

const DAY = 86_400_000;
const isoDay = (date: Date) => date.toISOString().slice(0, 10);
const rangeDate = (value: string) => {
  const date = new Date(value + "T00:00:00Z");
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value) || !Number.isFinite(+date) || isoDay(date) !== value) fail("Use a valid date (YYYY-MM-DD)");
  return date;
};
const newCounts = () => Object.fromEntries(STATUSES.map((status) => [status, 0]));
type ScheduleKind = "job" | "folder_scan" | "workflow";

export const overviewFor = async (viewer: Viewer, filters: { projectId?: number; from?: string; to?: string } = {}) => {
  const { projectId } = filters;
  assertProject(viewer, projectId, "The selected project");
  const now = new Date();
  const last = rangeDate(filters.to ?? isoDay(now));
  const first = filters.from == null ? new Date(+last - 6 * DAY) : rangeDate(filters.from);
  const days = (+last - +first) / DAY + 1;
  if (days < 1 || days > 90) fail("Choose a date range of 1 to 90 days");
  const allowed = projectFilter(viewer);
  const allowedIds = { [Op.in]: allowed?.length ? allowed : [-1] };
  const scope: WhereOptions = projectId != null ? { project_id: projectId } : allowed
    ? { [Op.or]: [{ project_id: null }, { project_id: allowedIds }] } : {};
  const projectScope = projectId != null ? { id: projectId } : allowed ? { id: allowedIds } : {};
  const tracked = { ...scope, trigger_type: { [Op.notIn]: ["file-scan", "test"] } };
  const dateScope = { created_at: { [Op.gte]: first, [Op.lt]: new Date(+last + DAY) } };
  const day = cast(sequelize.getDialect() === "postgres" ? fn("timezone", "UTC", col("created_at")) : col("created_at"), "DATE");
  const completed = { [Op.in]: ["success", "failed", "timeout", "skipped", "cancelled"] };

  const [projects, scripts, jobs, statuses, liveCounts, liveRows, recent, folderScans] = await Promise.all([
    models.etl_project.count({ where: projectScope }),
    models.etl_script.count({ where: scope }),
    models.etl_job.findAll({ where: scope, attributes: ["id", "name", "status", "project_id"] }),
    models.etl_execution.findAll({
      where: { ...tracked, ...dateScope, status: completed },
      attributes: [[day, "day"], "status", [fn("COUNT", col("id")), "count"]],
      group: [day, "status"], raw: true,
    }),
    models.etl_execution.findAll({
      where: { ...tracked, status: { [Op.in]: ["running", "queued"] } },
      attributes: ["status", [fn("COUNT", col("id")), "count"]], group: ["status"], raw: true,
    }),
    models.etl_execution.findAll({
      where: { ...tracked, status: { [Op.in]: ["running", "queued"] } }, order: [["created_at", "ASC"], ["id", "ASC"]], limit: 8,
    }),
    models.etl_execution.findAll({
      where: { ...scope, ...dateScope, trigger_type: { [Op.ne]: "test" } },
      order: [["created_at", "DESC"], ["id", "DESC"]], limit: 12,
    }),
    models.etl_execution.count({ where: { ...scope, ...dateScope, trigger_type: "file-scan" } }),
  ]);
  const status = newCounts();
  const live = newCounts();
  const trend = new Map(Array.from({ length: days }, (_, i) => [isoDay(new Date(+first + i * DAY)), newCounts()]));
  for (const row of statuses as any[]) {
    const counts = trend.get(row.day instanceof Date ? isoDay(row.day) : String(row.day).slice(0, 10));
    status[row.status] += Number(row.count);
    if (counts) counts[row.status] += Number(row.count);
  }
  for (const row of liveCounts as any[]) live[row.status] = Number(row.count);

  const activeJobs = new Map((jobs as any[]).filter((job) => job.status === "active").map((job) => [job.id, job]));
  const upcoming: { id: number; kind: ScheduleKind; name: string; projectId: number | null; timezone: string; nextRunAt: string }[] = [];
  const schedules = { job: 0, folder_scan: 0, workflow: 0 };
  const addSchedule = (kind: ScheduleKind, row: any, name: string, project: number | null, pattern: string,
    timezone = serverTimezone(), start: Date | null = null, end: Date | null = null) => {
    const next = nextRuns(pattern, timezone, start, end, 1, now)[0];
    if (!next) return;
    schedules[kind]++;
    upcoming.push({ id: row.id, kind, name, projectId: project, timezone, nextRunAt: next.toISOString() });
  };
  if (etlConfig.enabled && etlConfig.queue.schedulerEnabled) {
    const [normal, files, workflows] = await Promise.all([
      activeJobs.size ? models.etl_trigger.findAll({ where: { status: "active", job_id: { [Op.in]: [...activeJobs.keys()] } } }) : [],
      models.etl_file_trigger.findAll({ where: { ...scope, enabled: true } }),
      models.etl_workflow.findAll({ where: { ...scope, enabled: true } }),
    ]);
    for (const row of normal as any[]) {
      const job = activeJobs.get(row.job_id);
      if (row.cron_expression) addSchedule("job", row, row.name || job.name, job.project_id, row.cron_expression, row.timezone || serverTimezone(),
        row.start_at ? new Date(row.start_at) : null, row.end_at ? new Date(row.end_at) : null);
    }
    for (const row of files as any[]) {
      const schedule = row.config?.schedule;
      if (row.config?.mode === "schedule" && schedule?.pattern && activeJobs.get(row.job_id)?.project_id === row.project_id) {
        addSchedule("folder_scan", row, row.config.name || activeJobs.get(row.job_id).name, row.project_id, schedule.pattern, schedule.timezone);
      }
    }
    for (const row of workflows as any[]) {
      if (row.definition?.cron) addSchedule("workflow", row, row.name, row.project_id, row.definition.cron, row.definition.timezone);
    }
  }
  upcoming.sort((a, b) => a.nextRunAt.localeCompare(b.nextRunAt));
  return {
    projects, scripts, jobs: jobs.length, schedules, status, live, folderScans,
    trend: [...trend].map(([date, counts]) => ({ date, ...counts })),
    upcoming: upcoming.slice(0, 10), recent: await decorateExecutions(recent), active: await decorateExecutions(liveRows),
  };
};
