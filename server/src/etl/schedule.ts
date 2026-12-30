// Schedule presets → cron patterns, validation, time zones and next / previous run times.
// cron-parser is the same library (and version) BullMQ uses for job schedulers, so the times
// shown in the UI match the times the queue uses.
import { CronExpressionParser } from "cron-parser";
import { etlConfig } from "./config";
import { fail, intIn } from "./util";

export const PRESETS = ["every5m", "every15m", "every30m", "hourly", "daily", "weekly", "monthly", "cron"] as const;
export type Preset = (typeof PRESETS)[number];

export interface ScheduleInput {
  preset: Preset;
  cron?: string | null;          // preset 'cron': 5 fields (minute …) or 6 fields (second minute …)
  minute?: number;               // hourly / daily / weekly / monthly
  hour?: number;                 // daily / weekly / monthly
  weekday?: number;              // weekly: 0 = Sunday … 6 = Saturday
  dayOfMonth?: number;           // monthly: 1–28 (every month has it)
  timezone: string;
  startAt?: Date | null;
  endAt?: Date | null;
}

export const validTimezone = (tz: string) => {
  try {
    new Intl.DateTimeFormat("en-US", { timeZone: tz });
    return true;
  } catch {
    return false;
  }
};

export const serverTimezone = () => Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";

export const patternFor = (s: ScheduleInput) => {
  const minute = intIn(s.minute, "Minute", 0, 59, 0);
  const hour = intIn(s.hour, "Hour", 0, 23, 0);
  switch (s.preset) {
    case "every5m": return "*/5 * * * *";
    case "every15m": return "*/15 * * * *";
    case "every30m": return "*/30 * * * *";
    case "hourly": return `${minute} * * * *`;
    case "daily": return `${minute} ${hour} * * *`;
    case "weekly": return `${minute} ${hour} * * ${intIn(s.weekday, "Weekday", 0, 6, 1)}`;
    case "monthly": return `${minute} ${hour} ${intIn(s.dayOfMonth, "Day of month", 1, 28, 1)} * *`;
    case "cron": {
      const cron = String(s.cron || "").trim().replace(/\s+/g, " ");
      if (!cron) fail("Enter a cron expression");
      const fields = cron.split(" ").length;
      if (fields !== 5 && fields !== 6) fail("A cron expression has 5 fields (minute hour day month weekday) or 6 with seconds first");
      if (!/^[0-9*/,\-A-Za-z? ]+$/.test(cron)) fail("The cron expression contains characters that are not allowed");
      return cron;
    }
    default: return fail("Select a schedule type");
  }
};

const parse = (pattern: string, tz: string, from: Date, endAt?: Date | null) => {
  try {
    return CronExpressionParser.parse(pattern, { tz, currentDate: from, endDate: endAt || undefined });
  } catch (e: any) {
    return fail(`Invalid cron expression: ${String(e?.message || e)}`);
  }
};

// Validates the schedule and returns its cron pattern.
export const checkSchedule = (s: ScheduleInput) => {
  if (!PRESETS.includes(s.preset)) fail("Select a schedule type");
  if (!s.timezone || !validTimezone(s.timezone)) fail(`Unknown time zone '${s.timezone || ""}'`);
  if (s.startAt && s.endAt && s.endAt <= s.startAt) fail("The end date must be after the start date");
  const pattern = patternFor(s);
  // Shortest interval between runs (checked over the next occurrences).
  const it = parse(pattern, s.timezone, new Date());
  let prev = it.next().getTime();
  for (let i = 0; i < 6; i++) {
    const next = it.next().getTime();
    if ((next - prev) / 1000 < etlConfig.queue.minIntervalSec) {
      fail(`Runs would start every ${Math.round((next - prev) / 1000)} s; the shortest allowed interval is ${etlConfig.queue.minIntervalSec} s (ETL_SCHEDULE_MIN_INTERVAL_SEC)`);
    }
    prev = next;
  }
  return pattern;
};

// Next run times (at most `count`) within the start / end window. Empty when the window has ended.
export const nextRuns = (pattern: string, tz: string, startAt: Date | null, endAt: Date | null, count = 3, from = new Date()) => {
  const begin = startAt && startAt > from ? new Date(startAt.getTime() - 1) : from;
  if (endAt && endAt <= from) return [];
  try {
    const it = CronExpressionParser.parse(pattern, { tz, currentDate: begin, endDate: endAt || undefined });
    const out: Date[] = [];
    while (out.length < count && it.hasNext()) out.push(it.next().toDate());
    return out;
  } catch {
    return [];
  }
};

export const describeSchedule = (preset: string, pattern: string) => {
  const labels: Record<string, string> = {
    every5m: "Every 5 minutes", every15m: "Every 15 minutes", every30m: "Every 30 minutes",
  };
  if (labels[preset]) return labels[preset];
  const [m, h, dom, , dow] = pattern.split(" ");
  const time = `${String(h).padStart(2, "0")}:${String(m).padStart(2, "0")}`;
  const days = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
  if (preset === "hourly") return `Hourly at minute ${m}`;
  if (preset === "daily") return `Daily at ${time}`;
  if (preset === "weekly") return `Weekly on ${days[Number(dow)] || dow} at ${time}`;
  if (preset === "monthly") return `Monthly on day ${dom} at ${time}`;
  return `Cron: ${pattern}`;
};
