export const PRESETS = [
  { value: "every5m", label: "Every 5 minutes" }, { value: "every15m", label: "Every 15 minutes" }, { value: "every30m", label: "Every 30 minutes" },
  { value: "hourly", label: "Hourly" }, { value: "daily", label: "Daily" }, { value: "weekly", label: "Weekly" },
  { value: "monthly", label: "Monthly" }, { value: "cron", label: "Custom cron" },
];

export const WEEKDAYS = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
export const browserTz = () => Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";

export const timezones = (): string[] => {
  const zones: string[] = (Intl as any).supportedValuesOf?.("timeZone") || [];
  return [...new Set(["UTC", ...zones, browserTz(), "Asia/Kolkata"])];
};
