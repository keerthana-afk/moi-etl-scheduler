export interface RunMetrics { extracted?: number; transformed?: number; inserted?: number; updated?: number; rejected?: number; failed?: number; transaction?: "committed" | "rolled_back" | "not_started" | "uncertain" }

const METRICS = /^\s*ETL_METRICS\s+(\{.*\})\s*$/;
export const parseMetrics = (line: string, into: RunMetrics) => {
  const match = METRICS.exec(line);
  if (!match) return false;
  try {
    const input = JSON.parse(match[1]);
    if (["committed", "rolled_back", "not_started", "uncertain"].includes(input?.transaction)) {
      into.transaction = into.transaction && into.transaction !== input.transaction ? "uncertain" : input.transaction;
    }
    for (const key of ["extracted", "transformed", "inserted", "updated", "rejected", "failed"] as const) {
      const value = Number(input?.[key]);
      if (input?.[key] !== undefined && Number.isFinite(value) && value >= 0) into[key] = Math.floor(value);
    }
    return true;
  } catch {
    return false;
  }
};
