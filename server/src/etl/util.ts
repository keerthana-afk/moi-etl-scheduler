import { UniqueConstraintError } from "sequelize";

export class EtlError extends Error {}

export const fail = (message: string): never => {
  throw new EtlError(message);
};

export const plain = (m: any) => (m && typeof m.get === "function" ? m.get({ plain: true }) : m);

export const mustFind = async (model: any, id: unknown, what: string) => {
  const n = Number(id);
  if (!Number.isInteger(n) || n < 1) fail(`Invalid ${what.toLowerCase()} id`);
  const row = await model.findByPk(n);
  if (!row) fail(`${what} #${n} not found`);
  return row;
};

export const text = (value: unknown, label: string, max: number, required = false) => {
  const v = value === undefined || value === null ? "" : String(value).trim();
  if (required && !v) fail(`${label} is required`);
  if (v.length > max) fail(`${label} must be at most ${max} characters`);
  return v || null;
};

export const intIn = (value: unknown, label: string, min: number, max: number, fallback: number) => {
  if (value === undefined || value === null || value === "") return fallback;
  const n = Number(value);
  if (!Number.isInteger(n) || n < min || n > max) fail(`${label} must be a whole number from ${min} to ${max}`);
  return n;
};

export const unique = async <T>(fn: () => Promise<T>, message: string): Promise<T> => {
  try {
    return await fn();
  } catch (e) {
    if (e instanceof UniqueConstraintError) fail(message);
    throw e;
  }
};

export const errorText = (e: any) => String(e?.message || e || "Unknown error").slice(0, 2000);

// Environment variable and connection alias names that scripts may use.
export const ENV_NAME = /^[A-Z_][A-Z0-9_]{0,63}$/;
export const ALIAS = /^[A-Z][A-Z0-9_]{0,30}$/;
