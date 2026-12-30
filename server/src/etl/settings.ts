import { randomUUID } from "crypto";
import { UniqueConstraintError } from "sequelize";
import models, { sequelize } from "../models";
import { logAudit } from "../utils/common-function";
import { etlConfig } from "./config";
import { validTimezone } from "./schedule";
import { fail } from "./util";

const SETTINGS_KEY = "creation_defaults";
const conflict = () => fail("ETL settings changed since you opened them. Reload settings and try again.");

export const defaultBounds = () => ({
  timeoutSec: { min: 5, max: etlConfig.limits.maxTimeoutSec },
  memoryMb: { min: 64, max: etlConfig.limits.maxMemoryMb },
  cpus: { min: 0.1, max: etlConfig.limits.maxCpus },
  maxRetries: { min: 0, max: 10 },
  retryDelaySec: { min: 1, max: 86400 },
});

export const baselineDefaults = () => ({
  timezone: null as string | null,
  timeoutSec: etlConfig.limits.defaultTimeoutSec,
  memoryMb: etlConfig.limits.defaultMemoryMb,
  cpus: etlConfig.limits.defaultCpus,
  maxRetries: 0,
  retryDelaySec: 60,
  retryBackoff: "fixed" as "fixed" | "exponential",
  overlapPolicy: "skip" as "skip" | "queue",
  projectAgents: [] as { projectId: number; agentId: number }[],
});

type Defaults = ReturnType<typeof baselineDefaults>;
type Overrides = Partial<Defaults>;
type Snapshot = { version: 1; revision: string; overrides: Overrides };

const within = (value: unknown, key: keyof ReturnType<typeof defaultBounds>): value is number => {
  const { min, max } = defaultBounds()[key];
  return typeof value === "number" && Number.isFinite(value) && value >= min && value <= max
    && (key === "cpus" || Number.isInteger(value));
};

const readSnapshot = (value: string | null | undefined): Snapshot => {
  if (!value) return { version: 1, revision: "", overrides: {} };
  let parsed: Snapshot;
  try { parsed = JSON.parse(value); } catch { return fail("Stored ETL settings could not be read"); }
  if (parsed?.version !== 1 || typeof parsed.revision !== "string" || !parsed.overrides || typeof parsed.overrides !== "object" || Array.isArray(parsed.overrides)) {
    fail("Stored ETL settings have an unsupported format");
  }
  return parsed;
};

const effectiveDefaults = (overrides: Overrides): Defaults => {
  const effective = { ...baselineDefaults(), ...overrides };
  const baseline = baselineDefaults();
  for (const key of Object.keys(defaultBounds()) as (keyof ReturnType<typeof defaultBounds>)[]) {
    if (!within(effective[key], key)) effective[key] = baseline[key];
  }
  return effective;
};

const preferenceId = (value: unknown) => typeof value === "number" && Number.isSafeInteger(value) && value > 0 && value <= 2147483647;

export const validateOverrides = (input: Overrides): Overrides => {
  if (!input || typeof input !== "object" || Array.isArray(input)) fail("Enter valid ETL defaults");
  const output: Overrides = {};
  const bounds = defaultBounds();
  for (const key of Object.keys(input) as (keyof Defaults)[]) {
    if (!Object.prototype.hasOwnProperty.call(baselineDefaults(), key)) fail("Unknown ETL setting");
    const value = input[key];
    if (value == null) continue;
    if (Object.prototype.hasOwnProperty.call(bounds, key)) {
      const numericKey = key as keyof typeof bounds;
      if (!within(value, numericKey)) fail(`${numericKey} must be between ${bounds[numericKey].min} and ${bounds[numericKey].max}`);
      output[numericKey] = value as number;
    }
  }
  if (input.timezone != null) {
    if (typeof input.timezone !== "string" || input.timezone.length > 64 || !/^[A-Za-z]/.test(input.timezone) || !validTimezone(input.timezone)) fail("Select a valid IANA time zone");
    output.timezone = input.timezone;
  }
  if (input.retryBackoff != null) {
    if (input.retryBackoff !== "fixed" && input.retryBackoff !== "exponential") fail("Select a valid retry backoff");
    output.retryBackoff = input.retryBackoff;
  }
  if (input.overlapPolicy != null) {
    if (input.overlapPolicy !== "skip" && input.overlapPolicy !== "queue") fail("Select a valid overlap policy");
    output.overlapPolicy = input.overlapPolicy;
  }
  if (input.projectAgents != null) {
    if (!Array.isArray(input.projectAgents) || input.projectAgents.length > 500) fail("Select up to 500 project agents");
    const ids = new Set<number>();
    output.projectAgents = input.projectAgents.map((item) => {
      if (!item || !preferenceId(item.projectId) || !preferenceId(item.agentId) || ids.has(item.projectId)) fail("Select one valid agent per project");
      ids.add(item.projectId);
      return { projectId: item.projectId, agentId: item.agentId };
    }).sort((a, b) => a.projectId - b.projectId);
  }
  return output;
};

const view = (row: any) => {
  const { revision, overrides } = readSnapshot(row?.value);
  return { revision, overrides, defaults: effectiveDefaults(overrides), baseline: baselineDefaults(), bounds: defaultBounds(),
    updatedAt: row?.updatedAt ?? null, updatedBy: row?.updated_by ?? null };
};

export const getSettings = async () => view(await models.etl_setting.findByPk(SETTINGS_KEY));

export const creationDefaults = async (projectId?: number | null) => {
  const { defaults, overrides } = await getSettings();
  const { projectAgents, ...fields } = defaults;
  const preference = projectAgents.find((item) => item.projectId === projectId);
  const agent: any = preference ? await models.etl_agent.findOne({
    attributes: ["id", "status"], where: { id: preference.agentId, project_id: projectId },
  }) : null;
  return { ...fields, agentId: agent && agent.status !== "revoked" ? agent.id as number : null,
    jobMemoryMb: within(overrides.memoryMb, "memoryMb") ? overrides.memoryMb : null,
    jobCpus: within(overrides.cpus, "cpus") ? overrides.cpus : null };
};

export const saveSettings = async (input: Overrides, expectedRevision: string, userId: number, reset = false) => {
  const overrides = reset ? {} : validateOverrides(input);
  try {
    return await sequelize.transaction(async (transaction) => {
      const current: any = await models.etl_setting.findByPk(SETTINGS_KEY, { transaction });
      const previous = readSnapshot(current?.value);
      if (previous.revision !== expectedRevision) conflict();
      const changed = (Object.keys(baselineDefaults()) as (keyof Defaults)[])
        .filter((key) => JSON.stringify(previous.overrides[key]) !== JSON.stringify(overrides[key]));
      if (!changed.length) return view(current);
      for (const { projectId, agentId } of overrides.projectAgents || []) {
        const agent: any = await models.etl_agent.findOne({ attributes: ["status"], where: { id: agentId, project_id: projectId }, transaction });
        if (!agent || agent.status === "revoked") fail("Select a non-revoked agent assigned to each project");
      }
      const value = JSON.stringify({ version: 1, revision: randomUUID(), overrides } satisfies Snapshot);
      const values = { value, updated_by: userId };
      if (current) {
        const [updated] = await models.etl_setting.update(values, { where: { key: SETTINGS_KEY, value: current.value }, transaction });
        if (updated !== 1) conflict();
      } else {
        await models.etl_setting.create({ key: SETTINGS_KEY, ...values }, { transaction });
      }
      await logAudit({ models, transaction, type: "ETL Settings", action: reset ? "Reset" : "Update",
        description: `ETL creation defaults changed: ${changed.join(", ")}`, created_by: userId });
      return view(await models.etl_setting.findByPk(SETTINGS_KEY, { transaction }));
    });
  } catch (error) {
    if (error instanceof UniqueConstraintError) conflict();
    throw error;
  }
};
