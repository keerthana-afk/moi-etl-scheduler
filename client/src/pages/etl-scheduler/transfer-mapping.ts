export const transformTypes = ["text", "integer", "decimal", "boolean", "date", "datetime"] as const;
type Transform = typeof transformTypes[number];

export interface TransferColumn {
  name: string;
  type: string;
  family?: Transform;
  nullable: boolean;
  internalId?: boolean;
  generated?: boolean;
  hasDefault?: boolean;
  maxLength?: number | null;
  precision?: number | null;
  scale?: number | null;
}

export interface TransferMapping {
  source: string;
  target: string;
  type?: Transform;
  nulls?: "keep" | "reject" | "default";
  defaultValue?: string | number | boolean | null;
}

export interface RelationMetadata {
  columns: TransferColumn[];
  keys: { primary: string[]; unique: string[][] };
  inferred?: boolean;
}

export const newMapping = (source?: TransferColumn, target?: TransferColumn): TransferMapping => ({
  source: source?.name ?? "", target: target?.name ?? "",
  type: target?.family ?? source?.family ?? "text", nulls: target?.nullable === false ? "reject" : "keep",
});

const accepts = (target: Transform | undefined, type: Transform) => target === type ||
  (target === "decimal" && type === "integer") || (target === "datetime" && type === "date");

const integerBits: Record<string, number> = { tinyint: 8, smallint: 16, int: 32, integer: 32, bigint: 64 };
const integerDigits: Record<string, number> = { tinyint: 3, smallint: 5, int: 10, integer: 10, bigint: 19 };
const hasTimezone = (type: string) => /offset|with time zone/.test(type);
const temporal = (family: Transform | undefined) => family === "date" || family === "datetime";
const numeric = (family: Transform | undefined) => family === "integer" || family === "decimal";

export function inspectMapping(entry: TransferMapping, source?: TransferColumn, target?: TransferColumn) {
  const type = entry.type ?? "text";
  if (!entry.source || !entry.target) return { status: "error", message: "Select a source and a target column." } as const;
  if (!source || !target) return { status: "warning", message: "Column metadata unavailable. Check the selected names." } as const;
  if (source.internalId && target.family === "integer" && source.family !== "integer")
    return { status: "error", message: "Select a numeric business key instead of the internal document ID." } as const;
  if (target.generated) return { status: "error", message: "The destination generates this column." } as const;
  if (!accepts(target.family, type)) return { status: "error", message: `Conversion to ${type} is incompatible with ${target.type}.` } as const;
  if ((temporal(source.family) && (numeric(type) || type === "boolean")) ||
      ((numeric(source.family) || source.family === "boolean") && temporal(type)) || (source.family === "boolean" && numeric(type))) {
    return { status: "error", message: `${source.type} values cannot convert to ${type} with this transformation.` } as const;
  }
  if (entry.nulls === "default" && (entry.defaultValue == null || (entry.defaultValue === "" && type !== "text"))) {
    return { status: "error", message: "Enter a default value for this conversion." } as const;
  }
  const warnings: string[] = [];
  if (source.nullable && !target.nullable && entry.nulls !== "default") warnings.push("NULL source values will be rejected.");
  if (type === "text" && target.maxLength && (!source.maxLength || source.maxLength > target.maxLength)) {
    warnings.push(`Values longer than ${target.maxLength} characters may be rejected.`);
  }
  const numericPrecision = integerDigits[source.type] ?? source.precision;
  const numericScale = source.family === "integer" ? 0 : source.scale;
  if ((type === "integer" || type === "decimal") && target.family === "decimal" && /numeric|decimal/.test(target.type) &&
      target.precision != null && target.scale != null && (numericPrecision == null || numericScale == null ||
        numericScale > target.scale || numericPrecision - numericScale > target.precision - target.scale)) {
    warnings.push("The target numeric precision or scale may lose precision or reject values.");
  }
  if (type === "integer" && integerBits[target.type] &&
      (source.family === "decimal" || integerBits[source.type] > integerBits[target.type] || (target.type === "tinyint" && source.type !== "tinyint"))) {
    warnings.push("Fractional or out-of-range values may be rejected.");
  }
  if (source.family === "datetime" && type === "date") warnings.push("The time component will be dropped.");
  if (type === "datetime" && hasTimezone(source.type) && !hasTimezone(target.type)) warnings.push("The target does not store a time zone label.");
  if (!source.family || (!accepts(type, source.family) && !(source.family === "datetime" && type === "date") && type !== "text")) {
    warnings.push(`Check that ${source.type} values can convert to ${type}.`);
  }
  return warnings.length ? { status: "warning", message: warnings.join(" ") } as const : { status: "success", message: "Compatible" } as const;
}

const normalizedName = (name: string) => name.toLowerCase();
const tokens = (name: string) => name.replace(/([a-z0-9])([A-Z])/g, "$1 $2").toLowerCase().split(/[^a-z0-9]+/).filter(Boolean);
const sameName = (left: string, right: string) => normalizedName(left) === normalizedName(right);
export function uniqueColumns(columns: TransferColumn[]) {
  return [...new Map(columns.map(column => [column.name, column])).values()];
}

export function mappingProgress(mapping: TransferMapping[], columns?: TransferColumn[]) {
  const mapped = new Set(mapping.filter(m => m.source?.trim() && m.target).map(m => m.target));
  if (!columns) return mapped.size + " mapped · awaiting metadata";
  const targets = uniqueColumns(columns);
  return targets.filter(c => mapped.has(c.name)).length + "/" + targets.length + " mapped";
}

const aliases = new Map(Object.entries({
  closure: "disconnect", closed: "disconnect", modified: "updated", last: "updated",
  identifier: "id", number: "num", no: "num", customer: "client", surname: "lastname",
  firstname: "givenname", telephone: "phone", mobile: "phone", createdat: "createdon",
  modifiedat: "updatedat", updatedon: "updatedat", mail: "email", amount: "amt",
}));
function semantic(parts: string[]) {
  const partsWithoutSuffix = parts.map(part => part.replace(/^(.{3,})set$/, "$1"));
  const core = partsWithoutSuffix.filter(token => !["total", "seconds", "calls", "at", "on"].includes(token));
  const words = (core.length ? core : parts).map(part => aliases.get(part) ?? part);
  return aliases.get(parts.join("")) ?? [...new Set(words)].join("");

}

export function proposeMappings(existing: TransferMapping[], sources: TransferColumn[], targets: TransferColumn[], primary: string[] = []) {
  const used = new Set(existing.map(entry => normalizedName(entry.target)));
  const automatic: TransferMapping[] = [];
  const suggestions = [];
  for (const target of uniqueColumns(targets)) {
    if (target.generated || used.has(normalizedName(target.name))) continue;
    const b = tokens(target.name);
    const candidates = uniqueColumns(sources).flatMap(source => {
      const a = tokens(source.name);
      const check = inspectMapping(newMapping(source, target), source, target);
      if (check.status === "error") return [];
      const compatible = !!source.family && accepts(target.family, source.family);
      const rank = sameName(source.name, target.name) ? 5 :
        a.length && a.join("") === b.join("") ? 4 :
        a.length && (semantic(a) === semantic(b) ||
          (a.length > 1 && a[a.length - 1] === "name" && semantic(a.slice(0, -1)) === semantic(b)) ||
          (primary.includes(target.name) && !source.internalId && compatible &&
            ["id", "identifier"].includes(a[a.length - 1]) && b.includes("id"))) ? 3 :
        a.some(part => part.length >= 3 && b.includes(part)) ? 2 : compatible ? 1 : 0;
      const safe = compatible && !/precision|out-of-range|longer than|time zone/.test(check.message);
      return rank ? [{ source, rank, safe, compatible, overlap: a.filter(t => b.includes(t)).length, reason: ["", "Type only", "Similar name", "Semantic match", "Normalized name", "Matching name"][rank] }] : [];
    }).sort((x,y) => y.rank - x.rank || Number(y.compatible) - Number(x.compatible) || y.overlap - x.overlap);
    const best = candidates[0];
    if (!best) continue;
    if (best.safe && best.rank >= 4 && best.rank !== candidates[1]?.rank &&
        targets.filter(t => sameName(t.name, target.name)).length === 1)
      automatic.push(newMapping(best.source, target));
    else suggestions.push({ target, candidates });
  }
  return { automatic, suggestions };
}

export const duplicateTargets = (mapping: TransferMapping[]) => {
  const seen = new Set<string>();
  const duplicates = new Set<string>();
  for (const entry of mapping) {
    if (!entry.target) continue;
    const name = normalizedName(entry.target);
    if (seen.has(name)) duplicates.add(name);
    seen.add(name);
  }
  return duplicates;
};
