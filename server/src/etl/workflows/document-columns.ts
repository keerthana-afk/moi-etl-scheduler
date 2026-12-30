// Preserve dotted paths understood by the transfer row lookup.
export function documentColumns(rows: any[], schemas: any[], engine: string) {
  const fields = new Map<string, Set<string>>();
  function add(name: string, type: string) {
    const types = fields.get(name) ?? new Set<string>();
    fields.set(name, types);
    if (type && type !== "null") types.add(type);
  }
  function visit(obj: any, schema: boolean, prefix = "", depth = 0) {
    if (depth > 32) return;
    for (const [key, value] of Object.entries<any>(obj ?? {})) {
      const path = prefix + key;
      if (schema) {
        for (const type of [value?.bsonType ?? value?.type ?? "object"].flat()) add(path, type);
        if (value?.properties) visit(value.properties, true, path + ".", depth + 1);
      } else {
        const type = value == null ? "null" : value instanceof Date ? "date" :
          value._bsontype ?? (Array.isArray(value) ? "array" : Number.isSafeInteger(value) ? "integer" : typeof value);
        add(path, type);
        if (type === "object") visit(value, false, path + ".", depth + 1);
      }
    }
  }
  const family = (type: string) => {
    if (/^(byte|short|integer|int|long|unsigned_long|int32)$/i.test(type)) return "integer";
    if (/float|double|decimal|number/i.test(type)) return "decimal";
    if (/^bool(ean)?$/.test(type)) return "boolean";
    if (/^date|timestamp/.test(type)) return "datetime";
    if (/string|text|keyword|objectid|uuid|^ip$|wildcard/i.test(type)) return "text";
  };
  schemas.forEach(schema => visit(schema, true));
  const declared = new Map([...fields].map(([key, types]) => [key, [...types]] as const));
  rows.forEach(row => visit(row, false));
  if (engine === "opensearch") fields.set("_id", new Set(["keyword"]));
  return [...fields].map(([name, types]) => {
    const definitions = declared.get(name) ?? [];
    const families = new Set([...types].map(family));
    if (definitions.some(t => family(t) === "datetime")) families.delete("text");
    if (families.has("decimal")) families.delete("integer");
    return { name, type: (definitions.length ? definitions : [...types]).join(" | ") || "unknown",
      family: families.size === 1 ? [...families][0] : undefined, nullable: true, internalId: name === "_id" };
  });
}
