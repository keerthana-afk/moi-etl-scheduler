"use strict";

const LOCK = "cx-etl:20261220000001-etl-file-processing";

const schemaChanges = (S) => {
  const id = () => ({ type: S.INTEGER, primaryKey: true, autoIncrement: true, allowNull: false });
  // Sequelize's MSSQL generator writes the field name into each attribute object.
  const integer = () => ({ type: S.INTEGER, allowNull: false });
  const string = (n) => ({ type: S.STRING(n), allowNull: false });
  const timestamps = () => ({
    created_at: { type: S.DATE, allowNull: false },
    updated_at: { type: S.DATE, allowNull: false },
  });
  return [
    {
      tableName: "etl_storage_locations",
      columns: {
        id: id(), project_id: integer(), name: string(150), mode: string(10),
        config: { type: S.TEXT, allowNull: false }, secret: S.TEXT, ...timestamps(),
      },
      indexes: [],
    },
    {
      tableName: "etl_file_triggers",
      columns: {
        id: id(), location_id: integer(), project_id: integer(), job_id: integer(),
        config: { type: S.TEXT, allowNull: false }, enabled: { type: S.BOOLEAN, allowNull: false },
        ...timestamps(),
      },
      indexes: [{ name: "etl_file_triggers_project_id_enabled", fields: ["project_id", "enabled"], unique: false }],
    },
    {
      tableName: "etl_file_runs",
      columns: {
        id: id(), location_id: integer(), project_id: integer(), trigger_id: integer(),
        execution_id: S.INTEGER, file_key: string(700), fingerprint: string(64), claim: string(64),
        status: string(20), metadata: { type: S.TEXT, allowNull: false }, error: S.TEXT, ...timestamps(),
      },
      indexes: [
        { name: "etl_file_runs_claim_uq", fields: ["claim"], unique: true },
        { name: "etl_file_runs_execution_id", fields: ["execution_id"], unique: false },
        { name: "etl_file_runs_location_id_id", fields: ["location_id", "id"], unique: false },
      ],
    },
  ];
};

const quotedName = (q, table) => q.queryGenerator.quoteTable(table);
const tableLabel = (table) => typeof table === "string" ? table : table.tableName;

const transactionScope = async (q, work, resource = LOCK) => {
  const db = q.sequelize;
  const dialect = db.getDialect();
  // MySQL commits DDL implicitly. Keep its schema checks resumable without claiming an atomic rollback.
  if (dialect === "mysql" || dialect === "mariadb") return work({});

  return db.transaction(async (transaction) => {
    if (dialect === "mssql") {
      await db.query(
        "DECLARE @result int; " +
        "EXEC @result = sys.sp_getapplock @Resource = :lock, @LockMode = 'Exclusive', " +
        "@LockOwner = 'Transaction', @LockTimeout = 60000; " +
        "IF @result < 0 THROW 51000, 'Could not acquire the CX ETL file schema migration lock', 1;",
        { replacements: { lock: resource }, transaction },
      );
    } else if (dialect === "postgres") {
      await db.query("SELECT pg_advisory_xact_lock(hashtext(:lock))", { replacements: { lock: resource }, transaction });
    }
    return work({ transaction });
  });
};

const schemaName = async (q, S, options) => {
  const dialect = q.sequelize.getDialect();
  const expression = { mssql: "SCHEMA_NAME()", postgres: "current_schema()" }[dialect];
  if (!expression) return undefined;
  const rows = await q.sequelize.query("SELECT " + expression + " AS schema_name", { ...options, type: S.QueryTypes.SELECT });
  if (!rows[0]?.schema_name) throw new Error("Could not determine the schema for the CX ETL file migration");
  return rows[0].schema_name;
};

const getIndexes = async (q, S, table, options) => {
  const dialect = q.sequelize.getDialect();
  let statement;
  if (dialect === "mssql") {
    statement =
      "SELECT i.name, i.is_unique, i.is_primary_key, i.has_filter, i.ignore_dup_key, " +
      "CASE WHEN i.is_disabled = 0 AND i.is_hypothetical = 0 AND i.type IN (1, 2) THEN 1 ELSE 0 END AS usable, " +
      "ic.key_ordinal, ic.is_included_column, ic.is_descending_key, c.name AS column_name " +
      "FROM sys.indexes i " +
      "JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id " +
      "JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id " +
      "WHERE i.object_id = OBJECT_ID(:table, 'U') AND i.index_id > 0 " +
      "AND (ic.key_ordinal > 0 OR ic.is_included_column = 1) ORDER BY i.name, ic.key_ordinal";
  } else if (dialect === "postgres") {
    statement =
      "SELECT n.relname AS name, i.indisunique AS is_unique, i.indisprimary AS is_primary_key, " +
      "(i.indpred IS NOT NULL) AS has_filter, FALSE AS ignore_dup_key, (i.indisvalid AND i.indisready AND m.amname = 'btree') AS usable, " +
      "k.position AS key_ordinal, (k.position > i.indnkeyatts) AS is_included_column, " +
      "COALESCE((i.indoption[(k.position - 1)::int] & 1) = 1, FALSE) AS is_descending_key, a.attname AS column_name " +
      "FROM pg_index i JOIN pg_class n ON n.oid = i.indexrelid JOIN pg_am m ON m.oid = n.relam " +
      "CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, position) " +
      "LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum " +
      "WHERE i.indrelid = to_regclass(:table) ORDER BY n.relname, k.position";
  } else {
    const indexes = await q.showIndex(table, options);
    return indexes.map((index) => ({
      name: index.name, unique: index.unique, primary: index.primary, usable: index.type === "BTREE",
      fields: index.fields.map((field) => field.attribute),
      altered: index.fields.some((field) => field.length != null || field.order === "DESC" || field.collate === "D"),
    }));
  }

  const rows = await q.sequelize.query(statement, {
    ...options, type: S.QueryTypes.SELECT, replacements: { table: quotedName(q, table) },
  });
  const byName = new Map();
  for (const row of rows) {
    if (!byName.has(row.name)) {
      byName.set(row.name, {
        name: row.name, unique: Boolean(row.is_unique), primary: Boolean(row.is_primary_key),
        usable: Boolean(row.usable), altered: Boolean(row.has_filter) || Boolean(row.ignore_dup_key), fields: [],
      });
    }
    const index = byName.get(row.name);
    if (row.is_included_column || row.is_descending_key || !row.column_name) index.altered = true;
    else index.fields.push(row.column_name);
  }
  return [...byName.values()];
};

const normalizedType = (value) => String(value).toUpperCase()
  .replace(/^CHARACTER VARYING/, "VARCHAR")
  .replace(/^INT(?:\(\d+\))?$/, "INTEGER")
  .replace(/^DATETIMEOFFSET\(7\)$/, "DATETIMEOFFSET")
  .replace(/\s+/g, " ");

const verifyColumns = async (q, S, table, definitions, options) => {
  const db = q.sequelize;
  let actual = await q.describeTable(table, options);
  const missing = Object.keys(definitions).filter((name) => !actual[name]);
  if (missing.some((name) => definitions[name].allowNull === false)) {
    const sql = db.getDialect() === "mssql"
      ? "SELECT TOP (1) 1 AS occupied FROM " + quotedName(q, table)
      : "SELECT 1 AS occupied FROM " + quotedName(q, table) + " LIMIT 1";
    const rows = await db.query(sql, { ...options, type: S.QueryTypes.SELECT });
    if (rows.length) {
      throw new Error("Required columns are missing from populated " + tableLabel(table) + ": " + missing.join(", "));
    }
  }
  for (const name of missing) await q.addColumn(table, name, definitions[name], options);
  if (missing.length) actual = await q.describeTable(table, options);

  for (const [name, definition] of Object.entries(definitions)) {
    const expectedType = normalizedType(db.normalizeDataType(definition.type || definition).toSql());
    const column = actual[name];
    const identity = Boolean(column?.autoIncrement) || /^nextval\(/i.test(column?.defaultValue || "");
    if (!column || normalizedType(column.type) !== expectedType || column.allowNull !== (definition.allowNull !== false)
      || identity !== (definition.autoIncrement === true)) {
      throw new Error(
        "Incompatible column " + tableLabel(table) + "." + name + "; expected " + expectedType +
        (definition.allowNull === false ? " NOT NULL" : " NULL") + (definition.autoIncrement ? " with generated IDs" : "") +
        ", found " + (column?.type || "no column") + (column?.allowNull === false ? " NOT NULL" : " NULL"),
      );
    }
  }
};

const equalFields = (actual, expected) => actual.length === expected.length && expected.every((name, i) => name === actual[i]);
const matchesIndex = (index, expected) => index.usable && !index.altered &&
  index.unique === expected.unique && equalFields(index.fields, expected.fields);

const moveConflictingStatistic = async (q, S, table, name, options) => {
  const db = q.sequelize;
  if (db.getDialect() !== "mssql") return;
  const rows = await db.query(
    "SELECT s.name, i.name AS backing_index FROM sys.stats s " +
    "LEFT JOIN sys.indexes i ON i.object_id = s.object_id AND i.index_id = s.stats_id " +
    "WHERE s.object_id = OBJECT_ID(:table, 'U')", {
    ...options, type: S.QueryTypes.SELECT, replacements: { table: quotedName(q, table) },
  });
  const collision = rows.find((row) => row.name.toLowerCase() === name.toLowerCase());
  if (!collision) return;
  if (collision.backing_index) throw new Error("Unexpected index type for " + tableLabel(table) + "." + name);
  // Preserve standalone statistics that collide with a required index name.
  const names = new Set(rows.map((row) => row.name.toLowerCase()));
  let replacement = name + "_prior_statistic";
  for (let i = 2; names.has(replacement.toLowerCase()); i++) replacement = name + "_prior_statistic_" + i;
  await db.query("EXEC sys.sp_rename @objname = :statistic, @newname = :replacement, @objtype = 'STATISTICS'", {
    ...options, replacements: { statistic: quotedName(q, table) + "." + q.queryGenerator.quoteIdentifier(name), replacement },
  });
};

const verifyIndexes = async (q, S, table, specs, options) => {
  const indexes = await getIndexes(q, S, table, options);
  if (!indexes.some((index) => index.primary && matchesIndex(index, { fields: ["id"], unique: true }))) {
    throw new Error("Expected an enabled primary key on " + tableLabel(table) + ".id");
  }

  for (const spec of specs) {
    const named = indexes.find((index) => index.name.toLowerCase() === spec.name.toLowerCase());
    if (named) {
      if (!matchesIndex(named, spec)) {
        throw new Error("Incompatible index " + tableLabel(table) + "." + spec.name +
          "; expected an enabled, unfiltered " + (spec.unique ? "unique " : "non-unique ") +
          "index on (" + spec.fields.join(", ") + ")");
      }
      continue;
    }
    if (indexes.some((index) => matchesIndex(index, spec))) continue;
    if (spec.unique && q.sequelize.getDialect() === "mssql") {
      const keys = spec.fields.map((field) => q.queryGenerator.quoteIdentifier(field)).join(", ");
      const duplicates = await q.sequelize.query(
        "SELECT TOP (1) 1 AS duplicate_claim FROM " + quotedName(q, table) + " GROUP BY " + keys + " HAVING COUNT_BIG(*) > 1",
        { ...options, type: S.QueryTypes.SELECT },
      );
      if (duplicates.length) throw new Error("Cannot create " + spec.name + ": existing rows contain duplicate key values");
    }
    await moveConflictingStatistic(q, S, table, spec.name, options);
    await q.addIndex(table, spec.fields, { ...options, name: spec.name, unique: spec.unique });
  }

  const verified = await getIndexes(q, S, table, options);
  for (const spec of specs) {
    if (!verified.some((index) => matchesIndex(index, spec))) {
      throw new Error("Failed to verify index " + tableLabel(table) + "." + spec.name);
    }
  }
};

module.exports = {
  schemaTools: { transactionScope, schemaName, verifyColumns, verifyIndexes },
  async up(q, S) {
    await transactionScope(q, async (options) => {
      const schema = await schemaName(q, S, options);
      // Finish the data-integrity index before the supporting indexes on other tables.
      const tables = schemaChanges(S);
      for (const { tableName, columns } of tables) {
        const table = schema ? { schema, tableName } : tableName;
        if (!await q.tableExists(table, options)) await q.createTable(table, columns, options);
        await verifyColumns(q, S, table, columns, options);
      }
      for (const { tableName, indexes } of tables.slice().reverse()) {
        const table = schema ? { schema, tableName } : tableName;
        await verifyIndexes(q, S, table, indexes, options);
      }
    });
  },

  async down(q, S) {
    await transactionScope(q, async (options) => {
      const schema = await schemaName(q, S, options);
      for (const { tableName } of schemaChanges(S).reverse()) {
        await q.dropTable(schema ? { schema, tableName } : tableName, options);
      }
    });
  },
};
