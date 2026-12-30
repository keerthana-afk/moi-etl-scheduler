const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

exports.mssqlFixture = () => {
  if (process.env.ETL_PHASE4_TEST_MSSQL_URL) {
    const url = new URL(process.env.ETL_PHASE4_TEST_MSSQL_URL);
    assert.equal(url.protocol, "mssql:");
    assert.equal(url.hostname, "127.0.0.1");
    assert.ok(url.port && url.port !== "1433");
    assert.equal(url.pathname, "/master");
    return {
      DATABASE_DIALECT: "mssql",
      DATABASE_HOST: url.hostname,
      DATABASE_PORT: url.port,
      DATABASE_USER: decodeURIComponent(url.username),
      DATABASE_PASSWORD: decodeURIComponent(url.password),
    };
  }
  if (process.env.ETL_PHASE4_TEST_MSSQL_LOCAL !== "1") return null;
  return require("dotenv").parse(fs.readFileSync(path.join(__dirname, "../.env")));
};
