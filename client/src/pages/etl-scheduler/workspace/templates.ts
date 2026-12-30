// Starter scripts for the Script Workspace. They follow the planned script contract
// (ETL_IMPLEMENTATION_PLAN.md, "Script contract"): settings and connections arrive as
// environment variables, files under /work, logs on stdout / stderr. No credentials here.

export type ScriptLanguage = "python" | "node" | "sql";

export interface LanguageInfo {
  key: ScriptLanguage;
  label: string;
  monaco: string;
  fileName: string;
  dependencyFile: { name: string; monaco: string; template: string } | null;
  template: string;
}

const PYTHON = `"""
Example ETL script (Python).
Runs inside an isolated Docker container (Phase 2). Connections and parameters are
provided as environment variables; existing ET project scripts that read os.getenv()
can run unchanged.
"""
import json
import logging
import os

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("etl")

# Run parameters chosen in the job (JSON object).
params = json.loads(os.getenv("ETL_PARAMS", "{}"))

# A connection with the alias "source" is exposed as ETL_CONN_SOURCE_*.
source = {
    "host": os.getenv("ETL_CONN_SOURCE_HOST"),
    "port": os.getenv("ETL_CONN_SOURCE_PORT"),
    "database": os.getenv("ETL_CONN_SOURCE_DATABASE"),
    "user": os.getenv("ETL_CONN_SOURCE_USER"),
    "password": os.getenv("ETL_CONN_SOURCE_PASSWORD"),
}

INPUT_DIR = os.getenv("ETL_INPUT_DIR", "/work/input")
OUTPUT_DIR = os.getenv("ETL_OUTPUT_DIR", "/work/output")


def main() -> None:
    log.info("Run %s started with params %s", os.getenv("ETL_RUN_ID"), params)
    files = sorted(os.listdir(INPUT_DIR)) if os.path.isdir(INPUT_DIR) else []
    log.info("%d input file(s): %s", len(files), files)
    # Extract, transform and load here.
    log.info("Done")


if __name__ == "__main__":
    main()
`;

const NODE = `// Example ETL script (Node.js).
// Runs inside an isolated Docker container (Phase 2). Connections and parameters are
// provided as environment variables.
const fs = require("fs");

const params = JSON.parse(process.env.ETL_PARAMS || "{}");

// A connection with the alias "target" is exposed as ETL_CONN_TARGET_*.
const target = {
  host: process.env.ETL_CONN_TARGET_HOST,
  port: Number(process.env.ETL_CONN_TARGET_PORT) || undefined,
  database: process.env.ETL_CONN_TARGET_DATABASE,
  user: process.env.ETL_CONN_TARGET_USER,
  password: process.env.ETL_CONN_TARGET_PASSWORD,
};

const inputDir = process.env.ETL_INPUT_DIR || "/work/input";

async function main() {
  console.log(\`Run \${process.env.ETL_RUN_ID} started\`, params);
  const files = fs.existsSync(inputDir) ? fs.readdirSync(inputDir) : [];
  console.log(\`\${files.length} input file(s)\`, files);
  // Extract, transform and load here.
  console.log("Done");
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
`;

const SQL = `-- Example SQL script.
-- Runs on the connection chosen in the job (Phase 3). Placeholders are sent as bound
-- parameters, never concatenated into the text.
--   {{window_start}}  start of the run window (inclusive)
--   {{window_end}}    end of the run window (exclusive)

SELECT *
FROM dbo.example_source
WHERE created_at >= {{window_start}}
  AND created_at <  {{window_end}};
`;

export const LANGUAGES: Record<ScriptLanguage, LanguageInfo> = {
  python: {
    key: "python", label: "Python", monaco: "python", fileName: "main.py", template: PYTHON,
    dependencyFile: { name: "requirements.txt", monaco: "plaintext", template: "# One package per line, with a pinned version, e.g.\n# pandas==2.2.3\n# psycopg2-binary==2.9.10\n" },
  },
  node: {
    key: "node", label: "Node.js", monaco: "javascript", fileName: "index.js", template: NODE,
    dependencyFile: {
      name: "package.json", monaco: "json",
      template: JSON.stringify({ name: "etl-script", private: true, main: "index.js", dependencies: {} }, null, 2) + "\n",
    },
  },
  sql: { key: "sql", label: "SQL", monaco: "sql", fileName: "script.sql", template: SQL, dependencyFile: null },
};
