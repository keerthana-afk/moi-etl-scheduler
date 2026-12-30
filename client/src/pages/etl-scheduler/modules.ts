import { all_routes } from "../../feature-module/router/all_routes";

// Single source of truth for the ETL Scheduler modules: what each sidebar entry is,
// whether it works today, and which phase delivers it (see ETL_IMPLEMENTATION_PLAN.md).
export type EtlModuleStatus = "available" | "preview" | "planned";

export interface EtlModule {
  key: string;
  title: string;
  route: string;
  icon: string;
  status: EtlModuleStatus;
  phase: number;
  summary: string;
  planned: string[];
}

export const ETL_PHASES: Record<number, string> = {
  1: "Foundation",
  2: "Projects, connections, runtimes and scripts",
  3: "Jobs, scheduling and execution",
  4: "Object storage and file processing",
  5: "Database-to-database transformations",
  6: "Execution agents and operations",
};

export const ETL_MODULES: EtlModule[] = [
  {
    key: "overview", title: "Overview", route: all_routes.etlOverview, icon: "layout-dashboard", status: "available", phase: 1,
    summary: "Health of the ETL platform services, job run statistics and module status.",
    planned: ["Failure trends over time", "Notifications on failure (Phase 6)"],
  },
  {
    key: "projects", title: "Projects", route: all_routes.etlProjects, icon: "folders", status: "available", phase: 2,
    summary: "Folders that group scripts and connections, shown like the Historical Report folders.",
    planned: ["Buckets inside projects (Phase 4)"],
  },
  {
    key: "workspace", title: "Script Workspace", route: all_routes.etlWorkspace, icon: "code", status: "available", phase: 2,
    summary: "Write, upload, validate, version, test-run and publish Python, Node.js and SQL scripts.",
    planned: ["Input files from object storage (Phase 4)"],
  },
  {
    key: "connections", title: "Database Connections", route: all_routes.etlConnections, icon: "plug-connected", status: "available", phase: 2,
    summary: "Encrypted connections to PostgreSQL, SQL Server, MySQL, MongoDB and OpenSearch, injected into scripts.",
    planned: ["InterSystems Cache (needs an ODBC/JDBC driver; not supported yet)", "Browse tables and columns (Phase 5)"],
  },
  {
    key: "runtimes", title: "Runtime Environments", route: all_routes.etlRuntimes, icon: "brand-docker", status: "available", phase: 2,
    summary: "Docker images, or (when enabled by the server administrator) native Python / Node.js interpreters and Python virtual environments on the CX host, each with approved packages.",
    planned: ["Private package mirror for offline sites", "Memory limits for native runs on Windows (job objects)"],
  },
  {
    key: "storage", title: "Object Storage", route: all_routes.etlStorage, icon: "bucket", status: "available", phase: 4,
    summary: "Project storage in approved local folders or S3-compatible buckets.",
    planned: [],
  },
  {
    key: "files", title: "File Management", route: all_routes.etlFiles, icon: "files", status: "available", phase: 4,
    summary: "Browse, transfer, preview and import files, with per-file processing history.",
    planned: [],
  },
  {
    key: "jobs", title: "ETL Jobs", route: all_routes.etlJobs, icon: "list-check", status: "available", phase: 3,
    summary: "A published script version with its runtime, source / destination connections, parameters, timeout, retry and overlap policy. Run now or on schedules.",
    planned: [],
  },
  {
    key: "triggers", title: "Schedules & Triggers", route: all_routes.etlTriggers, icon: "calendar-time", status: "available", phase: 3,
    summary: "Interval, daily / weekly / monthly and custom cron schedules with time zones and start / end dates, on BullMQ job schedulers in Redis.",
    planned: ["API / webhook triggers"],
  },
  {
    key: "workflows", title: "Workflows", route: all_routes.etlWorkflows, icon: "hierarchy-2", status: "available", phase: 5,
    summary: "Chains of jobs with dependencies.",
    planned: ["Step dependencies", "Fan-out / fan-in", "Conditional continuation on failure"],
  },
  {
    key: "history", title: "Execution History", route: all_routes.etlHistory, icon: "history", status: "available", phase: 3,
    summary: "Every job run with trigger, status, attempts, record counts and live logs; retry and cancel.",
    planned: ["Log retention settings (Phase 6)", "Export history"],
  },
  {
    key: "agents", title: "Execution Agents", route: all_routes.etlAgents, icon: "server-2", status: "available", phase: 6,
    summary: "On-premises workers that run jobs inside client environments.",
    planned: [],
  },
  {
    key: "settings", title: "Settings", route: all_routes.etlSettings, icon: "settings", status: "available", phase: 6,
    summary: "Creation defaults, deployment controls and system diagnostics.",
    planned: [],
  },
];

export const etlModule = (key: string) => ETL_MODULES.find((m) => m.key === key)!;
