import { useEffect, useState } from "react";
import { useQuery } from "@apollo/client";
import { Alert, Button, Checkbox, Col, Input, InputNumber, Radio, Row, Segmented, Select, Switch, Table, Tooltip } from "antd";
import { ETL_NATIVE_SCRIPT_FILES } from "../../../core/data/queries/etl";
import { ENGINE_LABEL, MODE_LABEL, RuntimeStatusTag } from "../common";

export type EnvRow = { key: string; name: string; value: string; secret: boolean; hasValue?: boolean };
export type RefRow = { key: string; alias: string; connectionId: number | null; role: "source" | "target" | "other" };
export type Draft = {
  name: string; description: string; projectId: number | null; source: string; dependencies: string;
  runtimeId: number | null; sqlConnectionId: number | null;
  settings: { timeoutSec: number; memoryMb: number; cpus: number; network: "none" | "connections"; commitSql: boolean };
  paramsText: string; envVars: EnvRow[]; connectionRefs: RefRow[];
  sourceType: "editor" | "file"; sourcePath: string | null;
};

let seq = 0;
export const rowKey = () => `r${++seq}`;

type Props = {
  language: "python" | "node" | "sql"; draft: Draft; onChange: (patch: Partial<Draft>) => void; disabled: boolean;
  runtimes: any[]; connections: any[]; projects: { value: number; label: string }[];
  nativeEnabled: boolean; canApprove: boolean; canManage: boolean; nativePlatform?: string;
};

const isNative = (m?: string) => m === "native" || m === "venv";

const ENV_NAME = /^[A-Z_][A-Z0-9_]{0,63}$/;
const ALIAS = /^[A-Z][A-Z0-9_]{0,30}$/;

// Script settings: runtime / SQL connection, limits, parameters, environment variables and
// connection references. Secret values are write-only; an empty secret keeps the saved value.
export function SettingsPanel({ language, draft, onChange, disabled, runtimes, connections, projects, nativeEnabled, canApprove, canManage, nativePlatform }: Props) {
  const s = draft.settings;
  const set = (patch: Partial<Draft["settings"]>) => onChange({ settings: { ...s, ...patch } });
  const current = runtimes.find((r) => r.id === draft.runtimeId);
  const [mode, setMode] = useState<string>(current?.mode || "docker");
  useEffect(() => { if (current?.mode) setMode(current.mode); }, [current?.mode]);
  // Runtimes of this language and execution mode that this script's project may use.
  const langRuntimes = runtimes.filter((r) => r.language === language && (r.mode || "docker") === mode && (!r.projectId || r.projectId === draft.projectId));
  const nativeRt = isNative(current?.mode);
  const files = useQuery(ETL_NATIVE_SCRIPT_FILES, {
    variables: { runtimeId: current?.id ?? 0 }, skip: !nativeRt || !current?.workingDirectory || !canManage, fetchPolicy: "network-only",
  });
  const sqlConns = connections.filter((c) => ["postgres", "mssql", "mysql"].includes(c.engine));
  let paramsError = "";
  try {
    const p = draft.paramsText.trim() ? JSON.parse(draft.paramsText) : {};
    if (!p || typeof p !== "object" || Array.isArray(p)) paramsError = "Must be a JSON object";
  } catch {
    paramsError = "Not valid JSON";
  }

  return (
    <div className="p-1" style={{ maxWidth: 920 }}>
      <Row gutter={16}>
        <Col xs={24} md={12}>
          <label className="etl-section-title block">Name</label>
          <Input className="mb-3" value={draft.name} disabled={disabled} maxLength={150} onChange={(e) => onChange({ name: e.target.value })} />
        </Col>
        <Col xs={24} md={12}>
          <label className="etl-section-title block">Project</label>
          <Select className="w-full mb-3" allowClear placeholder="No project" disabled={disabled} value={draft.projectId ?? undefined} options={projects} onChange={(v) => onChange({ projectId: v ?? null })} />
        </Col>
        <Col span={24}>
          <label className="etl-section-title block">Description</label>
          <Input.TextArea className="mb-3" rows={2} maxLength={1000} value={draft.description} disabled={disabled} onChange={(e) => onChange({ description: e.target.value })} />
        </Col>
        {language === "sql" ? (
          <Col xs={24} md={12}>
            <label className="etl-section-title block">Database connection</label>
            <Select
              className="w-full mb-1" placeholder="Choose a SQL connection" disabled={disabled} value={draft.sqlConnectionId ?? undefined}
              onChange={(v) => onChange({ sqlConnectionId: v ?? null })} allowClear
              options={sqlConns.map((c) => ({ value: c.id, label: `${c.name} (${ENGINE_LABEL[c.engine]})` }))}
            />
            <div className="text-gray-500 text-xs mb-3">Validation and test runs use this connection. Use {"{{name}}"} for parameters; they are sent as bound values.</div>
          </Col>
        ) : (
          <>
            <Col span={24}>
              <label className="etl-section-title block">Execution mode</label>
              <Segmented
                className="mb-1" disabled={disabled} value={mode}
                onChange={(m) => { setMode(m as string); const first = runtimes.find((r) => r.language === language && (r.mode || "docker") === m && (!r.projectId || r.projectId === draft.projectId)); onChange({ runtimeId: first?.id ?? null, ...(isNative(m as string) ? {} : { sourceType: "editor", sourcePath: null }) }); }}
                options={[
                  { value: "docker", label: "Docker container" },
                  { value: "native", label: `Native ${language === "python" ? "Python" : "Node.js"}`, disabled: !nativeEnabled },
                  ...(language === "python" ? [{ value: "venv", label: "Python venv", disabled: !nativeEnabled }] : []),
                ]}
              />
              <div className="text-gray-500 text-xs mb-3">
                {mode === "docker" ? "Runs in an isolated container (no host access)."
                  : `Runs on the CX host with an approved interpreter${mode === "venv" ? " in a prepared virtual environment" : ""}. Each version needs administrator approval before it runs.`}
                {!nativeEnabled && " Native modes are disabled on this server."}
              </div>
            </Col>
            <Col xs={24} md={12}>
              <label className="etl-section-title block">Runtime ({MODE_LABEL[mode]})</label>
              <Select
                className="w-full mb-1" disabled={disabled} value={draft.runtimeId ?? undefined} onChange={(v) => onChange({ runtimeId: v ?? null })}
                placeholder={langRuntimes.length ? "Choose a runtime" : `No ${MODE_LABEL[mode]} runtime for ${language === "python" ? "Python" : "Node.js"}`}
                options={langRuntimes.map((r) => ({ value: r.id, label: <span className="flex justify-between gap-2">{r.name} <RuntimeStatusTag status={r.status} /></span> }))}
              />
              <div className="text-gray-500 text-xs mb-3">Packages in the dependency file must be approved in this runtime.</div>
            </Col>
            {nativeRt && (
              <Col span={24}>
                <label className="etl-section-title block">Script source</label>
                <Radio.Group
                  className="mb-1" disabled={disabled || !current?.workingDirectory || !canApprove} value={draft.sourceType}
                  onChange={(e) => onChange({ sourceType: e.target.value, sourcePath: e.target.value === "file" ? draft.sourcePath : null })}
                >
                  <Radio value="editor">Written in the editor</Radio>
                  <Radio value="file">Trusted file on the server</Radio>
                </Radio.Group>
                {draft.sourceType === "file" && (
                  <Select
                    className="w-full mb-1 etl-mono" showSearch disabled={disabled || !canApprove} value={draft.sourcePath ?? undefined} loading={files.loading}
                    placeholder="Choose a script file" onChange={(v) => onChange({ sourcePath: v })}
                    options={(files.data?.etlNativeScriptFiles?.files || []).map((f: string) => ({ value: f, label: f }))}
                  />
                )}
                <div className="text-gray-500 text-xs mb-3">
                  {!current?.workingDirectory ? "This runtime has no working directory, so only editor scripts are possible."
                    : !canApprove ? "Only administrators (“ETL Native Execution (approve)”) can register trusted files."
                      : `Files from ${current.workingDirectory}. The script runs in that folder; its content is checked against the approved version before every run.`}
                </div>
              </Col>
            )}
          </>
        )}
        <Col xs={8} md={4}>
          <label className="etl-section-title block">Timeout (s)</label>
          <InputNumber className="w-full mb-3" min={5} max={3600} disabled={disabled} value={s.timeoutSec} onChange={(v) => set({ timeoutSec: Number(v) || 300 })} />
        </Col>
        {language !== "sql" && (
          <>
            {!(nativeRt && nativePlatform === "win32") && (
            <Col xs={8} md={4}>
              <label className="etl-section-title block">Memory (MB)</label>
              <InputNumber className="w-full mb-3" min={64} max={4096} step={64} disabled={disabled} value={s.memoryMb} onChange={(v) => set({ memoryMb: Number(v) || 512 })} />
            </Col>
            )}
            {!nativeRt && (
            <Col xs={8} md={4}>
              <label className="etl-section-title block">CPUs</label>
              <InputNumber className="w-full mb-3" min={0.1} max={4} step={0.5} disabled={disabled} value={s.cpus} onChange={(v) => set({ cpus: Number(v) || 1 })} />
            </Col>
            )}
            {nativeRt && <Col span={24}><div className="text-gray-500 text-xs mb-3">Native runs: the timeout always applies; {nativePlatform === "win32" ? "memory and CPU limits are not enforced on Windows" : "memory is watched (resident size of the main process); CPU is not limited"}. Network access is not restricted.</div></Col>}
            {!nativeRt && <Col span={24}>
              <Tooltip title="Without network access a script cannot reach anything. Network is turned on automatically when the script has connection references.">
                <Checkbox className="mb-3" disabled={disabled} checked={s.network === "connections"} onChange={(e) => set({ network: e.target.checked ? "connections" : "none" })}>
                  Allow network access even without connection references
                </Checkbox>
              </Tooltip>
            </Col>}
          </>
        )}
        {language === "sql" && (
          <Col xs={24} md={8}>
            <label className="etl-section-title block">Test runs</label>
            <div className="flex items-center gap-2 mb-3">
              <Switch disabled={disabled} checked={s.commitSql} onChange={(v) => set({ commitSql: v })} />
              <span>{s.commitSql ? "Commit changes" : "Roll back changes (safe)"}</span>
            </div>
          </Col>
        )}
        <Col span={24}>
          <label className="etl-section-title block">Run parameters (JSON object)</label>
          <Input.TextArea
            className="etl-mono" rows={3} disabled={disabled} value={draft.paramsText} status={paramsError ? "error" : undefined}
            placeholder='{ "window_days": 1 }' onChange={(e) => onChange({ paramsText: e.target.value })}
          />
          <div className={`text-xs mb-3 ${paramsError ? "text-red-600" : "text-gray-500"}`}>
            {paramsError || (language === "sql" ? "Available as {{name}}. window_start / window_end default to today." : "Available to the script as the ETL_PARAMS environment variable.")}
          </div>
        </Col>
      </Row>

      {language !== "sql" && (
        <>
          <h3 className="etl-section-title mt-2">Connection references</h3>
          <p className="text-gray-500 text-xs mb-2">
            Each reference is injected as ETL_CONN_&lt;ALIAS&gt;_HOST, _PORT, _DATABASE, _USER, _PASSWORD, _ENGINE and _URI. Passwords are masked in logs.
          </p>
          <Table
            size="small" pagination={false} rowKey="key" dataSource={draft.connectionRefs} className="mb-2"
            locale={{ emptyText: "No connections referenced" }}
            columns={[
              {
                title: "Alias", width: 200,
                render: (_, r: RefRow, i) => (
                  <Input
                    className="etl-mono" disabled={disabled} value={r.alias} status={r.alias && !ALIAS.test(r.alias) ? "error" : undefined}
                    placeholder="SOURCE"
                    onChange={(e) => onChange({ connectionRefs: draft.connectionRefs.map((x, j) => (j === i ? { ...x, alias: e.target.value.toUpperCase() } : x)) })}
                  />
                ),
              },
              {
                title: "Connection",
                render: (_, r: RefRow, i) => (
                  <Select
                    className="w-full" disabled={disabled} value={r.connectionId ?? undefined} placeholder="Choose a connection"
                    options={connections.map((c) => ({ value: c.id, label: `${c.name} (${ENGINE_LABEL[c.engine] || c.engine})` }))}
                    onChange={(v) => onChange({ connectionRefs: draft.connectionRefs.map((x, j) => (j === i ? { ...x, connectionId: v } : x)) })}
                  />
                ),
              },
              {
                title: "Role", width: 140,
                render: (_, r: RefRow, i) => (
                  <Select
                    className="w-full" disabled={disabled} value={r.role}
                    options={[{ value: "source", label: "Source" }, { value: "target", label: "Target" }, { value: "other", label: "Other" }]}
                    onChange={(v) => onChange({ connectionRefs: draft.connectionRefs.map((x, j) => (j === i ? { ...x, role: v } : x)) })}
                  />
                ),
              },
              {
                width: 50,
                render: (_, __, i) => <Button size="small" type="text" danger disabled={disabled} icon={<i className="ti ti-x" />} onClick={() => onChange({ connectionRefs: draft.connectionRefs.filter((_, j) => j !== i) })} />,
              },
            ]}
          />
          <Button size="small" disabled={disabled} icon={<i className="ti ti-plus" />} className="mb-4"
            onClick={() => onChange({ connectionRefs: [...draft.connectionRefs, { key: rowKey(), alias: draft.connectionRefs.length ? "" : "SOURCE", connectionId: null, role: draft.connectionRefs.length ? "target" : "source" }] })}>
            Add connection
          </Button>

          <h3 className="etl-section-title mt-2">Environment variables</h3>
          <p className="text-gray-500 text-xs mb-2">
            Read with os.getenv() / process.env. Secret values are stored encrypted, never shown again and masked in logs. Names starting with ETL_ are reserved.
          </p>
          <Table
            size="small" pagination={false} rowKey="key" dataSource={draft.envVars} className="mb-2"
            locale={{ emptyText: "No environment variables" }}
            columns={[
              {
                title: "Name", width: 260,
                render: (_, r: EnvRow, i) => (
                  <Input
                    className="etl-mono" disabled={disabled} value={r.name} placeholder="API_BASE_URL"
                    status={r.name && (!ENV_NAME.test(r.name) || r.name.startsWith("ETL_")) ? "error" : undefined}
                    onChange={(e) => onChange({ envVars: draft.envVars.map((x, j) => (j === i ? { ...x, name: e.target.value.toUpperCase() } : x)) })}
                  />
                ),
              },
              {
                title: "Value",
                render: (_, r: EnvRow, i) => {
                  const update = (value: string) => onChange({ envVars: draft.envVars.map((x, j) => (j === i ? { ...x, value } : x)) });
                  return r.secret ? (
                    <Input.Password disabled={disabled} value={r.value} autoComplete="new-password" placeholder={r.hasValue ? "•••••••• (saved; leave empty to keep)" : "Secret value"} onChange={(e) => update(e.target.value)} />
                  ) : (
                    <Input disabled={disabled} value={r.value} onChange={(e) => update(e.target.value)} />
                  );
                },
              },
              {
                title: "Secret", width: 80,
                render: (_, r: EnvRow, i) => (
                  <Switch size="small" disabled={disabled} checked={r.secret}
                    onChange={(v) => onChange({ envVars: draft.envVars.map((x, j) => (j === i ? { ...x, secret: v, value: "", hasValue: false } : x)) })} />
                ),
              },
              {
                width: 50,
                render: (_, __, i) => <Button size="small" type="text" danger disabled={disabled} icon={<i className="ti ti-x" />} onClick={() => onChange({ envVars: draft.envVars.filter((_, j) => j !== i) })} />,
              },
            ]}
          />
          <Button size="small" disabled={disabled} icon={<i className="ti ti-plus" />} onClick={() => onChange({ envVars: [...draft.envVars, { key: rowKey(), name: "", value: "", secret: false }] })}>
            Add variable
          </Button>
          {!connections.length && <Alert className="mt-3" type="info" showIcon message="No database connections yet. Create them under Database Connections." />}
        </>
      )}
    </div>
  );
}

export const paramsFromText = (t: string) => (t.trim() ? JSON.parse(t) : {});
