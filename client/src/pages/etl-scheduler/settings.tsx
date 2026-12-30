import { useEffect, useMemo, useState, type ReactNode } from "react";
import { useApolloClient, useLazyQuery, useMutation, useQuery } from "@apollo/client";
import { Alert, Button, Col, DatePicker, Descriptions, Form, InputNumber, Popconfirm, Row, Select, Space, Spin, Table, Tag, message } from "antd";
import { Link, useBeforeUnload } from "react-router-dom";
import { useSelector } from "react-redux";
import dayjs from "dayjs";
import {
  ETL_AGENTS, ETL_CAN_MANAGE_SETTINGS, ETL_PROJECTS, ETL_RETENTION_PREVIEW, ETL_RUNTIMES, ETL_SAVE_SETTINGS,
  ETL_SETTINGS, ETL_STORAGE_DIAGNOSTIC, ETL_SYSTEM_DIAGNOSTICS,
} from "../../core/data/queries/etl";
import { all_routes } from "../../feature-module/router/all_routes";
import EtlShell, { gqlError } from "./etl-shell";
import { fmtTime, LANGUAGE_LABEL, MODE_LABEL } from "./common";
import { timezones } from "./schedule-options";

type Defaults = {
  timezone: string;
  timeoutSec: number;
  memoryMb: number;
  cpus: number;
  maxRetries: number;
  retryDelaySec: number;
  retryBackoff: string;
  overlapPolicy: string;
  projectAgents: { projectId: number; agentId: number }[];
};
type Draft = Partial<Defaults>;
type NumericKey = "timeoutSec" | "memoryMb" | "cpus" | "maxRetries" | "retryDelaySec";
type Health = { key: string; status: string; message: string; checkedAt: string; latencyMs?: number; details?: any };
const drafts = new Map<number, { revision: string; values: Draft }>();
const statusColors: Record<string, string> = { online: "green", offline: "red", degraded: "gold", unavailable: "default", revoked: "default" };
const healthLabels: Record<string, string> = {
  backend: "CX backend", metadata: "Metadata database", redis: "Redis", queue: "BullMQ queue",
  workers: "Workers", docker: "Docker Engine", storage: "Storage", agents: "Execution agents", retention: "Retention preview",
};

function HealthStatus({ status }: { status: string }) {
  return <Tag color={statusColors[status]} className="m-0 text-capitalize">{status}</Tag>;
}

function HealthResult({ result }: { result: Health }) {
  return <Space wrap size={8}><HealthStatus status={result.status} /><span>{result.message}</span>
    <span className="text-gray-500 text-xs">Checked {fmtTime(result.checkedAt)}{result.latencyMs != null ? ` · ${result.latencyMs} ms` : ""}</span>
  </Space>;
}

function Section({ title, children }: { title: string; children: ReactNode }) {
  return <Col xs={24} xl={12}><section className="etl-card p-3 h-100" aria-label={title}>
    <h2 className="text-base font-semibold mb-3">{title}</h2>{children}
  </section></Col>;
}

function Deployment({ items }: { items: { label: string; children: ReactNode }[] }) {
  return <div className="mb-3"><Space wrap size={6} className="mb-2"><Tag>Deployment-controlled</Tag><Tag color="gold">Service restart required to apply changes</Tag></Space>
    <Descriptions size="small" column={1} items={items.map((item) => ({ ...item, key: item.label }))} />
  </div>;
}

export default function EtlSettings() {
  const access = useQuery(ETL_CAN_MANAGE_SETTINGS);
  const userId = useSelector((state: any) => Number(state.auth.loggedUserId || 0));
  return <EtlShell title="Settings">
    {access.loading ? <Spin /> : access.data?.etlCanManageSettings === true ? <SettingsAdmin userId={userId} />
      : <Alert type="warning" showIcon message="ETL Settings requires a super administrator" />}
  </EtlShell>;
}

function SettingsAdmin({ userId }: { userId: number }) {
  const settings = useQuery(ETL_SETTINGS, { fetchPolicy: "network-only" });
  const data = settings.data?.etlSettings;
  if (settings.error) return <Alert type="error" showIcon message={gqlError(settings.error)} action={<Button onClick={() => settings.refetch()}>Retry</Button>} />;
  if (!data) return <Spin />;
  return <SettingsEditor userId={userId} initial={data} />;
}

function SettingsEditor({ userId, initial }: { userId: number; initial: any }) {
  const [settings, setSettings] = useState(initial);
  const [draftRevision, setDraftRevision] = useState(() => drafts.get(userId)?.revision ?? initial.revision);
  const [values, setValues] = useState<Draft>(() => drafts.get(userId)?.values ?? initial.overrides);
  const [save, saving] = useMutation(ETL_SAVE_SETTINGS);
  const client = useApolloClient();
  const diagnostics = useQuery(ETL_SYSTEM_DIAGNOSTICS, { fetchPolicy: "network-only", notifyOnNetworkStatusChange: true });
  const projects = useQuery(ETL_PROJECTS);
  const agents = useQuery(ETL_AGENTS, { fetchPolicy: "network-only" });
  const runtimes = useQuery(ETL_RUNTIMES);
  const [checkStorage, storageCheck] = useLazyQuery(ETL_STORAGE_DIAGNOSTIC, { fetchPolicy: "no-cache" });
  const [preview, previewQuery] = useLazyQuery(ETL_RETENTION_PREVIEW, { fetchPolicy: "no-cache" });
  const [locationId, setLocationId] = useState<number>();
  const [cutoff, setCutoff] = useState<string>();
  const [error, setError] = useState<string>();
  const canonical = (draft: Draft) => JSON.stringify(Object.entries(draft).filter(([, value]) => value !== undefined).sort(([a], [b]) => a.localeCompare(b)));
  const dirty = canonical(values) !== canonical(settings.overrides);
  const { deployment, baseline, bounds } = settings;
  const checks: Health[] = diagnostics.data?.etlSystemDiagnostics || [];
  const health = (key: string) => checks.find((check) => check.key === key);
  const queue = health("queue")?.details;
  const workers = health("workers")?.details?.workers || [];
  const locations = health("storage")?.details?.locations || [];
  const reportedAgents = health("agents")?.details?.agents || [];
  const storageResult = storageCheck.variables?.locationId === locationId ? storageCheck.data?.etlStorageDiagnostic : null;
  const previewResult = previewQuery.variables?.cutoff === cutoff ? previewQuery.data?.etlRetentionPreview : null;
  const zoneOptions = useMemo(() => [...new Set([...timezones(), settings.overrides.timezone].filter(Boolean))], [settings.overrides.timezone]);

  useEffect(() => {
    if (dirty) drafts.set(userId, { revision: draftRevision, values });
    else drafts.delete(userId);
  }, [dirty, draftRevision, userId, values]);
  useBeforeUnload((event) => {
    if (dirty) { event.preventDefault(); event.returnValue = ""; }
  });
  useEffect(() => {
    if (!dirty) return;
    const guard = (event: MouseEvent) => {
      if (event.button || event.ctrlKey || event.metaKey || event.altKey || event.shiftKey) return;
      const link = (event.target as Element | null)?.closest?.("a[href]") as HTMLAnchorElement | null;
      if (!link || link.target === "_blank" || link.href === window.location.href) return;
      if (!window.confirm("You have unsaved ETL settings. Leave this page?")) {
        event.preventDefault();
        event.stopPropagation();
      }
    };
    document.addEventListener("click", guard, true);
    return () => document.removeEventListener("click", guard, true);
  }, [dirty]);

  const change = <K extends keyof Defaults,>(key: K, value: Draft[K]) => setValues((current) => ({ ...current, [key]: value }));
  const saveDefaults = async (reset = false) => {
    setError(undefined);
    try {
      const { data } = await save({ variables: { input: reset ? {} : values, expectedRevision: draftRevision, reset } });
      const saved = data.etlSaveSettings;
      setSettings(saved);
      setDraftRevision(saved.revision);
      setValues(saved.overrides);
      message.success(reset ? "ETL defaults reset" : "ETL settings saved");
    } catch (failure) { setError(gqlError(failure)); }
  };
  const reload = async () => {
    setError(undefined);
    try {
      const { data } = await client.query({ query: ETL_SETTINGS, fetchPolicy: "network-only" });
      setSettings(data.etlSettings);
      setDraftRevision(data.etlSettings.revision);
      setValues(data.etlSettings.overrides);
    } catch (failure) { setError(gqlError(failure)); }
  };
  const numeric = (key: NumericKey, label: string) => <Form.Item label={label} htmlFor={`etl-setting-${key}`}>
    <InputNumber<number> id={`etl-setting-${key}`} className="w-full" {...bounds[key]} precision={key === "cpus" ? undefined : 0}
      step={key === "cpus" ? 0.1 : 1} value={values[key] ?? null} placeholder={String(baseline[key])} onChange={(value) => change(key, value ?? undefined)} />
  </Form.Item>;
  const editable = <Tag color="blue" className="mb-3">Editable · applies to new records</Tag>;
  const preferences = values.projectAgents || [];

  return <>
    <Space wrap className="mb-3">
      <Button type="primary" disabled={!dirty || draftRevision !== settings.revision} loading={saving.loading} onClick={() => saveDefaults()}>Save settings</Button>
      <Popconfirm title="Reset all editable settings to defaults?" description="Any unsaved settings on this page will be discarded." onConfirm={() => saveDefaults(true)}>
        <Button disabled={saving.loading || draftRevision !== settings.revision || (!dirty && !Object.keys(settings.overrides).length)}>Reset to Defaults</Button>
      </Popconfirm>
      <Popconfirm title="Reload saved settings and discard your changes?" disabled={!dirty} onConfirm={reload}>
        <Button disabled={saving.loading} onClick={dirty ? undefined : reload}>Reload settings</Button>
      </Popconfirm>
      {dirty && <Tag color="gold">Unsaved changes</Tag>}
      {settings.updatedAt && <span className="text-gray-500">Last saved {fmtTime(settings.updatedAt)}</span>}
    </Space>
    {error && <Alert className="mb-3" type="error" showIcon message={error} />}
    {draftRevision !== settings.revision && <Alert className="mb-3" type="warning" showIcon message="Saved settings changed while your draft was open. Review your draft before reloading saved settings." />}
    <Form layout="vertical" disabled={saving.loading}>
      <Row gutter={[16, 16]}>
        <Section title="General settings">
          {editable}
          <Form.Item label="Default schedule time zone" htmlFor="etl-default-timezone">
            <Select id="etl-default-timezone" allowClear showSearch placeholder="Use the browser time zone in CX" value={values.timezone}
              options={zoneOptions.map((zone) => ({ value: zone, label: zone }))} onChange={(zone) => change("timezone", zone)} />
          </Form.Item>
          <Form.Item label="Default execution location" extra="Central CX worker unless a project has an agent preference.">
            {(projects.data?.etlProjects || []).length ? <Table size="small" rowKey="id" pagination={{ pageSize: 5 }}
              dataSource={projects.data.etlProjects} columns={[
                { title: "Project", dataIndex: "name" },
                { title: "Execution location", render: (_, project: any) => <Select className="w-full" aria-label={`Execution location for ${project.name}`}
                  value={preferences.find((item) => item.projectId === project.id)?.agentId ?? 0}
                  options={[{ value: 0, label: "Central CX worker" }, ...(agents.data?.etlAgents || [])
                    .filter((agent: any) => agent.projectId === project.id).map((agent: any) => ({ value: agent.id, label: agent.name, disabled: agent.status === "revoked" }))]}
                  onChange={(agentId) => {
                    const next = preferences.filter((item) => item.projectId !== project.id);
                    if (agentId) next.push({ projectId: project.id, agentId });
                    change("projectAgents", next.sort((a, b) => a.projectId - b.projectId));
                  }} /> },
              ]} /> : <span className="text-gray-500">Central CX worker</span>}
          </Form.Item>
          <Deployment items={[
            { label: "ETL module", children: deployment.enabled ? "Enabled" : "Disabled" },
            { label: "Schedule registration", children: deployment.schedulerEnabled ? "Enabled" : "Disabled" },
            { label: "CX server time zone", children: deployment.serverTimezone },
            { label: "Minimum schedule interval", children: `${deployment.minIntervalSec} s` },
          ]} />
        </Section>
        <Section title="Redis and workers">
          <Deployment items={[
            { label: "Embedded worker", children: deployment.workerEmbedded ? "Enabled" : "Disabled" },
            { label: "Configured concurrency on CX", children: deployment.workerConcurrency },
            { label: "Finished queue entries kept per outcome", children: deployment.keepFinished },
          ]} />
          <Space direction="vertical" className="w-full">
            {["redis", "workers"].map((key) => health(key) && <HealthResult key={key} result={health(key)!} />)}
            {queue && <Descriptions size="small" column={{ xs: 1, sm: 2 }} items={Object.entries(queue).map(([key, count]) => ({ key, label: key, children: String(count) }))} />}
            {workers.map((worker: any, index: number) => <div key={index}>Worker {index + 1} ({worker.role}) · Concurrency {worker.concurrency ?? "unavailable"} · Heartbeat {fmtTime(worker.lastHeartbeat)}</div>)}
          </Space>
        </Section>
        <Section title="Runtime settings">
          {editable}
          <Row gutter={12}>
            <Col xs={24} sm={8}>{numeric("timeoutSec", "Timeout (s)")}</Col>
            <Col xs={24} sm={8}>{numeric("memoryMb", "Memory (MB)")}</Col>
            <Col xs={24} sm={8}>{numeric("cpus", "CPUs")}</Col>
          </Row>
          <Deployment items={[
            { label: "Resource ceilings", children: `${bounds.timeoutSec.max} s · ${bounds.memoryMb.max} MB · ${bounds.cpus.max} CPUs` },
            { label: "Docker base images", children: `${deployment.dockerBaseImages.python} · ${deployment.dockerBaseImages.node}` },
            { label: "Allowed Docker images", children: <span className="etl-mono break-all">{deployment.dockerAllowedImages}</span> },
            { label: "Native execution", children: deployment.nativeEnabled ? "Enabled with allowlists and version approval" : "Disabled" },
          ]} />
          <Link to={all_routes.etlRuntimes}>Runtime Environments</Link>
        </Section>
        <Section title="Execution policies">
          {editable}
          <Row gutter={12}>
            <Col xs={24} sm={12}>{numeric("maxRetries", "Automatic retries")}</Col>
            <Col xs={24} sm={12}>{numeric("retryDelaySec", "Retry delay (s)")}</Col>
            <Col xs={24} sm={12}><Form.Item label="Retry backoff" htmlFor="etl-backoff">
              <Select id="etl-backoff" allowClear placeholder="Fixed" value={values.retryBackoff} onChange={(value) => change("retryBackoff", value)}
                options={[{ value: "fixed", label: "Fixed" }, { value: "exponential", label: "Exponential" }]} />
            </Form.Item></Col>
            <Col xs={24} sm={12}><Form.Item label="If the previous run is still running" htmlFor="etl-overlap">
              <Select id="etl-overlap" allowClear placeholder="Skip" value={values.overlapPolicy} onChange={(value) => change("overlapPolicy", value)}
                options={[{ value: "skip", label: "Skip" }, { value: "queue", label: "Queue one run" }]} />
            </Form.Item></Col>
          </Row>
          <p className="text-gray-500 mb-0">Automatic retries require a central job with a safe load strategy. Agent jobs require manual review before retry.</p>
        </Section>
        <Section title="Storage settings">
          <Deployment items={[{ label: "Approved local storage roots", children: deployment.localStorageRoots.length
            ? <span className="break-all">{deployment.localStorageRoots.join(", ")}</span> : "None configured" }]} />
          <Descriptions size="small" column={1} items={[
            { key: "docker", label: "Docker file input and output", children: <code>/work/input · /work/output</code> },
            { key: "native", label: "Native file input and output", children: "Per-run staging or the approved input folder, via ETL_INPUT_DIR and ETL_OUTPUT_DIR" },
            { key: "outputs", label: "Saved output prefix", children: <code>output/&lt;execution ID&gt;/&lt;attempt&gt;</code> },
          ]} />
          <Space wrap className="my-2">
            <Select aria-label="Registered storage location" placeholder="Local or SeaweedFS / S3 location" style={{ width: 260, maxWidth: "100%" }} value={locationId}
              onChange={setLocationId} options={locations.map((item: any) => ({ value: item.id, label: `${item.name} (${item.mode === "local" ? "Local" : "S3"})` }))} />
            <Button disabled={!locationId} loading={storageCheck.loading} onClick={() => locationId && checkStorage({ variables: { locationId } })}>Check connectivity</Button>
          </Space>
          {storageCheck.error && <Alert type="error" showIcon message="The storage check could not be loaded." />}
          {storageResult && <div className="mb-2"><HealthResult result={storageResult} /></div>}
          <Link to={all_routes.etlStorage}>Object Storage</Link>
        </Section>
        <Section title="Logs and retention">
          <Deployment items={[
            { label: "Finished-run logs on CX", children: deployment.logRetentionDays ? `${deployment.logRetentionDays} days when this deployment runs a worker` : "Preserved by this deployment" },
            { label: "Log limits", children: `${deployment.maxLogLines} lines · ${deployment.maxLogLineLength} characters per line` },
          ]} />
          <Descriptions size="small" column={1} items={[{ key: "history", label: "Execution history", children: "Preserved. No automatic history cleanup." }]} />
          <Space wrap className="my-2"><DatePicker aria-label="Retention cutoff date (UTC)" placeholder="Cutoff date (UTC)"
            disabledDate={(date) => date.format("YYYY-MM-DD") > new Date().toISOString().slice(0, 10)} onChange={(date) => setCutoff(date ? dayjs(date).format("YYYY-MM-DD") : undefined)} />
            <Button disabled={!cutoff} loading={previewQuery.loading} onClick={() => cutoff && preview({ variables: { cutoff } })}>Preview retention</Button>
          </Space>
          {previewQuery.error && <Alert type="error" showIcon message={gqlError(previewQuery.error)} />}
          {previewResult && <><HealthResult result={previewResult} />{previewResult.details && <p>Finished executions: {previewResult.details.executions} · Eligible log lines: {previewResult.details.logs}</p>}</>}
        </Section>
        <Section title="Security and execution agents">
          <p>Settings and diagnostics require a CX super administrator. Runtime and script version approvals are managed in their existing pages.</p>
          <Descriptions size="small" column={1} items={[
            { key: "native", label: "Deployment-approved host access", children: `${deployment.approvedInterpreters} interpreter(s) · ${deployment.approvedNativeDirectories} folder(s)` },
          ]} />
          <Table size="small" rowKey="id" pagination={{ pageSize: 4 }} scroll={{ x: 410 }} dataSource={runtimes.data?.etlRuntimes || []} columns={[
            { title: "Runtime", dataIndex: "name" },
            { title: "Language / mode", render: (_, runtime: any) => `${LANGUAGE_LABEL[runtime.language]} · ${MODE_LABEL[runtime.mode] || runtime.mode}` },
            { title: "Approval / status", render: (_, runtime: any) => runtime.approvedAt ? `Approved ${fmtTime(runtime.approvedAt)}` : runtime.status },
          ]} />
          <Table size="small" rowKey="id" pagination={{ pageSize: 4 }} scroll={{ x: 410 }} dataSource={reportedAgents} columns={[
            { title: "Agent", dataIndex: "name" }, { title: "Status", dataIndex: "status", render: (status) => <HealthStatus status={status} /> },
            { title: "Last heartbeat", dataIndex: "lastHeartbeat", render: fmtTime },
          ]} />
          <Link to={all_routes.etlAgents}>Execution Agents</Link>
        </Section>
        <Section title="System diagnostics">
          <Button className="mb-3" icon={<i className="ti ti-refresh" />} loading={diagnostics.loading} onClick={() => diagnostics.refetch()}>Refresh diagnostics</Button>
          {diagnostics.error && <Alert type="error" showIcon message="Diagnostics could not be loaded from CX." />}
          {checks.map((result) => <div key={result.key} className="etl-check">
            <div><div className="font-medium">{healthLabels[result.key] || result.key}</div><HealthResult result={result} /></div>
          </div>)}
        </Section>
      </Row>
    </Form>
  </>;
}
