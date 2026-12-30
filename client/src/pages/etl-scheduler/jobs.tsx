import { useEffect, useMemo, useState } from "react";
import { useLazyQuery, useMutation, useQuery } from "@apollo/client";
import {
  Alert, Button, Checkbox, Col, Divider, Empty, Form, Input, InputNumber, Modal, Popconfirm, Radio, Row, Select, Space, Switch, Table, Tag, Tooltip, message,
} from "antd";
import { Link, useNavigate } from "react-router-dom";
import { all_routes } from "../../feature-module/router/all_routes";
import {
  ETL_AGENTS, ETL_CONNECTIONS, ETL_CREATION_DEFAULTS, ETL_DELETE_JOB, ETL_JOBS, ETL_PROJECTS, ETL_RUN_JOB, ETL_RUNTIMES, ETL_SAVE_JOB, ETL_SCRIPT, ETL_SCRIPTS, ETL_SET_JOB_ENABLED,
} from "../../core/data/queries/etl";
import EtlShell, { PhaseTag, gqlError, useEtlCanManage } from "./etl-shell";
import { ENGINE_LABEL, LANGUAGE_LABEL, LOAD_STRATEGY_LABEL, ModeTag, RunStatusTag, fmtRelative, fmtTime } from "./common";

const ALIAS = /^[A-Z][A-Z0-9_]{0,30}$/;

// ETL jobs: a published script version + runtime + connections + parameters + run policy.
export default function EtlJobs() {
  const canManage = useEtlCanManage();
  const navigate = useNavigate();
  const [projectId, setProjectId] = useState<number | undefined>();
  const [search, setSearch] = useState("");
  const jobs = useQuery(ETL_JOBS, { variables: { projectId: projectId ?? null }, fetchPolicy: "network-only", pollInterval: 15000 });
  const projects = useQuery(ETL_PROJECTS, { fetchPolicy: "cache-and-network" });
  const [run] = useMutation(ETL_RUN_JOB);
  const [setEnabled] = useMutation(ETL_SET_JOB_ENABLED);
  const [remove] = useMutation(ETL_DELETE_JOB);
  const [editing, setEditing] = useState<any | null>(null);

  const list: any[] = jobs.data?.etlJobs || [];
  const projectMap = useMemo(() => new Map((projects.data?.etlProjects || []).map((p: any) => [p.id, p])), [projects.data]);
  const shown = list.filter((j) => !search || `${j.name} ${j.description || ""} ${j.scriptName || ""}`.toLowerCase().includes(search.toLowerCase()));

  const doRun = async (j: any) => {
    try {
      const { data } = await run({ variables: { id: j.id } });
      const e = data.etlRunJob;
      // message renders outside the router: navigate() instead of <Link>.
      message.success(<span>Run #{e.id} queued. <a onClick={() => navigate(`${all_routes.etlHistory}?execution=${e.id}`)}>Open log</a></span>);
      jobs.refetch();
    } catch (e) {
      message.error(gqlError(e));
    }
  };
  const toggle = async (j: any, enabled: boolean) => {
    try {
      await setEnabled({ variables: { id: j.id, enabled } });
      message.success(enabled ? "Job enabled; its active schedules are registered" : "Job disabled; its schedules are removed from the queue");
      jobs.refetch();
    } catch (e) {
      message.error(gqlError(e));
    }
  };
  const del = async (j: any, withHistory: boolean) => {
    try {
      await remove({ variables: { id: j.id, withHistory } });
      message.success("Job deleted");
      jobs.refetch();
    } catch (e) {
      message.error(gqlError(e));
    }
  };

  return (
    <EtlShell
      title="ETL Jobs"
      badge={<PhaseTag status="available" phase={3} />}
      actions={
        <>
          <Select allowClear placeholder="All projects" style={{ width: 200 }} value={projectId} onChange={setProjectId}
            options={(projects.data?.etlProjects || []).map((p: any) => ({ value: p.id, label: p.name }))} />
          <Input allowClear placeholder="Search jobs" prefix={<i className="ti ti-search" />} style={{ width: 220 }} value={search} onChange={(e) => setSearch(e.target.value)} />
          <Button icon={<i className="ti ti-refresh" />} onClick={() => jobs.refetch()} loading={jobs.loading} />
          {canManage && <Button type="primary" icon={<i className="ti ti-plus" />} onClick={() => setEditing({ projectId })}>New job</Button>}
        </>
      }
    >
      {jobs.error && <Alert className="mb-3" type="error" showIcon message={gqlError(jobs.error)} />}
      <div className="etl-card p-2">
        <Table
          size="middle"
          rowKey="id"
          loading={jobs.loading && !jobs.data}
          dataSource={shown}
          scroll={{ x: 1250 }}
          pagination={{ pageSize: 20, hideOnSinglePage: true }}
          locale={{ emptyText: <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description={canManage ? "No jobs yet. Create one from a published script version." : "No jobs"} /> }}
          columns={[
            {
              title: "Job", dataIndex: "name", fixed: "left", width: 230,
              render: (v, j) => (
                <div>
                  <div className="font-medium">{v}</div>
                  {j.description && <div className="text-xs text-gray-500">{j.description}</div>}
                  {projectMap.get(j.projectId) && <Tag className="mt-1">{(projectMap.get(j.projectId) as any).name}</Tag>}
                </div>
              ),
            },
            {
              title: "Script / version", key: "script", width: 210,
              render: (_, j) => (
                <div>
                  <div>{j.scriptName || "—"} <span className="text-xs text-gray-500">{LANGUAGE_LABEL[j.language] || ""}</span></div>
                  <div className="text-xs text-gray-500">{j.followDeployed ? `follows published (v${j.effectiveVersion ?? "—"})` : `pinned v${j.scriptVersion}`}</div>
                </div>
              ),
            },
            { title: "Runtime", key: "runtime", width: 170, render: (_, j) => (j.language === "sql" ? <Tag className="m-0">SQL</Tag> : <Space size={4} wrap><ModeTag mode={j.runtimeMode} /><span className="text-xs">{j.runtimeName}</span></Space>) },
            { title: "Execution location", key: "location", width: 160, render: (_, j) => j.agentId ? `Agent #${j.agentId}` : "Central CX server" },
            {
              title: "Schedules", key: "sched", width: 170,
              render: (_, j) => (
                <div>
                  <Link to={`${all_routes.etlTriggers}?job=${j.id}`}>{j.activeTriggerCount}/{j.triggerCount} active</Link>
                  {j.nextRunAt && <div className="text-xs text-gray-500">Next {fmtTime(j.nextRunAt)} ({fmtRelative(j.nextRunAt)})</div>}
                </div>
              ),
            },
            {
              title: "Last run", key: "last", width: 190,
              render: (_, j) => j.lastExecution ? (
                <Link to={`${all_routes.etlHistory}?execution=${j.lastExecution.id}`}>
                  <Space size={4}><RunStatusTag status={j.lastExecution.status} /><span className="text-xs text-gray-500">{fmtRelative(j.lastExecution.finishedAt || j.lastExecution.queuedAt)}</span></Space>
                </Link>
              ) : <span className="text-gray-400">Never</span>,
            },
            {
              title: "Policy", key: "policy", width: 220,
              render: (_, j) => (
                <Space size={4} wrap>
                  <Tooltip title="What happens when the previous run is still running"><Tag className="m-0">overlap: {j.overlapPolicy}</Tag></Tooltip>
                  <Tooltip title={LOAD_STRATEGY_LABEL[j.loadStrategy]}><Tag className="m-0" color={j.retryAllowed ? "green" : undefined}>{j.retryAllowed ? `${j.maxRetries} retr${j.maxRetries === 1 ? "y" : "ies"}` : "no retry"}</Tag></Tooltip>
                  <Tag className="m-0">{j.timeoutSec}s</Tag>
                  {j.targetTables?.length > 0 && <Tooltip title={j.targetTables.join(", ")}><Tag className="m-0" color="purple">{j.targetTables.length} target{j.targetTables.length > 1 ? "s" : ""}</Tag></Tooltip>}
                </Space>
              ),
            },
            { title: "Enabled", dataIndex: "enabled", width: 90, render: (v, j) => <Switch size="small" checked={v} disabled={!canManage} onChange={(c) => toggle(j, c)} /> },
            {
              title: "", key: "actions", fixed: "right", width: 190,
              render: (_, j) => (
                <Space size={4}>
                  {canManage && <Tooltip title="Run now"><Button size="small" type="primary" icon={<i className="ti ti-player-play" />} disabled={!j.enabled} onClick={() => doRun(j)} /></Tooltip>}
                  <Tooltip title="Execution history"><Button size="small" icon={<i className="ti ti-history" />} onClick={() => navigate(`${all_routes.etlHistory}?job=${j.id}`)} /></Tooltip>
                  <Tooltip title="Schedules"><Button size="small" icon={<i className="ti ti-calendar-time" />} onClick={() => navigate(`${all_routes.etlTriggers}?job=${j.id}`)} /></Tooltip>
                  {canManage && <Tooltip title="Edit"><Button size="small" icon={<i className="ti ti-edit" />} onClick={() => setEditing(j)} /></Tooltip>}
                  {canManage && (
                    <Popconfirm
                      title="Delete this job?"
                      description={j.lastExecution ? "Its schedules and its execution history are deleted too." : "Its schedules are deleted too."}
                      okButtonProps={{ danger: true }}
                      onConfirm={() => del(j, !!j.lastExecution)}
                    >
                      <Button size="small" danger icon={<i className="ti ti-trash" />} />
                    </Popconfirm>
                  )}
                </Space>
              ),
            },
          ]}
        />
      </div>
      {editing && <JobEditor job={editing} projects={projects.data?.etlProjects || []} onClose={(saved) => { setEditing(null); if (saved) jobs.refetch(); }} />}
    </EtlShell>
  );
}

function JobEditor({ job, projects, onClose }: { job: any; projects: any[]; onClose: (saved: boolean) => void }) {
  const [form] = Form.useForm();
  const [save, saving] = useMutation(ETL_SAVE_JOB);
  const projectId = Form.useWatch("projectId", form);
  const scriptId = Form.useWatch("scriptId", form);
  const maxRetries = Form.useWatch("maxRetries", form) || 0;
  const loadStrategy = Form.useWatch("loadStrategy", form);
  const idempotent = Form.useWatch("idempotentConfirmed", form);
  const location = Form.useWatch("executionLocation", form);
  const scripts = useQuery(ETL_SCRIPTS, { variables: { projectId: projectId ?? null }, fetchPolicy: "network-only" });
  const runtimes = useQuery(ETL_RUNTIMES, { fetchPolicy: "cache-and-network" });
  const agents = useQuery(ETL_AGENTS);
  const connections = useQuery(ETL_CONNECTIONS, { variables: { projectId: null }, fetchPolicy: "cache-and-network" });
  const [loadScript, scriptQ] = useLazyQuery(ETL_SCRIPT, { fetchPolicy: "network-only" });
  useEffect(() => { if (scriptId) loadScript({ variables: { id: scriptId } }); }, [scriptId, loadScript]);

  const publishedScripts = (scripts.data?.etlScripts || []).filter((s: any) => s.publishedVersion);
  const creationProject = projectId ?? publishedScripts.find((s: any) => s.id === scriptId)?.projectId ?? null;
  const defaultsQuery = useQuery(ETL_CREATION_DEFAULTS, { skip: !!job.id, variables: { projectId: creationProject }, fetchPolicy: "network-only" });
  const defaults = defaultsQuery.data?.etlCreationDefaults;
  useEffect(() => {
    if (job.id || !defaults) return;
    const fields = { timeoutSec: defaults.timeoutSec, memoryMb: defaults.jobMemoryMb, cpus: defaults.jobCpus,
      retryDelaySec: defaults.retryDelaySec, retryBackoff: defaults.retryBackoff, overlapPolicy: defaults.overlapPolicy,
      executionLocation: defaults.agentId ?? 0 };
    form.setFields(Object.entries(fields).filter(([name]) => !form.isFieldTouched(name)).map(([name, value]) => ({ name, value, touched: false })));
  }, [defaults, form, job.id]);
  useEffect(() => {
    if (job.id || !defaults || form.isFieldTouched("maxRetries")) return;
    const eligible = !location && (loadStrategy === "read_only" || (loadStrategy && loadStrategy !== "append" && idempotent));
    form.setFields([{ name: "maxRetries", value: eligible ? defaults.maxRetries : 0, touched: false }]);
  }, [defaults, form, idempotent, job.id, loadStrategy, location]);
  const script = scriptQ.data?.etlScript;
  const versions = (script?.versions || []).filter((v: any) => v.published);
  const language = script?.language;
  const pinned = Form.useWatch("scriptVersion", form);
  const version = versions.find((v: any) => v.version === (pinned || script?.publishedVersion));
  const versionRuntime = (runtimes.data?.etlRuntimes || []).find((r: any) => r.id === version?.runtimeId);
  const runtimeLocked = !!versionRuntime && (versionRuntime.mode !== "docker" || version?.sourceType === "file");
  const runtimeOptions = (runtimes.data?.etlRuntimes || []).filter((r: any) => r.language === language && (runtimeLocked ? r.id === versionRuntime.id : r.mode === "docker"));

  const initial = {
    name: job.name || "", description: job.description || "", projectId: job.projectId ?? undefined, scriptId: job.scriptId,
    scriptVersion: job.followDeployed === false ? job.scriptVersion : 0,
    runtimeId: job.runtimeId ?? null, sqlConnectionId: job.sqlConnectionId ?? null, executionLocation: job.agentId ?? 0,
    connectionRefs: job.connectionRefs || [], params: job.params && Object.keys(job.params).length ? JSON.stringify(job.params, null, 2) : "",
    timeoutSec: job.timeoutSec ?? 300, memoryMb: job.memoryMb ?? null, cpus: job.cpus ?? null, commitSql: job.commitSql !== false,
    overlapPolicy: job.overlapPolicy || "skip", targetTables: job.targetTables || [], loadStrategy: job.loadStrategy || "append",
    maxRetries: job.maxRetries ?? 0, retryDelaySec: job.retryDelaySec ?? 60, retryBackoff: job.retryBackoff || "fixed",
    idempotentConfirmed: job.idempotentConfirmed === true, enabled: job.id ? job.enabled : true,
  };

  const submit = async () => {
    const v = await form.validateFields();
    let params: any = {};
    if (v.params?.trim()) {
      try { params = JSON.parse(v.params); } catch { message.error("Parameters must be valid JSON"); return; }
    }
    try {
      const { executionLocation, ...values } = v;
      await save({ variables: { input: { ...values, agentId: executionLocation || null, id: job.id, params,
        scriptVersion: v.scriptVersion || null, connectionRefs: (v.connectionRefs || []).filter((r: any) => r?.alias && r?.connectionId) } } });
      message.success(job.id ? "Job updated" : "Job created");
      onClose(true);
    } catch (e) {
      message.error(gqlError(e));
    }
  };

  return (
    <Modal open width={920} title={job.id ? `Edit job: ${job.name}` : "New ETL job"} okText="Save" onOk={submit} confirmLoading={saving.loading} okButtonProps={{ disabled: !job.id && !defaults }} onCancel={() => onClose(false)} destroyOnHidden maskClosable={false}>
      {!job.id && defaultsQuery.error && <Alert type="error" showIcon message="ETL creation defaults could not be loaded" action={<Button onClick={() => defaultsQuery.refetch()}>Retry</Button>} />}
      <Form form={form} layout="vertical" initialValues={initial} preserve={false} className="mt-2">
        <Row gutter={12}>
          <Col span={12}><Form.Item name="name" label="Job name" rules={[{ required: true, whitespace: true }, { max: 150 }]}><Input placeholder="e.g. Call Reason Details (5 min)" /></Form.Item></Col>
          <Col span={8}>
            <Form.Item name="projectId" label="Project">
              <Select allowClear placeholder="Any project" options={projects.map((p) => ({ value: p.id, label: p.name }))} onChange={() => {
                form.setFieldsValue({ scriptId: undefined, scriptVersion: 0, runtimeId: null });
                form.setFields([{ name: "executionLocation", value: 0, touched: false }]);
              }} />
            </Form.Item>
          </Col>
          <Col span={4}><Form.Item name="enabled" label="Enabled" valuePropName="checked"><Switch /></Form.Item></Col>
        </Row>
        <Form.Item name="description" label="Description" rules={[{ max: 1000 }]}><Input placeholder="What this job loads, from where to where" /></Form.Item>
        <Form.Item name="executionLocation" label="Execution location">
          <Select options={[{ value: 0, label: "Central CX server" },
            ...(agents.data?.etlAgents || []).filter((a: any) => a.projectId === (projectId ?? script?.projectId))
              .map((a: any) => ({ value: a.id, label: `${a.name} (${a.status})`, disabled: a.status === "revoked" }))]}
            onChange={(location) => { if (location) form.setFieldValue("maxRetries", 0); }} />
        </Form.Item>

        <Divider orientation="left" plain className="my-2">Script</Divider>
        <Row gutter={12}>
          <Col span={12}>
            <Form.Item name="scriptId" label="Script (published scripts only)" rules={[{ required: true, message: "Select a script" }]}>
              <Select showSearch optionFilterProp="label" placeholder="Select a script" loading={scripts.loading}
                notFoundContent="No published scripts. Publish a version in the Script Workspace first."
                options={publishedScripts.map((s: any) => ({ value: s.id, label: `${s.name} (${LANGUAGE_LABEL[s.language]})` }))}
                onChange={() => {
                  form.setFieldsValue({ scriptVersion: 0, runtimeId: null, sqlConnectionId: null });
                  if (!job.id && projectId == null) form.setFields([{ name: "executionLocation", value: 0, touched: false }]);
                }} />
            </Form.Item>
          </Col>
          <Col span={12}>
            <Form.Item name="scriptVersion" label="Version" tooltip="Jobs run published versions only. 'Follow' always runs the script's current published version.">
              <Select options={[{ value: 0, label: `Follow the published version${script?.publishedVersion ? ` (now v${script.publishedVersion})` : ""}` },
                ...versions.map((v: any) => ({ value: v.version, label: `Pin v${v.version}${v.notes ? ` — ${v.notes}` : ""}` }))]} disabled={!script} />
            </Form.Item>
          </Col>
        </Row>
        {language && language !== "sql" && (
          <Form.Item name="runtimeId" label="Runtime" tooltip={runtimeLocked ? "Native and trusted-file versions run only with the runtime they were approved for" : "Any Docker runtime of the same language; empty = the version's runtime"}>
            <Select allowClear placeholder={versionRuntime ? `Version's runtime: ${versionRuntime.name}` : "Version's runtime"}
              options={runtimeOptions.map((r: any) => ({ value: r.id, label: <Space size={4}><ModeTag mode={r.mode} />{r.name}</Space> }))} />
          </Form.Item>
        )}
        {language === "sql" && (
          <Row gutter={12}>
            <Col span={16}>
              <Form.Item name="sqlConnectionId" label="SQL connection" tooltip="Empty = the connection saved with the version">
                <Select allowClear placeholder="Version's connection" options={(connections.data?.etlConnections || []).filter((c: any) => ["postgres", "mssql", "mysql"].includes(c.engine)).map((c: any) => ({ value: c.id, label: `${c.name} (${ENGINE_LABEL[c.engine]})` }))} />
              </Form.Item>
            </Col>
            <Col span={8}><Form.Item name="commitSql" label="Commit changes" valuePropName="checked" tooltip="Off = dry run: every statement is rolled back"><Switch /></Form.Item></Col>
          </Row>
        )}

        {language && language !== "sql" && (
          <>
            <Divider orientation="left" plain className="my-2">Source and destination connections</Divider>
            <div className="text-xs text-gray-500 mb-2">Added to the version's connections (same alias = replaced). The script reads ETL_CONN_&lt;ALIAS&gt;_HOST, _USER, _PASSWORD … from its environment.</div>
            <Form.List name="connectionRefs">
              {(fields, { add, remove }) => (
                <>
                  {fields.map((f) => (
                    <Row gutter={8} key={f.key} align="top">
                      <Col span={6}><Form.Item name={[f.name, "alias"]} rules={[{ required: true, pattern: ALIAS, message: "A–Z, 0–9, _" }]} normalize={(v) => String(v || "").toUpperCase()}><Input placeholder="ALIAS e.g. SOURCE" /></Form.Item></Col>
                      <Col span={10}><Form.Item name={[f.name, "connectionId"]} rules={[{ required: true }]}><Select placeholder="Connection" options={(connections.data?.etlConnections || []).map((c: any) => ({ value: c.id, label: `${c.name} (${ENGINE_LABEL[c.engine] || c.engine})` }))} /></Form.Item></Col>
                      <Col span={6}><Form.Item name={[f.name, "role"]} initialValue="source"><Select options={[{ value: "source", label: "Source" }, { value: "target", label: "Destination" }, { value: "other", label: "Other" }]} /></Form.Item></Col>
                      <Col span={2}><Button icon={<i className="ti ti-trash" />} onClick={() => remove(f.name)} /></Col>
                    </Row>
                  ))}
                  <Button size="small" icon={<i className="ti ti-plus" />} onClick={() => add({ role: "source" })}>Add connection</Button>
                </>
              )}
            </Form.List>
          </>
        )}

        <Divider orientation="left" plain className="my-2">Execution</Divider>
        <Row gutter={12}>
          <Col span={12}>
            <Form.Item name="params" label="Parameters (JSON)" tooltip="Merged over the version's parameters; the script reads ETL_PARAMS">
              <Input.TextArea rows={4} className="etl-mono" placeholder='{ "days_back": 1 }' />
            </Form.Item>
          </Col>
          <Col span={12}>
            <Row gutter={8}>
              <Col span={12}><Form.Item name="timeoutSec" label="Timeout (s)" rules={[{ required: true }]}><InputNumber min={5} max={86400} className="w-100" /></Form.Item></Col>
              {language !== "sql" && <Col span={12}><Form.Item name="memoryMb" label="Memory (MB)" tooltip="Empty = the version's setting (Docker / Linux native)"><InputNumber min={64} max={65536} className="w-100" placeholder="version" /></Form.Item></Col>}
              {language !== "sql" && <Col span={12}><Form.Item name="cpus" label="CPUs" tooltip="Docker only; empty = the version's setting"><InputNumber min={0.1} max={64} step={0.5} className="w-100" placeholder="version" /></Form.Item></Col>}
            </Row>
          </Col>
        </Row>

        <Divider orientation="left" plain className="my-2">Concurrency and retries</Divider>
        <Row gutter={12}>
          <Col span={12}>
            <Form.Item name="overlapPolicy" label="If the previous run is still running">
              <Radio.Group options={[{ value: "skip", label: "Skip this run" }, { value: "queue", label: "Queue it (one waiting run)" }]} />
            </Form.Item>
          </Col>
          <Col span={12}>
            <Form.Item name="targetTables" label="Target tables (locked while the job runs)" tooltip="Jobs that list the same table never run at the same time; the later one waits. Use connection/database.schema.table">
              <Select mode="tags" tokenSeparators={[","]} placeholder="e.g. cx_dwh.dbo.call_reason_details" />
            </Form.Item>
          </Col>
        </Row>
        <Row gutter={12}>
          <Col span={12}>
            <Form.Item name="loadStrategy" label="Load strategy" tooltip="How the script writes data. Only idempotent strategies may be retried automatically.">
              <Select options={Object.entries(LOAD_STRATEGY_LABEL).map(([value, label]) => ({ value, label }))} />
            </Form.Item>
          </Col>
          <Col span={4}><Form.Item name="maxRetries" label="Retries"><InputNumber min={0} max={10} className="w-100" /></Form.Item></Col>
          <Col span={4}><Form.Item name="retryDelaySec" label="Delay (s)"><InputNumber min={1} max={86400} className="w-100" disabled={!maxRetries} /></Form.Item></Col>
          <Col span={4}><Form.Item name="retryBackoff" label="Backoff"><Select disabled={!maxRetries} options={[{ value: "fixed", label: "Fixed" }, { value: "exponential", label: "Exponential" }]} /></Form.Item></Col>
        </Row>
        {maxRetries > 0 && loadStrategy === "append" && <Alert type="warning" showIcon className="mb-2" message="Automatic retries need an idempotent load strategy: an 'append' script could load the same rows twice." />}
        {maxRetries > 0 && loadStrategy && !["append", "read_only"].includes(loadStrategy) && (
          <Form.Item name="idempotentConfirmed" valuePropName="checked" rules={[{ validator: (_, v) => (v ? Promise.resolve() : Promise.reject(new Error("Required for automatic retries"))) }]}>
            <Checkbox>I confirm this script can be re-run safely: a retry or a re-run after a crash does not duplicate or corrupt data ({LOAD_STRATEGY_LABEL[loadStrategy]}).</Checkbox>
          </Form.Item>
        )}
      </Form>
    </Modal>
  );
}
