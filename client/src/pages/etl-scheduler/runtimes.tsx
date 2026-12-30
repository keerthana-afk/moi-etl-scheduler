import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery } from "@apollo/client";
import {
  Alert, AutoComplete, Button, Col, Drawer, Form, Input, InputNumber, Modal, Popconfirm, Row, Segmented, Select, Space, Table, Tag, Tooltip, message,
} from "antd";
import {
  ETL_BUILD_RUNTIME, ETL_DELETE_RUNTIME, ETL_NATIVE_STATUS, ETL_PROJECTS, ETL_RUNTIME, ETL_RUNTIMES, ETL_SAVE_RUNTIME,
} from "../../core/data/queries/etl";
import EtlShell, { PhaseTag, gqlError, useEtlCanApproveNative, useEtlCanManage } from "./etl-shell";
import { LANGUAGE_LABEL, ModeTag, RuntimeStatusTag, fmtTime } from "./common";

type Mode = "docker" | "native" | "venv";
type Runtime = {
  id: number; name: string; language: "python" | "node"; version: string; mode: Mode; baseImage: string | null; packages: string[];
  limits: { memoryMb?: number; cpus?: number; timeoutSec?: number }; status: string; isBuiltin: boolean;
  builtImage?: string; builtAt?: string; executablePath?: string | null; workingDirectory?: string | null; projectId?: number | null;
  envPath?: string | null; approvedAt?: string | null; nativeDisabled?: boolean;
};

const isNative = (m?: string) => m === "native" || m === "venv";

// Runtimes: Docker images (default) or, when the server allows it, native interpreters on the CX host
// (plain interpreter, or a Python virtual environment). Packages are approved per runtime and installed
// once while the runtime is built / prepared, never while a script runs.
export default function EtlRuntimes() {
  const canManage = useEtlCanManage();
  const canApprove = useEtlCanApproveNative();
  const list = useQuery(ETL_RUNTIMES, { fetchPolicy: "network-only" });
  const native = useQuery(ETL_NATIVE_STATUS, { fetchPolicy: "network-only" });
  const projects = useQuery(ETL_PROJECTS, { fetchPolicy: "network-only" });
  const [save, saving] = useMutation(ETL_SAVE_RUNTIME);
  const [remove] = useMutation(ETL_DELETE_RUNTIME);
  const [build] = useMutation(ETL_BUILD_RUNTIME);
  const [editing, setEditing] = useState<Partial<Runtime> | null>(null);
  const [logFor, setLogFor] = useState<Runtime | null>(null);
  const [form] = Form.useForm();
  const language: string = Form.useWatch("language", form);
  const mode: Mode = Form.useWatch("mode", form) || "docker";

  const runtimes: Runtime[] = list.data?.etlRuntimes || [];
  const ns = native.data?.etlNativeStatus;
  const nativeOn = !!ns?.enabled;
  const anyBuilding = runtimes.some((r) => r.status === "building");
  const projectOptions = (projects.data?.etlProjects || []).map((p: any) => ({ value: p.id, label: p.name }));
  const mayChange = (r: Partial<Runtime>) => canManage && (!isNative(r.mode) || canApprove);

  useEffect(() => {
    if (anyBuilding) list.startPolling(3000);
    else list.stopPolling();
    return () => list.stopPolling();
  }, [anyBuilding]); // eslint-disable-line react-hooks/exhaustive-deps

  const submit = async () => {
    const v = await form.validateFields();
    try {
      const input: any = {
        id: editing?.id, name: v.name, language: v.language, version: v.version, mode: v.mode,
        packages: v.packages || "", limits: { memoryMb: v.memoryMb, cpus: v.cpus, timeoutSec: v.timeoutSec },
      };
      if (isNative(v.mode)) Object.assign(input, { executablePath: v.executablePath, workingDirectory: v.workingDirectory || "", projectId: v.projectId ?? null });
      else input.baseImage = v.baseImage || undefined;
      const { data } = await save({ variables: { input } });
      const r = data.etlSaveRuntime as Runtime;
      message.success(r.status === "pending" ? `Saved. ${isNative(r.mode) ? "Prepare" : "Build"} '${r.name}' before scripts can use it.` : "Saved");
      setEditing(null);
      list.refetch();
    } catch (e) {
      message.error(gqlError(e));
    }
  };

  const startBuild = async (r: Runtime, force = false) => {
    try {
      const { data } = await build({ variables: { id: r.id, force } });
      const res = data.etlBuildRuntime as Runtime;
      message.info(res.status === "ready" ? `${r.name}: already ${isNative(r.mode) ? "prepared" : "built"} (cached)` : `${r.name}: ${isNative(r.mode) ? "preparation" : "build"} started`);
      list.refetch();
      if (res.status === "building") setLogFor(res);
    } catch (e) {
      message.error(gqlError(e));
    }
  };

  const del = async (r: Runtime) => {
    try {
      await remove({ variables: { id: r.id } });
      message.success("Runtime deleted");
      list.refetch();
    } catch (e) {
      message.error(gqlError(e));
    }
  };

  const modeOptions = [
    { value: "docker", label: "Docker container" },
    { value: "native", label: "Native interpreter", disabled: !nativeOn || !canApprove },
    { value: "venv", label: "Python venv", disabled: !nativeOn || !canApprove || language === "node" },
  ];
  const exeOptions = (ns?.executables || [])
    .filter((e: any) => e.exists && (!e.language || e.language === language))
    .map((e: any) => ({ value: e.path, label: <span className="etl-mono">{e.path} <span className="text-gray-500">({e.version})</span></span> }));

  return (
    <EtlShell
      title="Runtime Environments"
      badge={<PhaseTag status="available" phase={2} />}
      actions={canManage && <Button type="primary" icon={<i className="ti ti-plus" />} onClick={() => setEditing({})}>New runtime</Button>}
    >
      {list.error && <Alert className="mb-3" type="error" showIcon message={gqlError(list.error)} />}
      <Alert
        className="mb-3"
        type="info"
        showIcon
        message="Packages are approved per runtime"
        description="A script's requirements.txt or package.json may only list packages approved in its runtime (same pinned version). Docker images and native environments are prepared once and reused; nothing is installed while a script runs."
      />
      {ns && (
        <Alert
          className="mb-3"
          type={nativeOn ? "warning" : "info"}
          showIcon
          message={nativeOn ? "Native execution is enabled on this server" : "Native execution is disabled (default)"}
          description={nativeOn ? (
            <>
              Native runtimes run scripts directly on the CX host ({ns.platform}) with the server's operating-system account: no container isolation,
              only time limits{ns.platform === "win32" ? "" : " and a memory watchdog"}. Only interpreters and folders approved in the server configuration can be used,
              and every script version must be approved by an administrator before it runs.
              <div className="mt-1 text-xs">
                Approved interpreters: {ns.executables.map((e: any) => <Tag key={e.path} className="etl-mono">{e.path}{e.version ? ` · ${e.version}` : ""}</Tag>)}
              </div>
              {!canApprove && <div className="mt-1">You can use native runtimes in scripts, but creating or changing them needs the “ETL Native Execution (approve)” permission.</div>}
            </>
          ) : "Scripts run in Docker containers. The server administrator can allow native Python / Node.js interpreters with ETL_NATIVE_ENABLED and ETL_NATIVE_EXECUTABLES."}
        />
      )}
      <div className="etl-card p-3">
        <Table
          rowKey="id"
          loading={list.loading && !list.data}
          dataSource={runtimes}
          pagination={false}
          columns={[
            { title: "Name", dataIndex: "name", render: (v, r: Runtime) => <Space>{v}{r.isBuiltin && <Tag className="m-0">Built-in</Tag>}</Space> },
            { title: "Mode", dataIndex: "mode", render: (m, r: Runtime) => <Space size={4}><ModeTag mode={m} />{r.nativeDisabled && <Tooltip title="Native execution is disabled on the server"><Tag color="default" className="m-0">Disabled</Tag></Tooltip>}</Space> },
            { title: "Language", render: (_, r: Runtime) => `${LANGUAGE_LABEL[r.language]} ${r.version}` },
            {
              title: "Image / interpreter",
              render: (_, r: Runtime) => isNative(r.mode) ? (
                <Tooltip title={<>{r.workingDirectory && <div>Working directory: {r.workingDirectory}</div>}{r.envPath && <div>Environment: {r.envPath}</div>}{r.approvedAt && <div>Approved {fmtTime(r.approvedAt)}</div>}</>}>
                  <span className="etl-mono">{r.executablePath}</span>
                </Tooltip>
              ) : <span className="etl-mono">{r.baseImage}</span>,
            },
            {
              title: "Packages", dataIndex: "packages",
              render: (p: string[]) => (p.length ? <Tooltip title={<div className="etl-mono">{p.map((x) => <div key={x}>{x}</div>)}</div>}><span>{p.length} approved</span></Tooltip> : <span className="text-gray-400">None</span>),
            },
            { title: "Limits", render: (_, r: Runtime) => <span className="text-xs">{isNative(r.mode) && ns?.platform === "win32" ? "" : `${r.limits.memoryMb} MB · `}{isNative(r.mode) ? "" : `${r.limits.cpus} CPU · `}{r.limits.timeoutSec} s</span> },
            { title: "Status", dataIndex: "status", render: (s, r: Runtime) => (isNative(r.mode) && s === "pending" ? <Tag color="gold" className="m-0">Not prepared</Tag> : isNative(r.mode) && s === "missing_image" ? <Tag color="orange" className="m-0">Environment missing</Tag> : <RuntimeStatusTag status={s} />) },
            { title: "Built", dataIndex: "builtAt", render: (v, r: Runtime) => (v ? <Tooltip title={<span className="etl-mono">{r.builtImage || r.envPath || r.executablePath}</span>}>{fmtTime(v)}</Tooltip> : "—") },
            {
              title: "", key: "actions", align: "right" as const,
              render: (_: any, r: Runtime) => (
                <Space>
                  <Button size="small" icon={<i className="ti ti-file-text" />} onClick={() => setLogFor(r)}>Log</Button>
                  {mayChange(r) && !r.nativeDisabled && (
                    <>
                      {r.status === "ready"
                        ? <Popconfirm title={isNative(r.mode) ? "Prepare this environment again from scratch?" : "Rebuild this image from scratch?"} onConfirm={() => startBuild(r, true)}><Button size="small" icon={<i className="ti ti-refresh" />}>{isNative(r.mode) ? "Re-prepare" : "Rebuild"}</Button></Popconfirm>
                        : <Button size="small" type="primary" disabled={r.status === "building"} icon={<i className={`ti ti-${isNative(r.mode) ? "tool" : "brand-docker"}`} />} onClick={() => startBuild(r)}>{isNative(r.mode) ? "Prepare" : "Build"}</Button>}
                      <Button size="small" icon={<i className="ti ti-edit" />} disabled={r.status === "building"} onClick={() => setEditing(r)} />
                    </>
                  )}
                  {mayChange(r) && !r.isBuiltin && (
                    <Popconfirm title="Delete this runtime?" okButtonProps={{ danger: true }} onConfirm={() => del(r)}>
                      <Button size="small" danger icon={<i className="ti ti-trash" />} />
                    </Popconfirm>
                  )}
                </Space>
              ),
            },
          ]}
        />
      </div>

      <Modal
        title={editing?.id ? `Edit runtime: ${editing.name}` : "New runtime"}
        open={!!editing}
        onCancel={() => setEditing(null)}
        onOk={submit}
        okText="Save"
        confirmLoading={saving.loading}
        width={680}
        destroyOnHidden
      >
        <Form
          form={form}
          layout="vertical"
          preserve={false}
          initialValues={editing ? {
            name: editing.name, language: editing.language || "python", version: editing.version, baseImage: editing.baseImage, mode: editing.mode || "docker",
            executablePath: editing.executablePath, workingDirectory: editing.workingDirectory, projectId: editing.projectId ?? undefined,
            packages: (editing.packages || []).join("\n"), memoryMb: editing.limits?.memoryMb ?? 512,
            cpus: editing.limits?.cpus ?? 1, timeoutSec: editing.limits?.timeoutSec ?? 300,
          } : undefined}
        >
          <Form.Item name="mode" label="Execution mode" extra={!nativeOn ? "Native modes are disabled on this server." : !canApprove ? "Native modes need the “ETL Native Execution (approve)” permission." : mode === "venv" ? "A virtual environment is created once with the approved packages and reused for every run." : mode === "native" ? "Runs with the interpreter as installed on the CX host; listed packages must already be installed (Python) or are installed into the runtime's own folder (Node.js)." : undefined}>
            <Segmented options={modeOptions} disabled={!!editing?.id} />
          </Form.Item>
          <Row gutter={12}>
            <Col span={12}>
              <Form.Item name="name" label="Name" rules={[{ required: true }, { pattern: /^[a-z0-9][a-z0-9._-]{0,99}$/, message: "Lower-case letters, digits, '.', '_' or '-'" }]}>
                <Input disabled={editing?.isBuiltin} placeholder={isNative(mode) ? "aacc-python-venv" : "python-3.11-pandas"} />
              </Form.Item>
            </Col>
            <Col span={6}>
              <Form.Item name="language" label="Language" rules={[{ required: true }]}>
                <Select disabled={!!editing?.id} options={[{ value: "python", label: "Python" }, { value: "node", label: "Node.js", disabled: mode === "venv" }]} />
              </Form.Item>
            </Col>
            <Col span={6}>
              <Form.Item name="version" label="Version" rules={[{ required: !isNative(mode) }, { pattern: /^[0-9A-Za-z][0-9A-Za-z._-]*$/, message: "e.g. 3.11" }]}>
                <Input disabled={editing?.isBuiltin} placeholder={language === "node" ? "22" : "3.11"} />
              </Form.Item>
            </Col>
            {isNative(mode) ? (
              <>
                <Col span={24}>
                  <Form.Item name="executablePath" label="Approved interpreter" rules={[{ required: true, message: "Choose an interpreter" }]} extra="Only interpreters listed in ETL_NATIVE_EXECUTABLES on the server.">
                    <Select options={exeOptions} placeholder="Choose an interpreter" notFoundContent="No approved interpreter for this language" />
                  </Form.Item>
                </Col>
                <Col span={16}>
                  <Form.Item name="workingDirectory" label="Working directory for trusted scripts (optional)" extra="Must be inside a folder allowed in ETL_NATIVE_ALLOWED_DIRS. Trusted existing scripts are picked from here.">
                    <AutoComplete className="etl-mono" options={(ns?.allowedDirs || []).map((d: any) => ({ value: d.path }))} placeholder="D:\ETL\Scripts\AACC" allowClear />
                  </Form.Item>
                </Col>
                <Col span={8}>
                  <Form.Item name="projectId" label="Project (optional)" extra="Only scripts of this project can use it.">
                    <Select allowClear placeholder="All projects" options={projectOptions} />
                  </Form.Item>
                </Col>
              </>
            ) : (
              <Col span={24}>
                <Form.Item name="baseImage" label="Base image" extra="Only official python:* or node:* images are allowed. Empty = python:<version>-slim / node:<version>-alpine.">
                  <Input disabled={editing?.isBuiltin} className="etl-mono" placeholder={language === "node" ? "node:22-alpine" : "python:3.11-slim"} />
                </Form.Item>
              </Col>
            )}
            <Col span={24}>
              <Form.Item
                name="packages"
                label="Approved packages (one per line)"
                extra={language === "node" ? "npm names with an optional version, e.g. pg@8.13.1. Install scripts are disabled." : mode === "native" ? "Packages that are installed for this interpreter and that scripts may use (checked when the runtime is prepared)." : "pip requirements, e.g. pandas==2.2.3 or psycopg2-binary>=2.9. No URLs or pip options."}
              >
                <Input.TextArea rows={5} className="etl-mono" placeholder={language === "node" ? "pg@8.13.1\nmssql@11.0.1" : "pandas==2.2.3\npsycopg2-binary==2.9.10\ntenacity==9.0.0"} />
              </Form.Item>
            </Col>
            {!(isNative(mode) && ns?.platform === "win32") && <Col span={8}><Form.Item name="memoryMb" label="Default memory (MB)"><InputNumber min={64} max={4096} className="w-full" /></Form.Item></Col>}
            {!isNative(mode) && <Col span={8}><Form.Item name="cpus" label="Default CPUs"><InputNumber min={0.1} max={4} step={0.5} className="w-full" /></Form.Item></Col>}
            <Col span={8}><Form.Item name="timeoutSec" label="Default timeout (s)"><InputNumber min={5} max={3600} className="w-full" /></Form.Item></Col>
          </Row>
        </Form>
      </Modal>

      <BuildLog runtime={logFor} onClose={() => { setLogFor(null); list.refetch(); }} />
    </EtlShell>
  );
}

function BuildLog({ runtime, onClose }: { runtime: Runtime | null; onClose: () => void }) {
  const q = useQuery(ETL_RUNTIME, { variables: { id: runtime?.id ?? 0 }, skip: !runtime, fetchPolicy: "network-only" });
  const r = q.data?.etlRuntime;
  const building = r?.status === "building";
  const pre = useRef<HTMLPreElement>(null);

  useEffect(() => {
    if (building) q.startPolling(2000);
    else q.stopPolling();
    return () => q.stopPolling();
  }, [building]); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => {
    if (pre.current) pre.current.scrollTop = pre.current.scrollHeight;
  }, [r?.buildLog]);

  return (
    <Drawer width={760} open={!!runtime} onClose={onClose} title={<Space>{isNative(runtime?.mode) ? "Preparation" : "Build"} log: {runtime?.name}{r && <RuntimeStatusTag status={r.status} />}</Space>} destroyOnHidden>
      <pre ref={pre} className="etl-mono" style={{ background: "#0f172a", color: "#e2e8f0", padding: 12, borderRadius: 8, height: "calc(100vh - 140px)", overflow: "auto", whiteSpace: "pre-wrap", margin: 0 }}>
        {q.loading && !r ? "Loading…" : r?.buildLog || "Nothing yet."}
      </pre>
    </Drawer>
  );
}
