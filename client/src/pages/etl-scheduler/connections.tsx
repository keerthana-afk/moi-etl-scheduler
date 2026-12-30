import { useState } from "react";
import { useMutation, useQuery } from "@apollo/client";
import { Alert, Button, Checkbox, Col, Form, Input, InputNumber, Modal, Popconfirm, Row, Select, Space, Table, Tooltip, message } from "antd";
import {
  ETL_CONNECTION_ENGINES, ETL_CONNECTIONS, ETL_DELETE_CONNECTION, ETL_PROJECTS, ETL_SAVE_CONNECTION, ETL_TEST_CONNECTION,
} from "../../core/data/queries/etl";
import EtlShell, { PhaseTag, gqlError, useEtlCanManage } from "./etl-shell";
import { ConnTestTag, ENGINE_LABEL, fmtTime } from "./common";

type Conn = {
  id: number; projectId: number | null; name: string; engine: string; host?: string; port?: number; database?: string;
  username?: string; hasPassword: boolean; hasUri: boolean; options: Record<string, any>; description?: string;
  lastTestStatus?: string; lastTestMessage?: string; lastTestAt?: string;
};

// Database connections. Passwords and URLs are write-only: the server stores them encrypted and
// only says whether one is saved. Leaving the password empty when editing keeps the saved one.
export default function EtlConnections() {
  const canManage = useEtlCanManage();
  const [projectId, setProjectId] = useState<number | undefined>();
  const list = useQuery(ETL_CONNECTIONS, { variables: { projectId: projectId ?? null }, fetchPolicy: "network-only" });
  const engines = useQuery(ETL_CONNECTION_ENGINES);
  const projects = useQuery(ETL_PROJECTS, { fetchPolicy: "network-only" });
  const [save, saving] = useMutation(ETL_SAVE_CONNECTION);
  const [remove] = useMutation(ETL_DELETE_CONNECTION);
  const [test] = useMutation(ETL_TEST_CONNECTION);
  const [editing, setEditing] = useState<Partial<Conn> | null>(null);
  const [testing, setTesting] = useState<number | "form" | null>(null);
  const [formTest, setFormTest] = useState<{ ok: boolean; message: string; latencyMs: number } | null>(null);
  const [form] = Form.useForm();
  const engine: string = Form.useWatch("engine", form);

  const engineList: { engine: string; label: string; defaultPort: number }[] = engines.data?.etlConnectionEngines || [];
  const projectOptions = (projects.data?.etlProjects || []).map((p: any) => ({ value: p.id, label: p.name }));
  const projectName = (id: number | null) => projectOptions.find((p: any) => p.value === id)?.label;
  const urlEngine = engine === "mongodb" || engine === "opensearch";

  const startEdit = (c: Partial<Conn>) => {
    setEditing(c);
    setFormTest(null);
  };
  const initialValues = editing && {
    name: editing.name, projectId: editing.projectId ?? projectId ?? null, engine: editing.engine || "postgres",
    host: editing.host ?? (editing.id ? "" : "localhost"), port: editing.port ?? 5432, database: editing.database,
    username: editing.username, description: editing.description, password: "", clearPassword: false, uri: "", clearUri: false,
    options: editing.options || {},
  };

  const changeEngine = (e: string) => {
    const def = engineList.find((x) => x.engine === e)?.defaultPort;
    if (def) form.setFieldsValue({ port: def, options: {} });
  };

  const formInput = (values: any) => ({ ...values, id: editing?.id, projectId: values.projectId ?? null });

  const submit = async () => {
    const values = await form.validateFields();
    try {
      await save({ variables: { input: formInput(values) } });
      message.success(editing?.id ? "Connection updated" : "Connection created");
      setEditing(null);
      list.refetch();
    } catch (e) {
      message.error(gqlError(e));
    }
  };

  const testForm = async () => {
    const values = await form.validateFields();
    setTesting("form");
    setFormTest(null);
    try {
      const { data } = await test({ variables: { id: editing?.id ?? null, draft: formInput(values) } });
      setFormTest(data.etlTestConnection);
    } catch (e) {
      setFormTest({ ok: false, message: gqlError(e), latencyMs: 0 });
    } finally {
      setTesting(null);
    }
  };

  const testSaved = async (c: Conn) => {
    setTesting(c.id);
    try {
      const { data } = await test({ variables: { id: c.id } });
      const r = data.etlTestConnection;
      r.ok ? message.success(`${c.name}: ${r.message} (${r.latencyMs} ms)`) : message.error(`${c.name}: ${r.message}`);
      list.refetch();
    } catch (e) {
      message.error(gqlError(e));
    } finally {
      setTesting(null);
    }
  };

  const del = async (c: Conn) => {
    try {
      await remove({ variables: { id: c.id } });
      message.success("Connection deleted");
      list.refetch();
    } catch (e) {
      message.error(gqlError(e));
    }
  };

  return (
    <EtlShell
      title="Database Connections"
      badge={<PhaseTag status="available" phase={2} />}
      actions={
        <>
          <Select allowClear placeholder="All projects" style={{ width: 200 }} value={projectId} onChange={setProjectId} options={projectOptions} />
          {canManage && <Button type="primary" icon={<i className="ti ti-plus" />} onClick={() => startEdit({})}>New connection</Button>}
        </>
      }
    >
      {list.error && <Alert className="mb-3" type="error" showIcon message={gqlError(list.error)} />}
      <div className="etl-card p-3">
        <Table
          rowKey="id"
          size="middle"
          loading={list.loading}
          dataSource={list.data?.etlConnections || []}
          pagination={{ pageSize: 20, hideOnSinglePage: true }}
          locale={{ emptyText: "No connections yet" }}
          columns={[
            { title: "Name", dataIndex: "name", render: (v, r: Conn) => <><div className="font-medium">{v}</div>{r.description && <div className="text-gray-500 text-xs">{r.description}</div>}</> },
            { title: "Engine", dataIndex: "engine", render: (v) => ENGINE_LABEL[v] || v },
            { title: "Server", render: (_, r: Conn) => <span className="etl-mono">{r.host ? `${r.host}:${r.port}` : r.hasUri ? "connection URL" : "—"}{r.database ? ` / ${r.database}` : ""}</span> },
            { title: "User", dataIndex: "username", render: (v) => v || "—" },
            { title: "Password", render: (_, r: Conn) => (r.hasPassword ? <Tooltip title="Stored encrypted; never shown"><i className="ti ti-lock" /> saved</Tooltip> : "—") },
            { title: "Project", dataIndex: "projectId", render: (v) => projectName(v) || "—" },
            { title: "Last test", render: (_, r: Conn) => <ConnTestTag status={r.lastTestStatus} message={r.lastTestMessage} at={r.lastTestAt} /> },
            ...(canManage ? [{
              title: "", key: "actions", align: "right" as const,
              render: (_: any, r: Conn) => (
                <Space>
                  <Button size="small" loading={testing === r.id} icon={<i className="ti ti-plug-connected" />} onClick={() => testSaved(r)}>Test</Button>
                  <Button size="small" icon={<i className="ti ti-edit" />} onClick={() => startEdit(r)} />
                  <Popconfirm title="Delete this connection?" description="Scripts that use it must be changed first." okButtonProps={{ danger: true }} onConfirm={() => del(r)}>
                    <Button size="small" danger icon={<i className="ti ti-trash" />} />
                  </Popconfirm>
                </Space>
              ),
            }] : []),
          ]}
        />
      </div>

      <Modal
        title={editing?.id ? `Edit connection: ${editing.name}` : "New connection"}
        open={!!editing}
        onCancel={() => setEditing(null)}
        width={680}
        destroyOnHidden
        footer={[
          <Button key="test" loading={testing === "form"} icon={<i className="ti ti-plug-connected" />} onClick={testForm}>Test connection</Button>,
          <Button key="cancel" onClick={() => setEditing(null)}>Cancel</Button>,
          <Button key="save" type="primary" loading={saving.loading} onClick={submit}>Save</Button>,
        ]}
      >
        <Form form={form} layout="vertical" preserve={false} autoComplete="off" initialValues={initialValues || undefined}>
          <Row gutter={12}>
            <Col span={12}>
              <Form.Item name="name" label="Name" rules={[{ required: true, whitespace: true, message: "Enter a name" }, { max: 150 }]}>
                <Input placeholder="e.g. billing-postgres" />
              </Form.Item>
            </Col>
            <Col span={12}>
              <Form.Item name="engine" label="Database" rules={[{ required: true }]}>
                <Select disabled={!!editing?.id} onChange={changeEngine} options={engineList.map((e) => ({ value: e.engine, label: e.label }))} />
              </Form.Item>
            </Col>
            <Col span={16}>
              <Form.Item name="host" label="Host" extra="Use localhost for a database on this server; scripts reach it as host.docker.internal.">
                <Input placeholder="db.example.local" />
              </Form.Item>
            </Col>
            <Col span={8}>
              <Form.Item name="port" label="Port"><InputNumber min={1} max={65535} className="w-full" /></Form.Item>
            </Col>
            <Col span={12}>
              <Form.Item name="database" label={engine === "opensearch" ? "Index (optional)" : "Database"}><Input /></Form.Item>
            </Col>
            <Col span={12}>
              <Form.Item name="username" label="User name"><Input autoComplete="off" /></Form.Item>
            </Col>
            <Col span={12}>
              <Form.Item
                name="password"
                label="Password"
                extra={editing?.hasPassword ? "A password is saved. Leave empty to keep it." : "Stored encrypted; it is never shown again."}
              >
                <Input.Password autoComplete="new-password" placeholder={editing?.hasPassword ? "•••••••• (saved)" : ""} />
              </Form.Item>
              {editing?.hasPassword && (
                <Form.Item name="clearPassword" valuePropName="checked" className="-mt-3"><Checkbox>Remove the saved password</Checkbox></Form.Item>
              )}
            </Col>
            <Col span={12}>
              <Form.Item name="projectId" label="Project"><Select allowClear placeholder="No project" options={projectOptions} /></Form.Item>
            </Col>
            {urlEngine && (
              <Col span={24}>
                <Form.Item name="uri" label="Connection URL (optional, replaces host and port)" extra={editing?.hasUri ? "A URL is saved. Leave empty to keep it." : "Stored encrypted, like the password."}>
                  <Input.Password autoComplete="off" placeholder={engine === "mongodb" ? "mongodb+srv://…" : "https://search.example:9200"} />
                </Form.Item>
                {editing?.hasUri && <Form.Item name="clearUri" valuePropName="checked" className="-mt-3"><Checkbox>Remove the saved URL</Checkbox></Form.Item>}
              </Col>
            )}
            <Col span={24}>
              <Space wrap size="large" className="mb-3">
                {(engine === "postgres" || engine === "mysql" || engine === "opensearch") && (
                  <Form.Item name={["options", "ssl"]} valuePropName="checked" noStyle><Checkbox>Use SSL / TLS</Checkbox></Form.Item>
                )}
                {engine === "mssql" && (
                  <>
                    <Form.Item name={["options", "encrypt"]} valuePropName="checked" noStyle><Checkbox>Encrypt</Checkbox></Form.Item>
                    <Form.Item name={["options", "trustServerCertificate"]} valuePropName="checked" noStyle initialValue={true}><Checkbox>Trust server certificate</Checkbox></Form.Item>
                  </>
                )}
                {(engine === "postgres" || engine === "mysql" || engine === "opensearch") && (
                  <Tooltip title="Off only for self-signed certificates in test environments">
                    <span>
                      <Form.Item name={["options", "rejectUnauthorized"]} valuePropName="checked" noStyle initialValue={true}><Checkbox>Verify the certificate</Checkbox></Form.Item>
                    </span>
                  </Tooltip>
                )}
              </Space>
              {engine === "mongodb" && (
                <Form.Item name={["options", "authSource"]} label="Authentication database"><Input placeholder="admin" style={{ maxWidth: 240 }} /></Form.Item>
              )}
            </Col>
            <Col span={24}>
              <Form.Item name="description" label="Description" rules={[{ max: 1000 }]}><Input.TextArea rows={2} /></Form.Item>
            </Col>
          </Row>
        </Form>
        {formTest && (
          <Alert
            type={formTest.ok ? "success" : "error"}
            showIcon
            message={formTest.ok ? `Connected in ${formTest.latencyMs} ms` : "Connection failed"}
            description={formTest.message}
          />
        )}
        {editing?.lastTestAt && !formTest && <div className="text-gray-500 text-xs">Last tested {fmtTime(editing.lastTestAt)}</div>}
      </Modal>
    </EtlShell>
  );
}
