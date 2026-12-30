import { useState } from "react";
import { useMutation, useQuery } from "@apollo/client/react";
import { Alert, Button, Collapse, Form, Input, InputNumber, Modal, Popconfirm, Select, Space, Table, Tag, Typography, message } from "antd";
import { ETL_AGENTS, ETL_CAN_MANAGE_AGENTS, ETL_MANAGE_AGENT, ETL_PROJECTS } from "../../core/data/queries/etl";
import { fmtTime } from "./common";
import EtlShell, { gqlError, useEtlCanManage } from "./etl-shell";

export default function EtlAgents() {
  const canManageEtl = useEtlCanManage();
  const agents = useQuery(ETL_AGENTS, { pollInterval: 10000, fetchPolicy: "network-only" });
  const permissions = useQuery(ETL_CAN_MANAGE_AGENTS, { skip: !canManageEtl });
  const projects = useQuery(ETL_PROJECTS);
  const [manage, mutation] = useMutation(ETL_MANAGE_AGENT, { fetchPolicy: "no-cache" });
  const [editing, edit] = useState<any>(null);
  const [secret, setSecret] = useState("");
  const canManage = !!permissions.data?.etlCanManageAgents;
  const projectOptions = (projects.data?.etlProjects || []).map((p: any) => ({ label: p.name, value: p.id }));

  const update = async (input: any) => {
    try {
      const { data } = await manage({ variables: { input } });
      if (data.etlManageAgent.token) setSecret(data.etlManageAgent.token);
      mutation.reset();
      edit(null);
      await agents.refetch();
    } catch (error) { message.error(gqlError(error)); }
  };

  return <EtlShell title="Execution Agents" fluidOnMobile actions={canManage && <Button type="primary" onClick={() => edit({ concurrency: 1 })}>Register agent</Button>}>
    {agents.error && <Alert type="error" message={gqlError(agents.error)} />}
    <Typography.Paragraph>
      Jobs run locally on CX by default. Use an optional execution agent when a job needs to run on a remote client server with access to its databases, runtimes or approved folders.
    </Typography.Paragraph>
    <Collapse className="mb-3" items={[{ key: "setup", label: "Set up an agent on a remote server", children: <ol className="mb-0 list-decimal space-y-2 ps-4">
      <li>Ask a CX super administrator to register the agent for the job’s project and set its maximum concurrency.</li>
      <li>On the remote server, install Node.js 22 and the CX server package. Configure <code>agent.json</code> with <code>url</code> pointing to the CX <code>/etl-agents/v1</code> endpoint, a local <code>stateDirectory</code> and the approved runtimes or folders. See <code>ETL_AGENT_OPERATIONS.md</code> for an example.</li>
      <li>Store the one-time registration credential as <code>ETL_AGENT_TOKEN</code> in the agent service environment. Use HTTPS when connecting to CX across a network.</li>
      <li>From the server package folder, run <code>npm run etl:agent -- /path/to/agent.json</code>. Confirm that the agent is online and reports the required runtimes.</li>
      <li>In ETL Jobs, select the registered agent as the job’s execution location.</li>
    </ol> }]} />
    <div className="etl-card p-2">
      <Table rowKey="id" dataSource={agents.data?.etlAgents || []} loading={agents.loading && !agents.data} scroll={{ x: 1100 }}
        pagination={{ hideOnSinglePage: true }} locale={{ emptyText: "No agents registered for your projects" }}
        columns={[
          { title: "Agent", dataIndex: "name", render: (name, row) => <>{name} <Typography.Text type="secondary">#{row.id}</Typography.Text></> },
          { title: "Project", dataIndex: "projectId", render: (id) => projectOptions.find((p: any) => p.value === id)?.label || id },
          { title: "Hostname", dataIndex: "hostname", render: (value) => value || "Not reported" },
          { title: "Status", dataIndex: "status", render: (status) => <Tag color={status === "online" ? "green" : status === "revoked" ? "red" : undefined}>{status}</Tag> },
          { title: "Last heartbeat", dataIndex: "lastConnectedAt", render: (value) => value ? fmtTime(value) : "Never" },
          { title: "Concurrency", dataIndex: "concurrency" },
          { title: "Active executions", dataIndex: "activeExecutions", render: (value) => value ?? 0 },
          { title: "Available runtimes", dataIndex: "capabilities", render: (caps) => caps ? <Space wrap size={4}>
            {[...(caps.runtimes || []), ...(caps.docker ? ["Docker"] : []), ...(caps.sql ? ["SQL"] : [])]
              .filter(Boolean).map((value, index) => <Tag key={index}>{value}</Tag>)}
          </Space> : "Not reported" },
          ...(canManage ? [{ title: "Actions", key: "actions", render: (_: any, row: any) => <Space wrap>
            <Button size="small" onClick={() => edit(row)}>Concurrency</Button>
            <Popconfirm title="Replace this agent's credential?" onConfirm={() => update({ action: "rotate", id: row.id })}><Button size="small">Rotate token</Button></Popconfirm>
            <Popconfirm title="Revoke this agent's access?" onConfirm={() => update({ action: "revoke", id: row.id })}>
              <Button size="small" danger disabled={row.status === "revoked"}>Revoke</Button>
            </Popconfirm>
          </Space> }] : []),
        ]} />
    </div>
    {editing && <Modal open title={editing.id ? "Agent concurrency" : "Register execution agent"} footer={null} onCancel={() => edit(null)}>
      <Form layout="vertical" initialValues={editing} onFinish={(values) => update({ ...values, id: editing.id, action: editing.id ? "configure" : "create" })}>
        {!editing.id && <>
          <Form.Item name="name" label="Agent name" rules={[{ required: true, max: 150 }]}><Input autoFocus /></Form.Item>
          <Form.Item name="projectId" label="Project" rules={[{ required: true }]}><Select options={projectOptions} /></Form.Item>
        </>}
        <Form.Item name="concurrency" label="Maximum concurrent executions" rules={[{ required: true }]}><InputNumber min={1} max={16} precision={0} /></Form.Item>
        <Button type="primary" htmlType="submit" loading={mutation.loading}>{editing.id ? "Save" : "Register"}</Button>
      </Form>
    </Modal>}
    <Modal open={!!secret} title="Agent credential" okText="Done" onOk={() => setSecret("")} onCancel={() => setSecret("")} cancelButtonProps={{ style: { display: "none" } }}>
      <Typography.Paragraph>Save this token in the agent service configuration. CX shows it once.</Typography.Paragraph>
      <Typography.Text code copyable>{secret}</Typography.Text>
    </Modal>
  </EtlShell>;
}
