import { useMemo, useState } from "react";
import { useMutation, useQuery } from "@apollo/client";
import { Alert, Button, Empty, Form, Input, Modal, Popconfirm, Select, Spin, Table, Tag, message } from "antd";
import { FolderOutlined } from "@ant-design/icons";
import { Link } from "react-router-dom";
import "../dashboard-reports/reports.css";
import { FOLDER_COLORS, getFolderColorHex, truncateDescription } from "../dashboard-reports/folder-form";
import { all_routes } from "../../feature-module/router/all_routes";
import { ETL_CONNECTIONS, ETL_DELETE_PROJECT, ETL_PROJECTS, ETL_ROLES, ETL_SAVE_PROJECT, ETL_SCRIPTS } from "../../core/data/queries/etl";
import EtlShell, { PhaseTag, gqlError, useEtlCanManage } from "./etl-shell";
import { ConnTestTag, ENGINE_LABEL, LANGUAGE_LABEL, fmtTime } from "./common";

type Project = { id: number; name: string; description?: string; color?: string; accessRoleIds?: number[]; scriptCount: number; connectionCount: number; jobCount?: number };

// Projects are folders (same cards as Historical Report) that group scripts and connections.
export default function EtlProjects() {
  const canManage = useEtlCanManage();
  const { data, loading, error, refetch } = useQuery(ETL_PROJECTS, { fetchPolicy: "network-only" });
  const [save, saving] = useMutation(ETL_SAVE_PROJECT);
  const roles = useQuery(ETL_ROLES, { skip: !canManage, fetchPolicy: "cache-and-network" });
  const [remove] = useMutation(ETL_DELETE_PROJECT);
  const [editing, setEditing] = useState<Partial<Project> | null>(null);
  const [open, setOpen] = useState<Project | null>(null);
  const [search, setSearch] = useState("");
  const [form] = Form.useForm();

  const projects: Project[] = data?.etlProjects || [];
  const shown = useMemo(
    () => projects.filter((p) => !search || `${p.name} ${p.description || ""}`.toLowerCase().includes(search.toLowerCase())),
    [projects, search],
  );

  const startEdit = (p: Partial<Project>) => {
    setEditing(p);
  };

  const submit = async () => {
    const values = await form.validateFields();
    try {
      const { data: d } = await save({ variables: { input: { id: editing?.id, ...values } } });
      message.success(editing?.id ? "Project updated" : "Project created");
      setEditing(null);
      await refetch();
      if (open && d?.etlSaveProject?.id === open.id) setOpen({ ...open, ...d.etlSaveProject });
    } catch (e) {
      message.error(gqlError(e));
    }
  };

  const del = async (p: Project) => {
    try {
      await remove({ variables: { id: p.id } });
      message.success("Project deleted");
      if (open?.id === p.id) setOpen(null);
      refetch();
    } catch (e) {
      message.error(gqlError(e));
    }
  };

  const projectActions = (p: Project) =>
    canManage && (
      <>
        <Button icon={<i className="ti ti-edit" />} onClick={() => startEdit(p)}>Edit</Button>
        <Popconfirm
          title="Delete this project?"
          description="Only empty projects can be deleted."
          okButtonProps={{ danger: true }}
          onConfirm={() => del(p)}
        >
          <Button danger icon={<i className="ti ti-trash" />}>Delete</Button>
        </Popconfirm>
      </>
    );

  return (
    <EtlShell
      title={open ? open.name : "Projects"}
      breadcrumb={open ? ["ETL Scheduler", "Projects", open.name] : undefined}
      badge={<PhaseTag status="available" phase={2} />}
      actions={
        open ? (
          <>
            <Button icon={<i className="ti ti-arrow-left" />} onClick={() => setOpen(null)}>All projects</Button>
            {projectActions(open)}
          </>
        ) : (
          <>
            <Input.Search allowClear placeholder="Search projects" style={{ width: 220 }} onChange={(e) => setSearch(e.target.value)} />
            {canManage && <Button type="primary" icon={<i className="ti ti-folder-plus" />} onClick={() => startEdit({})}>New project</Button>}
          </>
        )
      }
    >
      {error && <Alert className="mb-3" type="error" showIcon message={gqlError(error)} />}
      {open ? (
        <ProjectDetail project={open} />
      ) : loading && !data ? (
        <div className="flex justify-center py-5"><Spin /></div>
      ) : (
        <div className="etl-card" style={{ padding: 16 }}>
          {shown.length === 0 ? (
            <Empty description={projects.length ? "No project matches the search" : "No projects yet. Create one to group scripts and connections."} />
          ) : (
            <div className="reports-cards-grid">
              {shown.map((p) => {
                const color = getFolderColorHex(p.color);
                return (
                  <div key={p.id} className="folder-grid-card" onClick={() => setOpen(p)}>
                    <div>
                      <div className="folder-card-top">
                        <div className="folder-card-icon-box" style={{ backgroundColor: `${color}15`, borderColor: `${color}30` }}>
                          <FolderOutlined style={{ color }} />
                        </div>
                        <Tag color="blue" className="rounded-pill px-2.5 py-0 fw-semibold fs-11 text-uppercase">ETL</Tag>
                      </div>
                      <div className="folder-card-body">
                        <h4 className="folder-card-title">{p.name}</h4>
                        {p.description && <p className="folder-card-desc">{truncateDescription(p.description)}</p>}
                        <div className="folder-card-count-text">
                          Scripts: {p.scriptCount} · Connections: {p.connectionCount} · Jobs: {p.jobCount ?? 0}{p.accessRoleIds?.length ? <Tag className="ms-2" color="gold"><i className="ti ti-lock me-1" />{p.accessRoleIds.length} role{p.accessRoleIds.length > 1 ? "s" : ""}</Tag> : null}
                        </div>
                      </div>
                    </div>
                    <div className="folder-card-footer">
                      <span className="folder-card-btn"><span>Open Project</span></span>
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </div>
      )}

      <Modal
        title={editing?.id ? "Edit project" : "New project"}
        open={!!editing}
        onCancel={() => setEditing(null)}
        onOk={submit}
        okText="Save"
        confirmLoading={saving.loading}
        destroyOnHidden
      >
        <Form form={form} layout="vertical" preserve={false} initialValues={{ name: editing?.name || "", description: editing?.description || "", color: editing?.color || "blue", accessRoleIds: editing?.accessRoleIds || [] }}>
          <Form.Item name="name" label="Name" rules={[{ required: true, whitespace: true, message: "Enter a project name" }, { max: 150 }]}>
            <Input placeholder="e.g. AACC" autoFocus />
          </Form.Item>
          <Form.Item name="description" label="Description" rules={[{ max: 1000 }]}>
            <Input.TextArea rows={3} placeholder="What this project loads and where" />
          </Form.Item>
          <Form.Item name="color" label="Folder colour">
            <Select
              options={FOLDER_COLORS.map((c) => ({
                value: c.value,
                label: <span className="flex items-center gap-2"><span style={{ width: 12, height: 12, borderRadius: 3, background: c.hex, display: "inline-block" }} />{c.name}</span>,
              }))}
            />
          </Form.Item>
          <Form.Item
            name="accessRoleIds"
            label="Access (roles)"
            tooltip="Roles that can see this project's scripts, connections, jobs, schedules and execution logs. Empty = every role with ETL permissions. Super-admin roles always have access."
          >
            <Select
              mode="multiple"
              allowClear
              placeholder="All ETL users"
              optionFilterProp="label"
              loading={roles.loading}
              options={(roles.data?.etlRoles || []).filter((r: any) => !r.superAdmin).map((r: any) => ({ value: r.id, label: r.name }))}
            />
          </Form.Item>
        </Form>
      </Modal>
    </EtlShell>
  );
}

function ProjectDetail({ project }: { project: Project }) {
  const scripts = useQuery(ETL_SCRIPTS, { variables: { projectId: project.id }, fetchPolicy: "network-only" });
  const conns = useQuery(ETL_CONNECTIONS, { variables: { projectId: project.id }, fetchPolicy: "network-only" });
  return (
    <>
      {project.description && <p className="text-gray-600 mb-3">{project.description}</p>}
      <div className="etl-card p-3 mb-3">
        <div className="flex justify-between items-center mb-2">
          <h3 className="etl-section-title m-0">Scripts</h3>
          <Link to={`${all_routes.etlWorkspace}?project=${project.id}`}>Open in Script Workspace</Link>
        </div>
        <Table
          size="small"
          rowKey="id"
          loading={scripts.loading}
          dataSource={scripts.data?.etlScripts || []}
          pagination={false}
          locale={{ emptyText: "No scripts in this project" }}
          columns={[
            { title: "Name", dataIndex: "name", render: (v, r: any) => <Link to={`${all_routes.etlWorkspace}?script=${r.id}`}>{v}</Link> },
            { title: "Language", dataIndex: "language", render: (v) => LANGUAGE_LABEL[v] || v },
            { title: "Latest version", dataIndex: "currentVersion", render: (v) => (v ? `v${v}` : "—") },
            { title: "Published", dataIndex: "publishedVersion", render: (v) => (v ? <Tag color="green" className="m-0">v{v}</Tag> : "—") },
            { title: "Updated", dataIndex: "updatedAt", render: fmtTime },
          ]}
        />
      </div>
      <div className="etl-card p-3">
        <div className="flex justify-between items-center mb-2">
          <h3 className="etl-section-title m-0">Connections</h3>
          <Link to={all_routes.etlConnections}>Manage connections</Link>
        </div>
        <Table
          size="small"
          rowKey="id"
          loading={conns.loading}
          dataSource={conns.data?.etlConnections || []}
          pagination={false}
          locale={{ emptyText: "No connections in this project" }}
          columns={[
            { title: "Name", dataIndex: "name" },
            { title: "Engine", dataIndex: "engine", render: (v) => ENGINE_LABEL[v] || v },
            { title: "Host", render: (_, r: any) => <span className="etl-mono">{r.host ? `${r.host}:${r.port}` : "URL"}</span> },
            { title: "Last test", render: (_, r: any) => <ConnTestTag status={r.lastTestStatus} message={r.lastTestMessage} at={r.lastTestAt} /> },
          ]}
        />
      </div>
    </>
  );
}
