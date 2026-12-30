import { useState } from "react";
import { useMutation, useQuery } from "@apollo/client";
import { Alert, Button, Form, Input, Modal, Select, Table, Tag, message } from "antd";
import { Link } from "react-router-dom";
import { ETL_PROJECTS } from "../../core/data/queries/etl";
import { SAVE_STORAGE, STORAGE_LOCATIONS } from "../../core/data/queries/etl-files";
import { all_routes } from "../../feature-module/router/all_routes";
import EtlShell, { gqlError, useEtlCanManage } from "./etl-shell";

export default function EtlStorage() {
  const locations = useQuery(STORAGE_LOCATIONS, { fetchPolicy: "network-only" });
  const projects = useQuery(ETL_PROJECTS);
  const canManage = useEtlCanManage();
  const admin = canManage && locations.data?.etlStorageLocations?.administrator;
  const [draft, setDraft] = useState<any>(null);
  const [form] = Form.useForm();
  const [save, saving] = useMutation(SAVE_STORAGE);
  const mode = Form.useWatch("mode", form);
  const rows = locations.data?.etlStorageLocations?.locations || [];
  const projectOptions = (projects.data?.etlProjects || []).map((p: any) => ({ label: p.name, value: p.id }));

  const edit = (location?: any) => {
    form.resetFields();
    const values = location ? { ...location, ...location.config } : { mode: "local", region: "us-east-1" };
    setDraft(values);
    form.setFieldsValue(values);
  };

  const submit = async (input: any) => {
    try {
      await save({ variables: { input: { ...draft, ...input } } });
      setDraft(null);
      await locations.refetch();
      message.success("Storage location saved");
    } catch (e) { message.error(gqlError(e)); }
  };

  return (
    <EtlShell title="Object Storage" actions={admin && <Button type="primary" onClick={() => edit()}>New location</Button>}>
      {locations.error && <Alert type="error" className="mb-3" message={gqlError(locations.error)} />}
      <div className="etl-card p-2">
        <Table rowKey="id" loading={locations.loading} dataSource={rows} columns={[
          { title: "Location", dataIndex: "name" },
          { title: "Project", dataIndex: "projectId", render: (id) => projectOptions.find((p: any) => p.value === id)?.label || id },
          { title: "Storage", dataIndex: "mode", render: (value) => <Tag color={value === "local" ? "blue" : "purple"}>{value === "local" ? "Local folder" : "S3-compatible"}</Tag> },
          { title: "Actions", render: (_, row: any) => <>
            <Link className="me-3" to={all_routes.etlFiles + "?location=" + row.id}>Browse files</Link>
            {admin && <Button size="small" onClick={() => edit(row)}>Edit</Button>}
          </> },
        ]} />
      </div>
      <Modal title={draft?.id ? "Edit storage location" : "New storage location"} open={!!draft} onCancel={() => setDraft(null)}
        onOk={() => form.submit()} confirmLoading={saving.loading} forceRender>
        <Form form={form} layout="vertical" onFinish={submit}>
          <Form.Item name="name" label="Name" rules={[{ required: true }]}><Input maxLength={150} /></Form.Item>
          <Form.Item name="projectId" label="Project" rules={[{ required: true }]}><Select options={projectOptions} disabled={!!draft?.id} /></Form.Item>
          <Form.Item name="mode" label="Storage type" rules={[{ required: true }]}><Select disabled={!!draft?.id} options={[
            { label: "Local folder", value: "local" }, { label: "S3-compatible (SeaweedFS)", value: "s3" },
          ]} /></Form.Item>
          {mode === "local" ? <Form.Item name="directory" label="Approved server directory" rules={[{ required: true }]}
            extra={(locations.data?.etlStorageLocations?.approvedRoots || []).join(" · ") || "Configure ETL_LOCAL_STORAGE_ROOTS on the server."}>
            <Input disabled={!!draft?.id} />
          </Form.Item> : <>
            <Form.Item name="endpoint" label="S3 endpoint" rules={[{ required: true }]}><Input disabled={!!draft?.id} /></Form.Item>
            <Form.Item name="bucket" label="Existing bucket" rules={[{ required: true }]}><Input disabled={!!draft?.id} /></Form.Item>
            <Form.Item name="prefix" label="Project prefix"><Input disabled={!!draft?.id} /></Form.Item>
            <Form.Item name="region" label="Region"><Input disabled={!!draft?.id} /></Form.Item>
            <Form.Item name="accessKeyId" label="Access key" rules={[{ required: !draft?.id }]}><Input autoComplete="off" /></Form.Item>
            <Form.Item name="secretAccessKey" label="Secret key" rules={[{ required: !draft?.id }]}><Input.Password autoComplete="new-password" /></Form.Item>
          </>}
        </Form>
      </Modal>
    </EtlShell>
  );
}
