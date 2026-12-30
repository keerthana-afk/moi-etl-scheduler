import { useState } from "react";
import { useLazyQuery, useMutation, useQuery } from "@apollo/client";
import { Alert, Button, Checkbox, Form, Input, Modal, Select, Space, Table, Tabs } from "antd";
import { ETL_CONNECTIONS } from "../../core/data/queries/etl";
import { FILE_PREVIEW, IMPORT_TABLES, REVIEW_IMPORT, RUN_IMPORT } from "../../core/data/queries/etl-files";
import { gqlError } from "./etl-shell";

type Location = { id: number; projectId: number };
const typeOptions = ["text", "integer", "decimal", "boolean", "date", "datetime"].map((value) => ({ value, label: value }));

export function FileReadFields({ trigger = false }: { trigger?: boolean }) {
  return <>
    <Space wrap align="start">
      <Form.Item name={["options", "encoding"]} label="CSV encoding" initialValue="utf8">
        <Select style={{ width: 140 }} options={["utf8", "utf16le", "windows1252", "latin1"].map((value) => ({ value }))} />
      </Form.Item>
      <Form.Item name={["options", "delimiter"]} label="Delimiter" initialValue=",">
        <Select style={{ width: 135 }} options={[{ value: ",", label: "Comma" }, { value: ";", label: "Semicolon" }, { value: "\t", label: "Tab" }, { value: "|", label: "Pipe" }]} />
      </Form.Item>
      <Form.Item name={["options", "header"]} label="Header row" valuePropName="checked" initialValue={true}><Checkbox /></Form.Item>
    </Space>
    <Space wrap align="start">
      <Form.Item name={["options", "sheet"]} label="Excel sheet"><Input placeholder="First sheet" /></Form.Item>
      <Form.Item name={["options", "entry"]} label="ZIP entry"><Input placeholder="Relative path in archive" /></Form.Item>
    </Space>
    <Form.Item name={trigger ? "requiredColumns" : ["options", "requiredColumns"]} label="Required columns">
      <Select mode="tags" placeholder="Type a column name and press Enter" />
    </Form.Item>
  </>;
}

export default function FilePreview({ location, fileKey, canManage, administrator, onClose }: {
  location: Location; fileKey: string; canManage: boolean; administrator: boolean; onClose: () => void;
}) {
  const [form] = Form.useForm();
  const [previewFile, result] = useLazyQuery(FILE_PREVIEW, { fetchPolicy: "network-only" });
  const [preview, setPreview] = useState<any>(null);
  const [options, setOptions] = useState({});
  const refresh = async (values: any) => {
    setPreview(null);
    const response = await previewFile({ variables: { locationId: location.id, key: fileKey, options: values.options } });
    if (response.data?.etlFilePreview) {
      setOptions(values.options);
      setPreview(response.data.etlFilePreview);
    }
  };
  return <Modal title={fileKey} width={1000} open onCancel={onClose} footer={<Button onClick={onClose}>Close</Button>}>
    <Tabs items={[
      { key: "preview", label: "Preview", children: <>
        <Form layout="vertical" form={form} onValuesChange={() => setPreview(null)} onFinish={refresh}>
          <FileReadFields />
          <Button type="primary" htmlType="submit" loading={result.loading}>Preview records</Button>
        </Form>
        {result.error && <Alert className="mt-3" type="error" message={gqlError(result.error)} />}
        {preview?.sheets?.length > 0 && <div className="mt-3">
          <Select aria-label="Excel sheet" placeholder="Select sheet" style={{ minWidth: 180 }} options={preview.sheets.map((value: string) => ({ value }))}
            onChange={(value) => { form.setFieldValue(["options", "sheet"], value); form.submit(); }} />
        </div>}
        {preview && <Table className="mt-3" size="small" scroll={{ x: "max-content" }}
          rowKey="position" pagination={{ pageSize: 10 }}
          columns={preview.fields.map((title: string, index: number) => ({ title, key: index, render: (_: unknown, record: any) => String(record.row[index] ?? "") }))}
          dataSource={preview.rows.map((row: unknown[], position: number) => ({ row, position }))} />}
      </> },
      ...(canManage ? [{
        key: "import", label: "Import to database", disabled: !preview,
        children: preview && <ImportForm key={JSON.stringify(options)} location={location} fileKey={fileKey} fields={preview.fields} options={options} administrator={administrator} />,
      }] : []),
    ]} />
  </Modal>;
}

function ImportForm({ location, fileKey, fields, options, administrator }: {
  location: Location; fileKey: string; fields: string[]; options: object; administrator: boolean;
}) {
  const [form] = Form.useForm();
  const [review, reviewing] = useMutation(REVIEW_IMPORT);
  const [run, running] = useMutation(RUN_IMPORT);
  const [plan, setPlan] = useState<{ sql: string; input: any } | null>(null);
  const connections = useQuery(ETL_CONNECTIONS);
  const connectionId = Form.useWatch("connectionId", form);
  const create = Form.useWatch("createTable", form);
  const [existing, setExisting] = useState<{ schema: string; table: string } | null>(null);
  const tables = useQuery(IMPORT_TABLES, { skip: !connectionId || !!create, variables: { locationId: location.id, connectionId } });
  const columns = useQuery(IMPORT_TABLES, { skip: !connectionId || !existing || !!create, variables: { locationId: location.id, connectionId, ...existing } });
  const referenced = (connections.data?.etlConnections || []).filter((c: any) =>
    ["postgres", "mssql"].includes(c.engine) && (c.projectId === location.projectId || c.projectId == null));
  const submit = async (values: any) => {
    const mapping = values.mapping.filter((m: any) => m.target);
    const input = { ...values, ...(!create && existing ? existing : {}), locationId: location.id, key: fileKey, mapping, options };
    setPlan(null);
    try {
      const response = await review({ variables: { input } });
      setPlan({ input, sql: response.data.etlReviewFileImport.sql });
    } catch { /* Displayed below the form. */ }
  };
  const execute = () => {
    if (plan) void run({ variables: { input: plan.input } }).catch(() => undefined);
  };
  const status = running.data?.etlRunFileImport;
  return <>
    <Form form={form} layout="vertical" onFinish={submit} onValuesChange={() => setPlan(null)}
      initialValues={{ mapping: fields.map((source) => ({ source, target: "", type: "text", required: false })) }}>
      <Space wrap align="start">
        <Form.Item name="connectionId" label="Target database" rules={[{ required: true }]}>
          <Select style={{ minWidth: 220 }} options={referenced.map((c: any) => ({ value: c.id, label: c.name }))}
            onChange={() => { setExisting(null); form.setFieldValue("selectedTable", undefined); }} />
        </Form.Item>
        <Form.Item name="createTable" label="New target table" valuePropName="checked"><Checkbox /></Form.Item>
        {create ? <>
          <Form.Item name="schema" label="Schema"><Input /></Form.Item>
          <Form.Item name="table" label="Table" rules={[{ required: true }]}><Input /></Form.Item>
        </> : <Form.Item name="selectedTable" label="Target table" rules={[{ required: true }]}>
          <Select showSearch style={{ minWidth: 220 }} loading={tables.loading} options={(tables.data?.etlImportTables || []).map((t: any) => ({
            value: JSON.stringify([t.schema_name, t.table_name]), label: t.schema_name + "." + t.table_name,
          }))}
            onChange={(value) => { const [schema, table] = JSON.parse(value); setExisting({ schema, table }); }} />
        </Form.Item>}
      </Space>
      {(tables.error || columns.error) && <Alert type="error" message={gqlError(tables.error || columns.error)} />}
      <div className="etl-section-title mt-2">Column mapping</div>
      {fields.map((source, index) => <div key={source} className="d-flex flex-wrap gap-2 align-items-start">
        <span className="etl-mono mt-2" style={{ minWidth: 145 }}>{source}</span>
        <Form.Item name={["mapping", index, "source"]} hidden><Input /></Form.Item>
        <Form.Item name={["mapping", index, "target"]}>
          {create ? <Input aria-label={source + " target column"} placeholder="Destination column" /> :
            <Select aria-label={source + " target column"} allowClear showSearch style={{ minWidth: 170 }} placeholder="Skip or map"
              options={(columns.data?.etlImportTables || []).map((c: any) => ({ label: c.name + " · " + c.type, value: c.name }))} />}
        </Form.Item>
        <Form.Item name={["mapping", index, "type"]}><Select aria-label={source + " data type"} style={{ width: 125 }} options={typeOptions} /></Form.Item>
        <Form.Item name={["mapping", index, "required"]} valuePropName="checked"><Checkbox>Required</Checkbox></Form.Item>
      </div>)}
      {create && administrator && <Form.Item name="sql" label="Custom CREATE TABLE SQL"><Input.TextArea rows={4} /></Form.Item>}
      <Button htmlType="submit" loading={reviewing.loading}>Review import</Button>
    </Form>
    {reviewing.error && <Alert className="mt-3" type="error" message={gqlError(reviewing.error)} />}
    {plan && <Space direction="vertical" className="mt-3">
      {plan.input.createTable && <pre className="etl-mono">{plan.input.sql || plan.sql}</pre>}
      <Button type="primary" loading={running.loading} onClick={execute}>Import records</Button>
    </Space>}
    {running.error && <Alert className="mt-3" type="error" message={gqlError(running.error)} />}
    {status && <Alert className="mt-3" type={status.status === "failed" ? "error" : "success"} showIcon
      message={status.error || (status.duplicate ? "This file already has a committed import for this table." : "Import committed")}
      description={status.inserted + " inserted · " + status.rejected + " rejected · " + status.failed + " failed"} />}
  </>;
}
