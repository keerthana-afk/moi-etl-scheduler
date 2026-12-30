import { useState } from "react";
import { useQuery } from "@apollo/client";
import { Alert, Button, Form, Modal, Select, Space, Table, Tag } from "antd";
import { FILES, STORAGE_LOCATIONS } from "../../../core/data/queries/etl-files";
import { gqlError } from "../etl-shell";

export type TestFiles = { locationId: number; keys: string[] };
type Location = { id: number; projectId: number; name: string };
type FileRow = { key: string; size?: number; directory?: boolean };
const MAX_FILES = 50;

export default function TestRunDialog({ version, projectId, busy, onCancel, onRun }: {
  version: number; projectId: number | null; busy: boolean; onCancel: () => void; onRun: (files?: TestFiles) => void;
}) {
  const [locationId, setLocationId] = useState<number>();
  const [folder, setFolder] = useState("");
  const [cursor, setCursor] = useState<string>();
  const [selected, setSelected] = useState<string[]>([]);
  const locations = useQuery(STORAGE_LOCATIONS, { skip: !projectId, fetchPolicy: "network-only" });
  const files = useQuery(FILES, { skip: !locationId, variables: { locationId, folder, cursor }, fetchPolicy: "network-only" });
  const options = (locations.data?.etlStorageLocations?.locations || []) as Location[];
  const projectLocations = options.filter((location) => location.projectId === projectId);
  const page = files.loading || files.error ? undefined : files.data?.etlFiles;
  const rows: FileRow[] = [...(page?.folders || []).map((key: string) => ({ key, directory: true })), ...(page?.files || [])];
  const filename = (key: string) => key.split("/").pop()!;
  const duplicateNames = new Set(selected.map((key) => filename(key).normalize("NFC").toLowerCase())).size !== selected.length;
  const browse = (path: string) => { setFolder(path); setCursor(undefined); };

  return <Modal open title={`Test run · v${version}`} width={720} okText="Run test" confirmLoading={busy}
    onCancel={busy ? undefined : onCancel} maskClosable={false} closable={!busy} cancelButtonProps={{ disabled: busy }}
    okButtonProps={{ disabled: !!locationId && (!selected.length || duplicateNames || selected.length > MAX_FILES) }}
    onOk={() => onRun(locationId ? { locationId, keys: selected } : undefined)}>
    {projectId ? <>
      <Form layout="vertical">
        <Form.Item label="Storage location (optional)" htmlFor="etl-test-storage">
          <Select id="etl-test-storage" allowClear loading={locations.loading} value={locationId} disabled={busy}
            placeholder="Run without input files" options={projectLocations.map(({ id, name }) => ({ value: id, label: name }))}
            onChange={(id) => { setLocationId(id); setSelected([]); browse(""); }} />
        </Form.Item>
      </Form>
      {locations.error && <Alert type="error" showIcon message={gqlError(locations.error)} />}
      {!locations.loading && !locations.error && !projectLocations.length && <p className="text-gray-600">This project has no Object Storage locations.</p>}
    </> : <p className="text-gray-600">Assign the script to a project to select files from Object Storage.</p>}
    {locationId && <>
      <p>Choose up to {MAX_FILES} files. CX copies them into <code>ETL_INPUT_DIR</code> for this test. The originals stay in storage and test output files are temporary.</p>
      <Space wrap className="mb-2">
        <Button size="small" disabled={busy} onClick={() => browse("")}>Root</Button>
        {folder.split("/").filter(Boolean).map((part, index, parts) => {
          const path = parts.slice(0, index + 1).join("/");
          return <Button key={path} type="text" size="small" disabled={busy} onClick={() => browse(path)}>{part}</Button>;
        })}
      </Space>
      {files.error && <Alert className="mb-2" type="error" showIcon message={gqlError(files.error)} />}
      <Table<FileRow> size="small" rowKey="key" loading={files.loading} dataSource={rows} pagination={false} scroll={{ y: 240 }}
        rowSelection={{ selectedRowKeys: selected, preserveSelectedRowKeys: true, hideSelectAll: true,
          onChange: (keys) => setSelected(keys.map(String)),
          getCheckboxProps: (row) => ({ name: row.key, disabled: busy || row.directory || (selected.length >= MAX_FILES && !selected.includes(row.key)) }) }}
        columns={[
          { title: "File or folder", dataIndex: "key", render: (key, row) => row.directory
            ? <Button type="link" size="small" disabled={busy} onClick={() => browse(key)}>{filename(key)}</Button> : filename(key) },
          { title: "Size", dataIndex: "size", width: 110, render: (size) => size == null ? null : `${size.toLocaleString()} B` },
        ]} />
      <Space className="my-2" wrap>
        {cursor && <Button size="small" disabled={busy} onClick={() => setCursor(undefined)}>First page</Button>}
        {page?.next && <Button size="small" disabled={busy} onClick={() => setCursor(page.next)}>Next page</Button>}
        <span>{selected.length} selected</span>
      </Space>
      <Space wrap>{selected.map((key) => <Tag key={key} closable={!busy} onClose={() => setSelected((keys) => keys.filter((item) => item !== key))}>{key}</Tag>)}</Space>
      {duplicateNames && <Alert className="mt-2" type="warning" showIcon message="Choose distinct filenames. Test inputs are copied into one directory." />}
      {selected.length > MAX_FILES && <Alert className="mt-2" type="warning" showIcon message={`Select up to ${MAX_FILES} files.`} />}
    </>}
  </Modal>;
}
