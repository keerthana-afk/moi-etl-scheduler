import { useRef, useState } from "react";
import { useMutation, useQuery } from "@apollo/client";
import { Alert, Button, Input, Modal, Select, Space, Table, Tabs, Tag, message } from "antd";
import { Link, useSearchParams } from "react-router-dom";
import { FILES, FILE_HISTORY, FILE_TRIGGERS, RUN_FILE_SCAN, STORAGE_FOLDER, STORAGE_LOCATIONS } from "../../core/data/queries/etl-files";
import { all_routes } from "../../feature-module/router/all_routes";
import EtlShell, { gqlError, useEtlCanManage } from "./etl-shell";
import FilePreview from "./file-preview";
import { fmtTime } from "./common";

const linkToExecution = (id?: number) => id ? <Link to={all_routes.etlHistory + "?execution=" + id}>#{id}</Link> : "—";
const statusBadge = (status: string) => <Tag color={{ processing: "processing", moving: "processing", queued: "blue", processed: "green", failed: "red", validating: "gold", reconcile: "orange", archive_error: "red" }[status]}>{({ reconcile: "Needs reconciliation", archive_error: "Archive failed" } as Record<string, string>)[status] || status}</Tag>;
const rawUrl = (location: number, key: string) => (import.meta.env.VITE_API_BASE_URL || "") + "/etl-files/" + location + "/content?key=" + encodeURIComponent(key);
const headers = () => ({ Authorization: "Bearer " + (localStorage.getItem("token") || "") });

export default function EtlFiles() {
  const canManage = useEtlCanManage();
  const [query, setQuery] = useSearchParams();
  const [cursor, setCursor] = useState<string | undefined>();
  const [before, setBefore] = useState<number | undefined>();
  const [preview, setPreview] = useState<string | null>(null);
  const [uploading, setUploading] = useState(false);
  const [newFolder, setNewFolder] = useState<string | null>(null);
  const [processing, setProcessing] = useState<string | null>(null);
  const [selectedTrigger, setSelectedTrigger] = useState<number>();
  const [createFolder, creating] = useMutation(STORAGE_FOLDER);
  const [scan, scanning] = useMutation(RUN_FILE_SCAN);
  const upload = useRef<HTMLInputElement>(null);
  const folder = query.get("folder") || "";
  const places = useQuery(STORAGE_LOCATIONS, { fetchPolicy: "network-only" });
  const locations = places.data?.etlStorageLocations?.locations || [];
  const location = locations.find((p: any) => p.id === Number(query.get("location"))) || locations[0];
  const locationId = location?.id;
  const files = useQuery(FILES, { skip: !locationId, variables: { locationId, folder, cursor }, pollInterval: 8000, fetchPolicy: "network-only" });
  const history = useQuery(FILE_HISTORY, { skip: !locationId, variables: { locationId, before }, pollInterval: 10000, fetchPolicy: "network-only" });
  const triggers = useQuery(FILE_TRIGGERS, { skip: !canManage });
  const rows = files.data?.etlFiles;
  const go = (id: number, path = "") => {
    setCursor(undefined);
    setBefore(undefined);
    setQuery(path ? { location: String(id), folder: path } : { location: String(id) });
  };

  const transfer = async (file?: File) => {
    if (!file || !locationId) return;
    setUploading(true);
    try {
      const reply = await fetch(rawUrl(locationId, [folder, file.name].filter(Boolean).join("/")), {
        method: "PUT", headers: { ...headers(), "Content-Type": "application/octet-stream" }, body: file,
      });
      if (!reply.ok) throw new Error(reply.status === 413 ? "The file exceeds the upload limit." : reply.status === 409 ? "A file with that name already exists." : "Upload failed (" + reply.status + ")");
      message.success("File uploaded");
      await files.refetch();
    } catch (e) { message.error(gqlError(e)); }
    finally { setUploading(false); if (upload.current) upload.current.value = ""; }
  };

  const download = async (key: string) => {
    const name = key.split("/").pop()!;
    try {
      const picker = (window as any).showSaveFilePicker;
      const handle = picker ? await picker.call(window, { suggestedName: name }) : null;
      const reply = await fetch(rawUrl(locationId, key), { headers: headers() });
      if (!reply.ok) throw new Error("Could not download file (" + reply.status + ")");
      if (handle && reply.body) {
        await reply.body.pipeTo(await handle.createWritable());
        return;
      }
      const url = URL.createObjectURL(await reply.blob());
      const anchor = document.createElement("a");
      anchor.href = url;
      anchor.download = name;
      anchor.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch (e: any) { if (e.name !== "AbortError") message.error(gqlError(e)); }
  };

  const makeFolder = async () => {
    if (!newFolder?.trim()) return;
    try {
      await createFolder({ variables: { locationId, key: [folder, newFolder.trim()].filter(Boolean).join("/") } });
      setNewFolder(null);
      await files.refetch();
    } catch (e) { message.error(gqlError(e)); }
  };
  const processFile = async () => {
    try {
      const response = await scan({ variables: { id: selectedTrigger, key: processing } });
      const r = response.data.etlRunFileScan;
      if (r.waiting) message.info("The file is still stabilizing. Try again after the trigger’s stability interval.");
      else if (r.queued.length) { message.success("File processing queued"); setProcessing(null); }
      else message.info("No new execution was queued. Check file history.");
      await history.refetch();
    } catch (e) { message.error(gqlError(e)); }
  };

  return <EtlShell title="File Management" actions={location && <>
    <Select aria-label="Storage location" style={{ minWidth: 220 }} value={locationId} onChange={(id) => go(id)}
      options={locations.map((p: any) => ({ value: p.id, label: p.name }))} />
    <Button onClick={() => { void files.refetch(); void history.refetch(); }}>Refresh</Button>
    {canManage && <>
      <Button onClick={() => setNewFolder("")}>New folder</Button>
      <Button type="primary" loading={uploading} onClick={() => upload.current?.click()}>Upload file</Button>
      <input ref={upload} type="file" hidden onChange={(event) => void transfer(event.target.files?.[0])} />
    </>}
  </>}>
    {places.error && <Alert type="error" message={gqlError(places.error)} />}
    {!location && !places.loading && <div className="etl-card p-4"><Link to={all_routes.etlStorage}>Configure a storage location</Link></div>}
    {location && <Tabs items={[
      { key: "files", label: "Files", children: <>
        <Space className="mb-3" wrap>
          <Button onClick={() => go(locationId, "")}>Root</Button>
          {folder.split("/").filter(Boolean).map((name, i, parts) => <Button key={parts.slice(0, i + 1).join("/")} type="text"
            onClick={() => go(locationId, parts.slice(0, i + 1).join("/"))}>{name}</Button>)}
        </Space>
        {files.error && <Alert className="mb-3" type="error" message={gqlError(files.error)} />}
        <div className="etl-card p-2">
          <Table rowKey="key" pagination={false} loading={files.loading} scroll={{ x: 820 }}
            dataSource={[...(rows?.folders || []).map((key: string) => ({ key, directory: true })), ...(rows?.files || [])]}
            columns={[
              { title: "Name", dataIndex: "key", render: (key, row: any) => row.directory ?
                <Button type="link" onClick={() => go(locationId, key)}><i className="ti ti-folder me-1" />{key.split("/").pop()}</Button> : key.split("/").pop() },
              { title: "Size", dataIndex: "size", render: (size) => size == null ? "—" : size.toLocaleString() + " B" },
              { title: "Created", dataIndex: "createdAt", render: (value, row: any) => fmtTime(value || row.modifiedAt) },
              { title: "Status", dataIndex: "status", render: (status) => status && statusBadge(status) },
              { title: "Execution", dataIndex: "executionId", render: linkToExecution },
              { title: "Actions", render: (_, row: any) => !row.directory && <Space wrap>
                <Button size="small" onClick={() => setPreview(row.key)}>Preview</Button>
                <Button size="small" onClick={() => void download(row.key)}>Download</Button>
                {canManage && <Button size="small" onClick={() => { setSelectedTrigger(undefined); setProcessing(row.key); }}>Process</Button>}
              </Space> },
            ]} />
          <Space className="mt-3">
            {cursor && <Button onClick={() => setCursor(undefined)}>First page</Button>}
            {rows?.next && <Button onClick={() => setCursor(rows.next)}>Next page</Button>}
          </Space>
        </div>
      </> },
      { key: "history", label: "Processing history", children: <div className="etl-card p-2">
        {history.error && <Alert type="error" message={gqlError(history.error)} />}
        <Table rowKey="id" pagination={false} loading={history.loading} scroll={{ x: 760 }} dataSource={history.data?.etlFileHistory || []}
          columns={[
            { title: "File", dataIndex: "key" }, { title: "Status", dataIndex: "status", render: statusBadge },
            { title: "Execution", dataIndex: "executionId", render: (id, row: any) =>
              <Space wrap>{linkToExecution(id)}{(row.previousExecutions || []).map((previousId: number) =>
                <span key={previousId} title="Previous attempt">{linkToExecution(previousId)}</span>)}</Space> },
            { title: "File movement", render: (_, row: any) => row.movement && <><div>{row.movement.action} · {row.movement.status}</div><div className="etl-mono">{row.movement.target}</div></> },
            { title: "Updated", dataIndex: "updatedAt", render: fmtTime }, { title: "Details", dataIndex: "error" },
          ]} />
        <Space className="mt-3">
          {before && <Button onClick={() => setBefore(undefined)}>Latest</Button>}
          {history.data?.etlFileHistory?.length === 100 && <Button onClick={() => setBefore(history.data.etlFileHistory.at(-1).id)}>Older files</Button>}
        </Space>
      </div> },
    ]} />}
    {location && preview && <FilePreview location={location} fileKey={preview} canManage={canManage}
      administrator={!!places.data?.etlStorageLocations?.administrator} onClose={() => setPreview(null)} />}
    <Modal title="Create folder" open={newFolder !== null} onCancel={() => setNewFolder(null)} onOk={makeFolder} confirmLoading={creating.loading}>
      <Input aria-label="Folder name" value={newFolder || ""} onChange={(event) => setNewFolder(event.target.value)} onPressEnter={makeFolder} />
    </Modal>
    <Modal title="Process file" open={processing !== null} onCancel={() => setProcessing(null)} onOk={processFile}
      okText="Queue processing" confirmLoading={scanning.loading} okButtonProps={{ disabled: !selectedTrigger }}>
      <p className="etl-mono">{processing}</p>
      <Select aria-label="File trigger" className="w-100" placeholder="Choose a file trigger" value={selectedTrigger} onChange={setSelectedTrigger}
        options={(triggers.data?.etlFileTriggers || []).filter((t: any) => t.locationId === locationId && t.enabled && t.processing === "single"
          && (!t.incoming || processing?.startsWith(t.incoming + "/"))).map((t: any) => ({ value: t.id, label: t.name }))} />
    </Modal>
  </EtlShell>;
}
