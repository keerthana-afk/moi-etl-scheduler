import { useState } from "react";
import { useMutation, useQuery } from "@apollo/client";
import { Alert, Button, Checkbox, Form, Input, InputNumber, Modal, Select, Space, Table, Tag, message } from "antd";
import { Link } from "react-router-dom";
import { FILE_TRIGGERS, RUN_FILE_SCAN, SAVE_FILE_TRIGGER, STORAGE_LOCATIONS } from "../../core/data/queries/etl-files";
import { ETL_PROJECTS } from "../../core/data/queries/etl";
import { all_routes } from "../../feature-module/router/all_routes";
import { gqlError } from "./etl-shell";
import { FileReadFields } from "./file-preview";
import { fmtTime, RunStatusTag } from "./common";
import { browserTz, PRESETS, timezones, WEEKDAYS } from "./schedule-options";

const defaults = {
  incoming: "incoming", pattern: "*", mode: "arrival", processing: "single", successPolicy: "leave", failurePolicy: "leave",
  processedFolder: "processed", failedFolder: "failed", retryMode: "job", maxRetries: 0, retryDelaySec: 60, retryBackoff: "fixed",
  pollSeconds: 30, stableSeconds: 10, enabled: true,
};
const modes = [
  { value: "arrival", label: "New file arrival" },
  { value: "schedule", label: "Scheduled file processing" },
  { value: "scan", label: "Interval polling" },
  { value: "manual", label: "Manual only" },
];

const fmtScheduled = (value: string, timeZone: string) => new Intl.DateTimeFormat("en-GB", {
  dateStyle: "medium", timeStyle: "short", timeZone,
}).format(new Date(value));

export default function FileTriggers({ jobs, jobFilter, canManage }: { jobs: any[]; jobFilter?: number; canManage: boolean }) {
  const triggers = useQuery(FILE_TRIGGERS, { fetchPolicy: "network-only", pollInterval: 15000 });
  const locations = useQuery(STORAGE_LOCATIONS);
  const projects = useQuery(ETL_PROJECTS);
  const [draft, setDraft] = useState<any>(null);
  const [form] = Form.useForm();
  const [save, saving] = useMutation(SAVE_FILE_TRIGGER);
  const [scan, scanning] = useMutation(RUN_FILE_SCAN);
  const places = locations.data?.etlStorageLocations?.locations || [];
  const locationId = Form.useWatch("locationId", form);
  const projectId = Form.useWatch("projectId", form);
  const mode = Form.useWatch("mode", form);
  const preset = Form.useWatch(["schedule", "preset"], form);
  const retryMode = Form.useWatch("retryMode", form);
  const nativeDirectory = Form.useWatch("nativeDirectory", form);
  const validate = Form.useWatch("validate", form);
  const selected = places.find((l: any) => l.id === locationId);
  const edit = (trigger?: any) => {
    form.resetFields();
    const schedule = { preset: "daily", hour: 2, minute: 0, weekday: 1, dayOfMonth: 1, timezone: browserTz() };
    const next = trigger ? { ...defaults, ...trigger, schedule: trigger.schedule || schedule,
      successPolicy: trigger.successPolicy ?? (trigger.disposition === "archive" ? "move" : trigger.disposition) ?? "leave",
      failurePolicy: trigger.failurePolicy ?? (trigger.preserveFailedCopy ? "copy" : "leave"),
      maxRetries: trigger.retries?.max ?? 0, retryDelaySec: trigger.retries?.delaySec ?? 60,
      retryBackoff: trigger.retries?.backoff ?? "fixed", requiredColumns: trigger.options?.requiredColumns,
    } : { ...defaults, schedule, jobId: jobFilter, projectId: jobs.find((job) => job.id === jobFilter)?.projectId };
    setDraft(next);
    form.setFieldsValue(next);
  };
  const submit = async (values: any) => {
    try {
      await save({ variables: { input: { ...values, id: draft?.id, options: { ...values.options, requiredColumns: values.requiredColumns } } } });
      setDraft(null);
      await triggers.refetch();
      message.success("File trigger saved");
    } catch (e) { message.error(gqlError(e)); }
  };
  const run = async (id: number) => {
    try {
      const response = await scan({ variables: { id } });
      const r = response.data.etlRunFileScan;
      message.info(r.busy ? "A scan is already running for this trigger" : (r.queued.length || r.waiting)
        ? r.queued.length + " queued · " + r.waiting + " waiting for stability" : "No files available");
      void triggers.refetch();
    } catch (e) { message.error(gqlError(e)); }
  };
  return <section className="mt-4">
    <div className="d-flex align-items-center justify-content-between mb-2">
      <h4 className="m-0">File triggers</h4>
      {canManage && <Button type="primary" onClick={() => edit()}>New file trigger</Button>}
    </div>
    {triggers.error && <Alert type="error" className="mb-3" message={gqlError(triggers.error)} />}
    <div className="etl-card p-2">
      <Table rowKey="id" loading={triggers.loading} scroll={{ x: 1260 }}
        dataSource={(triggers.data?.etlFileTriggers || []).filter((t: any) => !jobFilter || t.jobId === jobFilter)}
        columns={[
          { title: "File trigger", dataIndex: "name" },
          { title: "Job", dataIndex: "jobId", render: (id) => jobs.find((j) => j.id === id)?.name || id },
          { title: "Location", dataIndex: "locationId", render: (id) => <Link to={all_routes.etlFiles + "?location=" + id}>{places.find((p: any) => p.id === id)?.name || id}</Link> },
          { title: "Folder / pattern", render: (_, t: any) => <span className="etl-mono">{t.incoming || "/"}/{t.pattern}</span> },
          { title: "Mode", dataIndex: "mode", render: (mode) => modes.find((m) => m.value === mode)?.label },
          { title: "Previous scan", render: (_, t: any) => t.lastScan ? <Link to={`${all_routes.etlHistory}?execution=${t.lastScan.id}`}>
            <RunStatusTag status={t.lastScan.status} /> {fmtTime(t.lastScan.scheduledAt)}{t.lastScan.status === "skipped" ? <div>No files available</div> : null}</Link> : "—" },
          { title: "Next scheduled scan", dataIndex: "nextRunAt", render: (value, t: any) => value ? <>{fmtScheduled(value, t.schedule.timezone)} <span className="text-xs d-block">{t.schedule.timezone}</span></> : "—" },
          { title: "Latest file execution", render: (_, t: any) => t.lastRun ? <Link to={`${all_routes.etlHistory}?execution=${t.lastRun.id}`}>
            <RunStatusTag status={t.lastRun.status} /> #{t.lastRun.id}</Link> : "—" },
          { title: "Status", dataIndex: "enabled", render: (active) => <Tag color={active ? "green" : "default"}>{active ? "Enabled" : "Disabled"}</Tag> },
          { title: "Actions", render: (_, t: any) => canManage && <Space>
            <Button size="small" onClick={() => edit(t)}>Edit</Button>
            <Button size="small" disabled={!t.enabled} loading={scanning.loading} onClick={() => void run(t.id)}>Scan now</Button>
          </Space> },
        ]} />
    </div>
    <Modal title={draft?.id ? "Edit file trigger" : "New file trigger"} width={730} open={!!draft} onCancel={() => setDraft(null)}
      onOk={() => form.submit()} confirmLoading={saving.loading} forceRender>
      <Form layout="vertical" form={form} onFinish={submit}>
        <Form.Item name="name" label="Name" rules={[{ required: true }]}><Input /></Form.Item>
        <Space wrap align="start">
          <Form.Item name="projectId" label="Project" rules={[{ required: true }]}><Select style={{ minWidth: 180 }} disabled={!!draft?.id}
            onChange={() => form.setFieldsValue({ locationId: undefined, jobId: undefined })}
            options={(projects.data?.etlProjects || []).map((p: any) => ({ value: p.id, label: p.name }))} /></Form.Item>
          <Form.Item name="locationId" label="Storage location" rules={[{ required: true }]}><Select style={{ minWidth: 200 }} disabled={!!draft?.id}
            onChange={() => form.setFieldValue("jobId", undefined)} options={places.filter((p: any) => p.projectId === projectId).map((p: any) => ({ value: p.id, label: p.name }))} /></Form.Item>
          <Form.Item name="jobId" label="Published ETL job" rules={[{ required: true }]}><Select style={{ minWidth: 210 }} disabled={!!draft?.id}
            options={jobs.filter((j) => selected && j.projectId === selected.projectId && !j.agentId).map((j) => ({ value: j.id, label: j.name }))} /></Form.Item>
        </Space>
        <Space wrap align="start">
          <Form.Item name="incoming" label="Incoming folder" tooltip="Path relative to the registered storage location"><Input placeholder="Root folder" /></Form.Item>
          <Form.Item name="pattern" label="Filename pattern"><Input placeholder="*.csv.gz" /></Form.Item>
          <Form.Item name="mode" label="Trigger type"><Select style={{ width: 190 }} options={modes} /></Form.Item>
        </Space>
        {mode === "schedule" && <Space wrap align="start">
          <Form.Item name={["schedule", "preset"]} label="Frequency" rules={[{ required: true }]}><Select style={{ minWidth: 150 }} options={PRESETS} /></Form.Item>
          <Form.Item name={["schedule", "timezone"]} label="Time zone" rules={[{ required: true }]}><Select showSearch style={{ minWidth: 200 }}
            options={[...new Set([...timezones(), draft?.schedule?.timezone].filter(Boolean))].map((zone) => ({ label: zone, value: zone }))} /></Form.Item>
          {preset === "cron" && <Form.Item name={["schedule", "cron"]} label="Cron expression" rules={[{ required: true }]}><Input placeholder="0 2 * * *" /></Form.Item>}
          {["daily", "weekly", "monthly"].includes(preset) && <Form.Item name={["schedule", "hour"]} label="Hour (24-hour)"><InputNumber min={0} max={23} /></Form.Item>}
          {["hourly", "daily", "weekly", "monthly"].includes(preset) && <Form.Item name={["schedule", "minute"]} label="Minute"><InputNumber min={0} max={59} /></Form.Item>}
          {preset === "weekly" && <Form.Item name={["schedule", "weekday"]} label="Weekday"><Select style={{ minWidth: 125 }} options={WEEKDAYS.map((day, value) => ({ label: day, value }))} /></Form.Item>}
          {preset === "monthly" && <Form.Item name={["schedule", "dayOfMonth"]} label="Day of month"><InputNumber min={1} max={28} /></Form.Item>}
        </Space>}
        <Space wrap align="start">
          {["arrival", "scan"].includes(mode) && <Form.Item name="pollSeconds" label="Poll interval (seconds)"><InputNumber min={5} max={86400} /></Form.Item>}
          <Form.Item name="stableSeconds" label="Stability interval (seconds)"><InputNumber min={2} max={3600} /></Form.Item>
          <Form.Item name="processing" label="Part of each execution"><Select style={{ width: 155 }} options={[
            { label: "Single file", value: "single" }, { label: "Folder batch", value: "folder" },
          ]} /></Form.Item>
          <Form.Item name="retryMode" label="Retry policy"><Select style={{ width: 160 }} options={[
            { label: "Use job policy", value: "job" }, { label: "No retries", value: "none" }, { label: "Custom", value: "custom" },
          ]} /></Form.Item>
        </Space>
        {retryMode === "custom" && <Space wrap>
          <Form.Item name="maxRetries" label="Maximum retries"><InputNumber min={0} max={10} /></Form.Item>
          <Form.Item name="retryDelaySec" label="Retry delay (seconds)"><InputNumber min={1} max={86400} /></Form.Item>
          <Form.Item name="retryBackoff" label="Backoff"><Select style={{ width: 135 }} options={[{ value: "fixed", label: "Fixed" }, { value: "exponential", label: "Exponential" }]} /></Form.Item>
        </Space>}
        <Space wrap align="start">
          {[
            { field: "successPolicy", label: "On success", folder: "Processed", path: "processedFolder" },
            { field: "failurePolicy", label: "On failure", folder: "Failed", path: "failedFolder" },
          ].map(({ field, label, folder, path }) => <Space key={field} wrap align="start">
            <Form.Item name={field} label={label}><Select style={{ width: 172 }} options={[
              { label: "Keep in Input", value: "leave" }, { label: `Copy to ${folder}`, value: "copy" },
              { label: `Move to ${folder}`, value: "move", disabled: !selected || nativeDirectory },
            ]} /></Form.Item>
            <Form.Item name={path} label={`${folder} folder`} tooltip="Path relative to the registered storage location"><Input /></Form.Item>
          </Space>)}
        </Space>
        <Space wrap>
          <Form.Item name="enabled" valuePropName="checked"><Checkbox>Enabled</Checkbox></Form.Item>
          <Form.Item name="confirmExit" valuePropName="checked"><Checkbox>Successful exit confirms committed load</Checkbox></Form.Item>
          {selected?.mode === "local" && locations.data?.etlStorageLocations?.administrator &&
            <Form.Item name="nativeDirectory" valuePropName="checked"><Checkbox>Use the approved host folder in native runs</Checkbox></Form.Item>}
          <Form.Item name="validate" valuePropName="checked"><Checkbox>Validate source columns</Checkbox></Form.Item>
        </Space>
        {validate && <FileReadFields trigger />}
      </Form>
    </Modal>
  </section>;
}
