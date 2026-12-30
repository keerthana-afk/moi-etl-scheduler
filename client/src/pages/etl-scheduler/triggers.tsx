import { useEffect, useMemo, useState } from "react";
import { useLazyQuery, useMutation, useQuery } from "@apollo/client";
import {
  Alert, Button, Col, DatePicker, Empty, Form, Input, InputNumber, Modal, Popconfirm, Row, Select, Space, Table, Tag, Tooltip, message,
} from "antd";
import { Link, useNavigate, useSearchParams } from "react-router-dom";
import dayjs from "dayjs";
import { all_routes } from "../../feature-module/router/all_routes";
import {
  ETL_CREATION_DEFAULTS, ETL_DELETE_TRIGGER, ETL_JOBS, ETL_SAVE_TRIGGER, ETL_SCHEDULE_PREVIEW, ETL_SCHEDULER_STATUS, ETL_TRIGGERS, ETL_TRIGGER_ACTION,
} from "../../core/data/queries/etl";
import EtlShell, { PhaseTag, gqlError, useEtlCanManage } from "./etl-shell";
import FileTriggers from "./file-triggers";
import { PRESETS, WEEKDAYS, browserTz, timezones } from "./schedule-options";
import { RunStatusTag, ScheduleStatusTag, fmtRelative, fmtTime } from "./common";


// Schedules (BullMQ job schedulers in Redis; the metadata DB is the source of truth).
export default function EtlTriggers() {
  const canManage = useEtlCanManage();
  const [params, setParams] = useSearchParams();
  const navigate = useNavigate();
  const jobFilter = params.get("job") ? Number(params.get("job")) : undefined;
  const triggers = useQuery(ETL_TRIGGERS, { variables: { jobId: jobFilter ?? null }, fetchPolicy: "network-only", pollInterval: 10000 });
  const jobs = useQuery(ETL_JOBS, { fetchPolicy: "cache-and-network" });
  const status = useQuery(ETL_SCHEDULER_STATUS, { fetchPolicy: "network-only", pollInterval: 30000 });
  const [act] = useMutation(ETL_TRIGGER_ACTION);
  const [remove] = useMutation(ETL_DELETE_TRIGGER);
  const [editing, setEditing] = useState<any | null>(null);
  const st = status.data?.etlSchedulerStatus;
  const list: any[] = triggers.data?.etlTriggers || [];

  const action = async (t: any, a: string) => {
    try {
      const { data } = await act({ variables: { id: t.id, action: a } });
      const r = data.etlTriggerAction;
      if (r.warning) message.warning(r.warning);
      else if (a === "run") message.success(<span>Run #{r.execution.id} queued. <a onClick={() => navigate(`${all_routes.etlHistory}?execution=${r.execution.id}`)}>Open log</a></span>);
      else message.success({ pause: "Schedule paused", resume: "Schedule resumed", disable: "Schedule disabled", enable: "Schedule enabled" }[a]);
      triggers.refetch();
    } catch (e) {
      message.error(gqlError(e));
    }
  };
  const del = async (t: any) => {
    try {
      await remove({ variables: { id: t.id } });
      message.success("Schedule deleted");
      triggers.refetch();
    } catch (e) {
      message.error(gqlError(e));
    }
  };

  return (
    <EtlShell
      title="Schedules & Triggers"
      badge={<PhaseTag status="available" phase={4} />}
      actions={
        <>
          <Select allowClear placeholder="All jobs" style={{ width: 240 }} value={jobFilter} showSearch optionFilterProp="label"
            onChange={(v) => setParams(v ? { job: String(v) } : {})}
            options={(jobs.data?.etlJobs || []).map((j: any) => ({ value: j.id, label: j.name }))} />
          <Button icon={<i className="ti ti-refresh" />} onClick={() => { triggers.refetch(); status.refetch(); }} loading={triggers.loading} />
          {canManage && <Button type="primary" icon={<i className="ti ti-plus" />} onClick={() => setEditing({ jobId: jobFilter })}>New schedule</Button>}
        </>
      }
    >
      {st && !st.redis.ready && <Alert className="mb-3" type="error" showIcon message="The job queue (Redis) is not reachable" description={`${st.error || ""} Schedules are kept in the database and registered again when Redis is back.`} />}
      {st && st.redis.ready && st.instances.length === 0 && <Alert className="mb-3" type="warning" showIcon message="No ETL worker is running" description="Scheduled runs are queued but not executed until a worker runs (embedded in the CX server, or `npm run etl:worker`)." />}
      {st && (
        <div className="etl-card p-2 px-3 mb-3 text-xs text-gray-600 flex flex-wrap gap-3">
          <span><i className="ti ti-database me-1" />Redis {st.redis.version || "—"} · {st.redis.url} · prefix <code>{st.redis.prefix}</code></span>
          <span><i className="ti ti-cpu me-1" />{st.instances.length} worker process(es) · concurrency {st.workerConcurrency}{st.workerEmbedded ? " (embedded)" : ""}</span>
          <span><i className="ti ti-calendar me-1" />{st.schedulers ?? "—"} registered scheduler(s)</span>
          {st.queue && <span><i className="ti ti-list me-1" />queue: {st.queue.active} active · {st.queue.waiting} waiting · {st.queue.delayed} delayed</span>}
          <span>Server time zone {st.serverTimezone}</span>
        </div>
      )}
      {triggers.error && <Alert className="mb-3" type="error" showIcon message={gqlError(triggers.error)} />}
      <div className="etl-card p-2">
        <Table
          rowKey="id"
          loading={triggers.loading && !triggers.data}
          dataSource={list}
          scroll={{ x: 1200 }}
          pagination={{ pageSize: 20, hideOnSinglePage: true }}
          locale={{ emptyText: <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="No schedules" /> }}
          columns={[
            {
              title: "Job / schedule", key: "job", width: 240,
              render: (_, t) => (
                <div>
                  <div className="font-medium">{t.jobName}{!t.jobEnabled && <Tag className="ms-2">job disabled</Tag>}</div>
                  {t.name && <div className="text-xs text-gray-500">{t.name}</div>}
                </div>
              ),
            },
            {
              title: "When", key: "when", width: 220,
              render: (_, t) => <div><div>{t.description}</div><div className="text-xs text-gray-500 etl-mono">{t.cron} · {t.timezone}</div></div>,
            },
            { title: "Status", dataIndex: "status", width: 110, render: (v, t) => <Space direction="vertical" size={2}><ScheduleStatusTag status={v} />{t.ended && <Tag className="m-0">ended</Tag>}</Space> },
            {
              title: "Previous run", key: "prev", width: 200,
              render: (_, t) => t.lastExecution ? (
                <Link to={`${all_routes.etlHistory}?execution=${t.lastExecution.id}`}>
                  <Space size={4}><RunStatusTag status={t.lastExecution.status} /><span className="text-xs">{fmtTime(t.lastRunAt)}</span></Space>
                </Link>
              ) : <span className="text-gray-400">—</span>,
            },
            {
              title: "Next run", key: "next", width: 200,
              render: (_, t) => t.nextRunAt
                ? <Tooltip title={(t.upcoming || []).map((u: string) => fmtTime(u)).join(" · ")}><div>{fmtTime(t.nextRunAt)}<div className="text-xs text-gray-500">{fmtRelative(t.nextRunAt)}</div></div></Tooltip>
                : <span className="text-gray-400">{t.status !== "active" ? "not scheduled" : !t.jobEnabled ? "job disabled" : "—"}</span>,
            },
            { title: "Window", key: "window", width: 170, render: (_, t) => <span className="text-xs">{t.startAt ? `from ${fmtTime(t.startAt)}` : ""}{t.endAt ? <div>until {fmtTime(t.endAt)}</div> : ""}{!t.startAt && !t.endAt && "—"}</span> },
            { title: "Missed runs", dataIndex: "missedPolicy", width: 120, render: (v, t) => <Tooltip title={`A run more than ${t.missedGraceSec} s late (queue or worker down) is ${v === "skip" ? "skipped" : "run once"}`}><Tag className="m-0">{v === "skip" ? "skip" : "run once"}</Tag></Tooltip> },
            {
              title: "", key: "actions", fixed: "right", width: 200,
              render: (_, t) => canManage && (
                <Space size={4}>
                  <Tooltip title="Run now"><Button size="small" type="primary" icon={<i className="ti ti-player-play" />} disabled={!t.jobEnabled} onClick={() => action(t, "run")} /></Tooltip>
                  {t.status === "active"
                    ? <Tooltip title="Pause"><Button size="small" icon={<i className="ti ti-player-pause" />} onClick={() => action(t, "pause")} /></Tooltip>
                    : <Tooltip title="Resume"><Button size="small" icon={<i className="ti ti-player-track-next" />} onClick={() => action(t, "resume")} /></Tooltip>}
                  {t.status !== "disabled" && <Tooltip title="Disable"><Button size="small" icon={<i className="ti ti-ban" />} onClick={() => action(t, "disable")} /></Tooltip>}
                  <Tooltip title="Edit"><Button size="small" icon={<i className="ti ti-edit" />} onClick={() => setEditing(t)} /></Tooltip>
                  <Popconfirm title="Delete this schedule?" okButtonProps={{ danger: true }} onConfirm={() => del(t)}>
                    <Button size="small" danger icon={<i className="ti ti-trash" />} />
                  </Popconfirm>
                </Space>
              ),
            },
          ]}
        />
      </div>
      {editing && <TriggerEditor trigger={editing} jobs={jobs.data?.etlJobs || []} onClose={(saved) => { setEditing(null); if (saved) triggers.refetch(); }} />}
      <FileTriggers jobs={jobs.data?.etlJobs || []} jobFilter={jobFilter} canManage={canManage} />
    </EtlShell>
  );
}

function TriggerEditor({ trigger, jobs, onClose }: { trigger: any; jobs: any[]; onClose: (saved: boolean) => void }) {
  const [form] = Form.useForm();
  const [save, saving] = useMutation(ETL_SAVE_TRIGGER);
  const defaults = useQuery(ETL_CREATION_DEFAULTS, { skip: !!trigger.id, fetchPolicy: "network-only" });
  const [preview, previewQ] = useLazyQuery(ETL_SCHEDULE_PREVIEW, { fetchPolicy: "network-only" });
  const values = Form.useWatch([], form);
  const preset = Form.useWatch("preset", form);
  const tzList = useMemo(timezones, []);
  const defaultTimezone = defaults.data?.etlCreationDefaults?.timezone;
  useEffect(() => {
    if (!trigger.id && defaultTimezone && !form.isFieldTouched("timezone")) form.setFieldValue("timezone", defaultTimezone);
  }, [defaultTimezone, form, trigger.id]);

  const initial = {
    jobId: trigger.jobId, name: trigger.name || "", preset: trigger.preset || "daily", cron: trigger.customCron || "",
    minute: trigger.minute ?? 0, hour: trigger.hour ?? 2, weekday: trigger.weekday ?? 1, dayOfMonth: trigger.dayOfMonth ?? 1,
    timezone: trigger.timezone || browserTz(), startAt: trigger.startAt ? dayjs(trigger.startAt) : null, endAt: trigger.endAt ? dayjs(trigger.endAt) : null,
    missedPolicy: trigger.missedPolicy || "run_once", missedGraceSec: trigger.missedGraceSec ?? 300, status: trigger.status || "active",
  };

  const input = (v: any) => ({
    ...v, cron: v?.preset === "cron" ? v.cron : undefined,
    startAt: v?.startAt ? dayjs(v.startAt).toISOString() : null, endAt: v?.endAt ? dayjs(v.endAt).toISOString() : null,
  });

  // Live preview of the next run times (server computes them with the same cron library as BullMQ).
  useEffect(() => {
    if (!values?.preset || !values?.timezone) return;
    const t = setTimeout(() => preview({ variables: { input: input(values) } }), 350);
    return () => clearTimeout(t);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [JSON.stringify(values)]);

  const submit = async () => {
    const v = await form.validateFields();
    try {
      const { data } = await save({ variables: { input: { ...input(v), id: trigger.id } } });
      if (data.etlSaveTrigger.warning) message.warning(data.etlSaveTrigger.warning);
      else message.success(trigger.id ? "Schedule updated" : "Schedule created");
      onClose(true);
    } catch (e) {
      message.error(gqlError(e));
    }
  };

  const p = previewQ.data?.etlSchedulePreview;
  const previewError = previewQ.error ? gqlError(previewQ.error) : null;
  return (
    <Modal open width={760} title={trigger.id ? "Edit schedule" : "New schedule"} okText="Save" onOk={submit} confirmLoading={saving.loading} okButtonProps={{ disabled: !trigger.id && !defaults.data }} onCancel={() => onClose(false)} destroyOnHidden maskClosable={false}>
      {!trigger.id && defaults.error && <Alert type="error" showIcon message="ETL creation defaults could not be loaded" action={<Button onClick={() => defaults.refetch()}>Retry</Button>} />}
      <Form form={form} layout="vertical" initialValues={initial} preserve={false} className="mt-2">
        <Row gutter={12}>
          <Col span={14}>
            <Form.Item name="jobId" label="Job" rules={[{ required: true, message: "Select a job" }]}>
              <Select disabled={!!trigger.id} showSearch optionFilterProp="label" options={jobs.map((j) => ({ value: j.id, label: `${j.name}${j.enabled ? "" : " (disabled)"}` }))} />
            </Form.Item>
          </Col>
          <Col span={10}><Form.Item name="name" label="Name (optional)" rules={[{ max: 150 }]}><Input placeholder="e.g. business hours" /></Form.Item></Col>
        </Row>
        <Row gutter={12}>
          <Col span={8}><Form.Item name="preset" label="Repeat"><Select options={PRESETS} /></Form.Item></Col>
          {preset === "cron" && <Col span={16}><Form.Item name="cron" label="Cron expression" tooltip="5 fields: minute hour day-of-month month weekday (6 fields: seconds first)" rules={[{ required: true }]}><Input className="etl-mono" placeholder="*/10 6-20 * * 1-5" /></Form.Item></Col>}
          {["hourly", "daily", "weekly", "monthly"].includes(preset) && <Col span={4}><Form.Item name="minute" label="Minute"><InputNumber min={0} max={59} className="w-100" /></Form.Item></Col>}
          {["daily", "weekly", "monthly"].includes(preset) && <Col span={4}><Form.Item name="hour" label="Hour"><InputNumber min={0} max={23} className="w-100" /></Form.Item></Col>}
          {preset === "weekly" && <Col span={8}><Form.Item name="weekday" label="Day"><Select options={WEEKDAYS.map((d, i) => ({ value: i, label: d }))} /></Form.Item></Col>}
          {preset === "monthly" && <Col span={6}><Form.Item name="dayOfMonth" label="Day of month" tooltip="1–28 (exists in every month)"><InputNumber min={1} max={28} className="w-100" /></Form.Item></Col>}
        </Row>
        <Row gutter={12}>
          <Col span={10}><Form.Item name="timezone" label="Time zone" rules={[{ required: true }]}><Select showSearch options={tzList.map((z) => ({ value: z, label: z }))} /></Form.Item></Col>
          <Col span={7}><Form.Item name="startAt" label="Start (optional)"><DatePicker showTime className="w-100" /></Form.Item></Col>
          <Col span={7}><Form.Item name="endAt" label="End (optional)"><DatePicker showTime className="w-100" /></Form.Item></Col>
        </Row>
        <Row gutter={12}>
          <Col span={10}>
            <Form.Item name="missedPolicy" label="Missed run (queue / worker was down)">
              <Select options={[{ value: "run_once", label: "Run once when back" }, { value: "skip", label: "Skip it" }]} />
            </Form.Item>
          </Col>
          <Col span={7}><Form.Item name="missedGraceSec" label="Late after (s)" tooltip="A run that starts later than this is 'missed'"><InputNumber min={1} max={604800} className="w-100" /></Form.Item></Col>
          {!trigger.id && <Col span={7}><Form.Item name="status" label="Start as"><Select options={[{ value: "active", label: "Active" }, { value: "paused", label: "Paused" }]} /></Form.Item></Col>}
        </Row>
      </Form>
      <div className="etl-card p-2 px-3" style={{ background: "#f8fafc" }}>
        <div className="etl-section-title">Next runs</div>
        {previewError ? <div className="text-red-600 text-sm">{previewError}</div> : p ? (
          <div className="text-sm">
            <div className="mb-1">{p.description} <span className="text-xs text-gray-500 etl-mono">({p.pattern}, {p.timezone})</span></div>
            {p.upcoming.length ? p.upcoming.map((u: string) => <div key={u} className="text-xs">{fmtTime(u)} <span className="text-gray-500">your time · {dayjs(u).toISOString().replace(".000Z", "Z")} UTC</span></div>)
              : <div className="text-xs text-gray-500">No runs in the selected window</div>}
          </div>
        ) : <div className="text-xs text-gray-500">…</div>}
      </div>
    </Modal>
  );
}
