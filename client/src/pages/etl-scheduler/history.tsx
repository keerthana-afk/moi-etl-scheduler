import { useState } from "react";
import { useMutation, useQuery } from "@apollo/client";
import { Alert, Button, DatePicker, Descriptions, Drawer, Modal, Select, Space, Table, Tag, Tooltip, message } from "antd";
import { useSearchParams } from "react-router-dom";
import { ETL_EXECUTION, ETL_EXECUTIONS_SEARCH, ETL_JOBS, ETL_PROJECTS, ETL_RETRY_EXECUTION } from "../../core/data/queries/etl";
import EtlShell, { PhaseTag, gqlError, useEtlCanManage } from "./etl-shell";
import RunConsole from "./workspace/run-console";
import {
  ModeTag, RUN_STATUSES, RunStatusTag, TRIGGER_LABEL, TriggerTypeTag, fmtCount, fmtDuration, fmtRelative, fmtTime,
} from "./common";

// Execution history of jobs (and test runs): filters, paging, live log, retry and cancel.
export default function EtlHistory() {
  const canManage = useEtlCanManage();
  const [params, setParams] = useSearchParams();
  const [filter, setFilter] = useState<any>({
    jobId: params.get("job") ? Number(params.get("job")) : undefined, status: [], triggerType: [], projectId: undefined, range: null, jobsOnly: true,
  });
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(25);
  const openId = params.get("execution") ? Number(params.get("execution")) : null;
  const vars = {
    filter: {
      jobId: filter.jobId, projectId: filter.projectId, status: filter.status, triggerType: filter.triggerType, jobsOnly: filter.jobsOnly,
      from: filter.range?.[0]?.startOf("day").toISOString(), to: filter.range?.[1]?.endOf("day").toISOString(), page, pageSize,
    },
  };
  const q = useQuery(ETL_EXECUTIONS_SEARCH, { variables: vars, fetchPolicy: "network-only", pollInterval: 5000 });
  const jobs = useQuery(ETL_JOBS, { fetchPolicy: "cache-and-network" });
  const projects = useQuery(ETL_PROJECTS, { fetchPolicy: "cache-and-network" });
  const [retry] = useMutation(ETL_RETRY_EXECUTION);
  const result = q.data?.etlExecutionsSearch;
  const rows: any[] = result?.rows || [];
  const set = (patch: any) => { setFilter((f: any) => ({ ...f, ...patch })); setPage(1); };
  const open = (id: number | null) => {
    const next = new URLSearchParams(params);
    if (id) next.set("execution", String(id)); else next.delete("execution");
    setParams(next);
  };

  const doRetry = async (e: any) => {
    const go = async (confirmUnsafe: boolean) => {
      try {
        const { data } = await retry({ variables: { id: e.id, confirmUnsafe } });
        message.success(`Retry queued as run #${data.etlRetryExecution.id}`);
        open(data.etlRetryExecution.id);
        q.refetch();
      } catch (x) {
        const msg = gqlError(x);
        if (/append|execution may have written data/i.test(msg) && !confirmUnsafe) {
          Modal.confirm({
            title: "Run this job again?", content: msg, okText: "Retry anyway", okButtonProps: { danger: true },
            onOk: () => go(true),
          });
        } else message.error(msg);
      }
    };
    await go(false);
  };

  // Details of the open execution (also when it is not on the current page, e.g. opened from a link).
  const detail = useQuery(ETL_EXECUTION, { variables: { id: openId ?? 0 }, skip: !openId, fetchPolicy: "network-only", pollInterval: 4000 });
  const current = detail.data?.etlExecution && detail.data.etlExecution.id === openId ? detail.data.etlExecution : rows.find((r) => r.id === openId);

  return (
    <EtlShell
      title="Execution History"
      badge={<PhaseTag status="available" phase={3} />}
      actions={<Button icon={<i className="ti ti-refresh" />} onClick={() => q.refetch()} loading={q.loading} />}
    >
      <div className="etl-card p-2 px-3 mb-3">
        <Space wrap>
          <Select allowClear placeholder="Project" style={{ width: 170 }} value={filter.projectId} onChange={(v) => set({ projectId: v })}
            options={(projects.data?.etlProjects || []).map((p: any) => ({ value: p.id, label: p.name }))} />
          <Select allowClear showSearch optionFilterProp="label" placeholder="Job" style={{ width: 220 }} value={filter.jobId}
            onChange={(v) => { set({ jobId: v }); const n = new URLSearchParams(params); if (v) n.set("job", String(v)); else n.delete("job"); setParams(n); }}
            options={(jobs.data?.etlJobs || []).map((j: any) => ({ value: j.id, label: j.name }))} />
          <Select mode="multiple" allowClear placeholder="Status" style={{ minWidth: 180 }} value={filter.status} onChange={(v) => set({ status: v })}
            options={RUN_STATUSES.map((s) => ({ value: s, label: s === "timeout" ? "Timed out" : s[0].toUpperCase() + s.slice(1) }))} maxTagCount="responsive" />
          <Select mode="multiple" allowClear placeholder="Trigger" style={{ minWidth: 160 }} value={filter.triggerType} onChange={(v) => set({ triggerType: v })}
            options={Object.entries(TRIGGER_LABEL).map(([value, label]) => ({ value, label }))} maxTagCount="responsive" />
          <DatePicker.RangePicker value={filter.range} onChange={(v) => set({ range: v })} />
          <Select style={{ width: 170 }} value={filter.jobsOnly ? "jobs" : "all"} onChange={(v) => set({ jobsOnly: v === "jobs" })}
            options={[{ value: "jobs", label: "Job runs only" }, { value: "all", label: "Job + test runs" }]} />
        </Space>
      </div>
      {q.error && <Alert className="mb-3" type="error" showIcon message={gqlError(q.error)} />}
      <div className="etl-card p-2">
        <Table
          size="small"
          rowKey="id"
          loading={q.loading && !q.data}
          dataSource={rows}
          scroll={{ x: 1650 }}
          onRow={(r) => ({ onClick: () => open(r.id), style: { cursor: "pointer" } })}
          rowClassName={(r) => (r.id === openId ? "ant-table-row-selected" : "")}
          pagination={{
            current: page, pageSize, total: result?.total || 0, showSizeChanger: true, pageSizeOptions: [25, 50, 100],
            onChange: (p, s) => { setPage(p); setPageSize(s); }, showTotal: (t) => `${t} executions`,
          }}
          columns={[
            { title: "#", dataIndex: "id", width: 70, fixed: "left" },
            {
              title: "Project / job", key: "job", width: 200, fixed: "left",
              render: (_, r) => <div><div className="font-medium">{r.jobName || <span className="text-gray-400">(test run)</span>}</div>{r.projectName && <div className="text-xs text-gray-500">{r.projectName}</div>}</div>,
            },
            { title: "Script / version", key: "script", width: 180, render: (_, r) => <span>{r.scriptName || "—"} <span className="text-xs text-gray-500">v{r.scriptVersion ?? "—"}</span></span> },
            { title: "Runtime", key: "rt", width: 150, render: (_, r) => (r.runtimeMode === "sql" ? <Tag className="m-0">SQL</Tag> : r.runtimeName ? <Space size={4}><ModeTag mode={r.runtimeMode} /><span className="text-xs">{r.runtimeName}</span></Space> : "—") },
            { title: "Trigger", key: "trigger", width: 120, render: (_, r) => <Space direction="vertical" size={0}><TriggerTypeTag type={r.triggerType} />{r.retryOf && <span className="text-xs text-gray-500">of #{r.retryOf}</span>}</Space> },
            { title: "Status", dataIndex: "status", width: 110, render: (v, r) => <Tooltip title={r.error}><span><RunStatusTag status={v} /></span></Tooltip> },
            { title: "Scheduled", dataIndex: "scheduledAt", width: 155, render: (v) => <span className="text-xs">{fmtTime(v)}</span> },
            { title: "Started", dataIndex: "startedAt", width: 155, render: (v) => <span className="text-xs">{fmtTime(v)}</span> },
            { title: "Finished", dataIndex: "finishedAt", width: 155, render: (v) => <span className="text-xs">{fmtTime(v)}</span> },
            { title: "Duration", dataIndex: "durationMs", width: 90, render: (v) => fmtDuration(v) },
            { title: "Attempt", key: "attempt", width: 80, render: (_, r) => (r.maxAttempts > 1 ? `${r.attempt}/${r.maxAttempts}` : r.attempt || "—") },
            { title: "Extracted", dataIndex: "rowsRead", width: 90, align: "right", render: fmtCount },
            { title: "Inserted", dataIndex: "rowsInserted", width: 85, align: "right", render: fmtCount },
            { title: "Updated", dataIndex: "rowsUpdated", width: 85, align: "right", render: fmtCount },
            { title: "Failed", dataIndex: "rowsFailed", width: 75, align: "right", render: (v) => (v ? <span className="text-red-600">{fmtCount(v)}</span> : fmtCount(v)) },
            {
              title: "", key: "act", width: 90, fixed: "right",
              render: (_, r) => canManage && r.jobId && r.triggerType !== "file-scan" && ["failed", "timeout", "cancelled", "skipped"].includes(r.status) && (
                <Button size="small" icon={<i className="ti ti-refresh" />} onClick={(ev) => { ev.stopPropagation(); doRetry(r); }}>Retry</Button>
              ),
            },
          ]}
        />
      </div>

      <Drawer open={!!openId} width={Math.min(1000, window.innerWidth - 40)} onClose={() => open(null)} title={openId ? `Execution #${openId}` : ""} destroyOnHidden
        extra={current && canManage && current.jobId && current.triggerType !== "file-scan" && ["failed", "timeout", "cancelled", "skipped"].includes(current.status) && <Button icon={<i className="ti ti-refresh" />} onClick={() => doRetry(current)}>Retry</Button>}>
        {current && (
          <Descriptions size="small" column={3} bordered className="mb-3">
            <Descriptions.Item label="Job">{current.jobName || "(test run)"}</Descriptions.Item>
            <Descriptions.Item label="Script">{current.scriptName} v{current.scriptVersion}</Descriptions.Item>
            <Descriptions.Item label="Trigger"><TriggerTypeTag type={current.triggerType} />{current.triggerName && <span className="text-xs ms-1">{current.triggerName}</span>}</Descriptions.Item>
            <Descriptions.Item label="Scheduled">{fmtTime(current.scheduledAt)}</Descriptions.Item>
            <Descriptions.Item label="Queued">{fmtTime(current.queuedAt)}</Descriptions.Item>
            <Descriptions.Item label="Attempt">{current.attempt}{current.maxAttempts > 1 ? ` of ${current.maxAttempts}` : ""}</Descriptions.Item>
            <Descriptions.Item label="Records" span={3}>
              extracted {fmtCount(current.rowsRead)} · inserted {fmtCount(current.rowsInserted)} · updated {fmtCount(current.rowsUpdated)} · failed {fmtCount(current.rowsFailed)}
              <span className="text-xs text-gray-500 ms-2">(scripts report counts with a stdout line <code>ETL_METRICS {"{"}"extracted":…{"}"}</code>)</span>
            </Descriptions.Item>
          </Descriptions>
        )}
        {openId && <RunConsole executionId={openId} canManage={canManage} onFinished={() => q.refetch()} />}
        {current?.status === "queued" && (
          <div className="text-xs text-gray-500 mt-2">Queued {fmtRelative(current.queuedAt)}: waits for a free worker slot, the previous run of this job, a busy target table, or a retry delay.</div>
        )}
      </Drawer>
    </EtlShell>
  );
}
