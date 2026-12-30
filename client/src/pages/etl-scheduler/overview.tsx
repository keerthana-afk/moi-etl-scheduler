import { useState } from "react";
import { useQuery } from "@apollo/client";
import { Alert, Button, Col, DatePicker, Grid, Row, Select, Space, Statistic, Table, Tag, Typography } from "antd";
import ReactApexChart from "react-apexcharts";
import { Link } from "react-router-dom";
import dayjs from "dayjs";
import { ETL_CAN_MANAGE_SETTINGS, ETL_HEALTH, ETL_OVERVIEW, ETL_PROJECTS } from "../../core/data/queries/etl";
import EtlShell, { gqlError } from "./etl-shell";
import { ETL_MODULES } from "./modules";
import { all_routes } from "../../feature-module/router/all_routes";
import { RunStatusTag, TriggerTypeTag, fmtDuration, fmtTime } from "./common";

const statusSeries = [
  { key: "success", label: "Successful", color: "#11785e" },
  { key: "failed", label: "Failed", color: "#c83d50" },
  { key: "timeout", label: "Timed out", color: "#dd8028" },
  { key: "skipped", label: "Skipped", color: "#5776a3" },
  { key: "cancelled", label: "Cancelled", color: "#87949f" },
];
const scheduleKinds = {
  job: { label: "Job schedule", route: all_routes.etlTriggers },
  folder_scan: { label: "Folder scan", route: all_routes.etlTriggers },
  workflow: { label: "Workflow", route: all_routes.etlWorkflows },
};
const healthStyle: Record<string, { color: string; label: string }> = {
  ok: { color: "green", label: "Online" }, warning: { color: "orange", label: "Degraded" },
  error: { color: "red", label: "Offline" }, not_configured: { color: "default", label: "Unavailable" },
};
const navigation = ["projects", "workspace", "connections", "files", "jobs", "triggers", "workflows", "history", "agents"];
const historyLink = all_routes.etlHistory;

const runColumns = [
  { title: "Run", dataIndex: "id", width: 62, render: (id: number) => <Link to={`${historyLink}?execution=${id}`}>#{id}</Link> },
  { title: "Job / script", key: "job", render: (_: unknown, row: any) => <span style={{ overflowWrap: "anywhere" }}>
    {row.jobName || row.scriptName || "Workflow step"}
  </span> },
  { title: "Project", dataIndex: "projectName", render: (name: string) => name || "Shared" },
  { title: "Trigger", dataIndex: "triggerType", render: (type: string) => <TriggerTypeTag type={type} /> },
  { title: "Status", dataIndex: "status", width: 86, render: (status: string) => <RunStatusTag status={status} /> },
  { title: "Queued", dataIndex: "queuedAt", render: (date: string) => date ? fmtTime(date) : "—" },
  { title: "Duration", dataIndex: "durationMs", render: (value: number) => fmtDuration(value) },
];

export default function EtlOverview() {
  const compact = Grid.useBreakpoint().sm === false;
  const [projectId, selectProject] = useState<number>();
  const [dates, setDates] = useState<[dayjs.Dayjs, dayjs.Dayjs]>(() => [dayjs().subtract(6, "day"), dayjs()]);
  const overview = useQuery(ETL_OVERVIEW, {
    variables: { projectId, from: dates[0].format("YYYY-MM-DD"), to: dates[1].format("YYYY-MM-DD") },
    fetchPolicy: "network-only", pollInterval: 30000,
  });
  const projects = useQuery(ETL_PROJECTS);
  const health = useQuery(ETL_HEALTH, { fetchPolicy: "network-only", pollInterval: 60000 });
  const settingsAccess = useQuery(ETL_CAN_MANAGE_SETTINGS);
  const o = overview.data?.etlOverview;
  const h = health.data?.etlHealth;
  const projectOptions = (projects.data?.etlProjects || []).map((project: any) => ({ label: project.name, value: project.id }));
  const schedules = o?.schedules;
  const statuses = statusSeries.filter(({ key }) => o?.status[key]);
  const trend = o?.trend || [];
  const liveColumns = runColumns.filter(({ title }) => ["Run", "Job / script", "Status", ...(compact ? [] : ["Queued"])].includes(title));
  const recentColumns = compact ? liveColumns : runColumns;
  const kpis = [
    ["Projects", o?.projects], ["Scripts", o?.scripts], ["ETL jobs", o?.jobs],
    ["Active schedules", schedules && schedules.job + schedules.folder_scan + schedules.workflow],
    ["Successful runs", o?.status.success], ["Failed runs", o && o.status.failed + o.status.timeout],
  ];

  return <EtlShell title="Overview" fluidOnMobile actions={<Button icon={<i className="ti ti-refresh" />} loading={overview.loading || health.loading}
    onClick={() => { void overview.refetch(); void health.refetch(); }}>Refresh</Button>}>
    <div className="etl-card p-3 mb-3">
      <div className="d-flex flex-wrap align-items-center gap-3">
        <Select aria-label="Filter by project" placeholder="All projects" allowClear value={projectId} onChange={selectProject}
          options={projectOptions} style={{ width: 220, maxWidth: "100%" }} />
        <DatePicker.RangePicker aria-label="Execution date range" value={dates} allowClear={false} style={{ maxWidth: "100%" }}
          onChange={(value) => { if (value?.[0] && value[1]) setDates([value[0], value[1]]); }}
          disabledDate={(date, info) => !!info.from && Math.abs(date.diff(info.from, "day")) >= 90} />
        <Typography.Text type="secondary">The date range uses UTC. Inventory and upcoming schedules show the current state.</Typography.Text>
      </div>
    </div>
    {(overview.error || projects.error) && <Alert className="mb-3" type="error" showIcon message={gqlError(overview.error || projects.error)} />}
    <Row gutter={[12, 12]} className="mb-3">
      {kpis.map(([label, value]) => <Col key={label} xs={12} md={8} xl={4}>
        <div className="etl-card p-3 h-100">
          <Statistic title={label} value={value ?? "—"} />
          {label === "Active schedules" && schedules && <Typography.Text type="secondary">
            {schedules.job} jobs · {schedules.folder_scan} scans · {schedules.workflow} workflows
          </Typography.Text>}
          {label === "Failed runs" && <Typography.Text type="secondary">Includes timeouts</Typography.Text>}
        </div>
      </Col>)}
    </Row>
    <Row gutter={[12, 12]} className="mb-3">
      <Col xs={24} xl={9}>
        <div className="etl-card p-3 h-100">
          <h3 className="etl-section-title">Execution status</h3>
          {statuses.length ? <ReactApexChart type="donut" height={248}
            series={statuses.map(({ key }) => o.status[key])}
            options={{ labels: statuses.map(({ label }) => label), colors: statuses.map(({ color }) => color),
              legend: { position: "bottom" }, dataLabels: { enabled: false }, chart: { toolbar: { show: false } } }} />
            : <Typography.Text type="secondary">{overview.loading ? "Loading runs…" : "No completed runs in this date range."}</Typography.Text>}
        </div>
      </Col>
      <Col xs={24} xl={15}>
        <div className="etl-card p-3 h-100">
          <h3 className="etl-section-title">Execution trend</h3>
          {trend.length > 0 && <ReactApexChart type="area" height={248} series={[
            { name: "Successful", data: trend.map((item: any) => item.success) },
            { name: "Failed or timed out", data: trend.map((item: any) => item.failed + item.timeout) },
          ]} options={{
            chart: { toolbar: { show: false }, zoom: { enabled: false } },
            colors: ["#11785e", "#c83d50"], dataLabels: { enabled: false }, stroke: { curve: "straight", width: 2 },
            xaxis: { categories: trend.map((item: any) => item.date), tickAmount: 6,
              labels: { formatter: (date: string) => dayjs(date).format("DD MMM") } },
            yaxis: { min: 0, forceNiceScale: true, decimalsInFloat: 0 },
          }} />}
        </div>
      </Col>
    </Row>
    <Row gutter={[12, 12]} className="mb-3">
      <Col xs={24} xl={12}>
        <div className="etl-card p-3 h-100">
          <h3 className="etl-section-title">Running and queued</h3>
          <Space className="mb-2"><Tag color="processing">{o?.live.running ?? "—"} running</Tag><Tag>{o?.live.queued ?? "—"} queued</Tag></Space>
          <Table size="small" rowKey="id" pagination={false} scroll={compact ? undefined : { x: 460 }} loading={overview.loading && !o}
            tableLayout={compact ? "fixed" : undefined} dataSource={o?.active || []} locale={{ emptyText: "No running or queued jobs" }} columns={liveColumns} />
        </div>
      </Col>
      <Col xs={24} xl={12}>
        <div className="etl-card p-3 h-100">
          <h3 className="etl-section-title">Upcoming schedules</h3>
          <Table size="small" rowKey={(row: any) => `${row.kind}-${row.id}`} pagination={false} scroll={compact ? undefined : { x: 470 }}
            dataSource={o?.upcoming || []} loading={overview.loading && !o} locale={{ emptyText: "No upcoming schedules" }}
            columns={[
              { title: "Name", dataIndex: "name", render: (name, row: any) => <Link to={scheduleKinds[row.kind as keyof typeof scheduleKinds].route}>{name}</Link> },
              { title: "Type", dataIndex: "kind", render: (kind: keyof typeof scheduleKinds) => <Tag>{scheduleKinds[kind].label}</Tag> },
              { title: "Next run", dataIndex: "nextRunAt", render: (date, row: any) => <>
                {dayjs(date).toDate().toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short", timeZone: row.timezone })}
                <br /><Typography.Text type="secondary">{row.timezone}</Typography.Text>
              </> },
            ]} />
        </div>
      </Col>
    </Row>
    <div className="etl-card p-3 mb-3">
      <div className="d-flex justify-content-between align-items-start flex-wrap gap-2 mb-2">
        <div><h3 className="etl-section-title">Recent executions</h3>
          {o && <Typography.Text type="secondary">{o.folderScans} folder scans in this date range. Scans are tracked separately from ETL run totals.</Typography.Text>}
        </div>
        <Link to={historyLink}>Execution history</Link>
      </div>
      <Table size="small" rowKey="id" pagination={false} tableLayout={compact ? "fixed" : undefined}
        scroll={compact ? undefined : { x: 800 }} dataSource={o?.recent || []} columns={recentColumns}
        loading={overview.loading && !o} locale={{ emptyText: "No executions in this date range" }} />
    </div>
    <Row gutter={[12, 12]}>
      <Col xs={24} lg={12}>
        <div className="etl-card p-3 h-100">
          <h3 className="etl-section-title">System health</h3>
          <Space wrap size={[4, 8]}>
            {h?.status === "disabled" && <Tag>Scheduler disabled</Tag>}
            {(h?.checks || []).map((check: any) => {
              const indicator = healthStyle[check.status] || healthStyle.not_configured;
              return <Tag key={check.key} color={indicator.color}>{check.label} · {indicator.label}</Tag>;
            })}
            {!h && <Typography.Text type="secondary">{health.loading ? "Checking…" : "Health unavailable"}</Typography.Text>}
          </Space>
          {settingsAccess.data?.etlCanManageSettings === true && <div className="mt-2"><Link to={all_routes.etlSettings}>Diagnostics in Settings</Link></div>}
        </div>
      </Col>
      <Col xs={24} lg={12}>
        <div className="etl-card p-3 h-100">
          <h3 className="etl-section-title">Quick links</h3>
          <Space wrap>{ETL_MODULES.filter((module) => navigation.includes(module.key)).map((module) =>
            <Link key={module.key} to={module.route}><Button icon={<i className={`ti ti-${module.icon}`} />}>{module.title}</Button></Link>)}</Space>
        </div>
      </Col>
    </Row>
  </EtlShell>;
}
