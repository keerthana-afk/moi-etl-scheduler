import { useRef, useState } from "react";
import { gql, useMutation, useQuery } from "@apollo/client";
import { Alert, Button, Checkbox, Drawer, Input, InputNumber, Select, Space, Tabs, Tag, message } from "antd";
import { Background, Controls, ReactFlow } from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import { ETL_AGENTS, ETL_CONNECTIONS, ETL_JOBS, ETL_PROJECTS, ETL_SCRIPTS } from "../../core/data/queries/etl";
import { FILE_TRIGGERS, STORAGE_LOCATIONS } from "../../core/data/queries/etl-files";
import EtlShell, { gqlError, useEtlCanManage } from "./etl-shell";
import { fmtDuration, fmtTime, RunStatusTag } from "./common";
import RunConsole from "./workspace/run-console";
import { workflowGraph } from "./workflow-graph";
import { CHECK, TransferEditor } from "./workflow-transfer";

const WORKFLOWS = gql("query WorkflowDefinitions { etlWorkflows }");
const RUNS = gql("query WorkflowRuns($id: Int!) { etlWorkflowRuns(id: $id) }");
const RUN = gql("query WorkflowRun($id: Int!) { etlWorkflowRun(id: $id) }");
const SAVE = gql("mutation SaveWorkflow($input: JSON!) { etlSaveWorkflow(input: $input) }");
const START = gql("mutation StartWorkflow($id: Int!) { etlRunWorkflow(id: $id) }");
const CANCEL = gql("mutation CancelWorkflow($id: Int!) { etlCancelWorkflow(id: $id) }");
const RETRY = gql("mutation RetryWorkflowStep($id: Int!, $step: String!) { etlRetryWorkflowStep(id: $id, step: $step) }");

const kinds = {
  job: "Existing ETL job", script: "Published script or SQL", transfer: "Database transfer",
  import: "CSV or Excel import", validate: "Validate file", archive: "Archive file",
};
const choices = (values: string[]) => values.map((value) => ({ value, label: value }));
const names = (rows: any[]) => rows.map((row) => ({ value: row.id, label: row.name }));
const active = ["queued", "running", "cancelling"];
type Kind = keyof typeof kinds;
interface Step { id: string; kind: Kind; name: string; x: number; y: number; timeoutSec: number; retries: number; jobId?: number; scriptId?: number; config: any }
interface Edge { from: string; to: string; when: string }
export interface Definition { id?: number; projectId?: number; name: string; enabled: boolean; cron?: string; timezone?: string; fileTriggerId?: number; nodes: Step[]; edges: Edge[] }
const empty = (): Definition => ({ enabled: true, name: "", timezone: Intl.DateTimeFormat().resolvedOptions().timeZone, nodes: [], edges: [] });
const edgeId = (edge: Edge) => edge.from + ":" + edge.to;

function transferIssue(draft: Definition) {
  const seen = new Set<string>();
  for (const step of draft.nodes) {
    if (seen.has(step.id)) return "Duplicate step ID. Reopen the saved workflow before running.";
    seen.add(step.id);
    if (step.kind !== "transfer") continue;
    const targets = step.config.destinations ?? [];
    if (!targets.length) return step.name + " needs a destination.";
    for (const [i, target] of targets.entries()) {
      const location = step.name + " · Destination " + (i + 1);
      if (!target.sources?.length || target.sources.some((f: any) => !f.connectionId || !f.table?.trim()))
        return location + " needs a source connection and relation.";
      if (!target.connectionId || !target.table?.trim()) return location + " needs a destination connection and table.";
      const upsert = ["upsert", "incremental-upsert"].includes(target.strategy);
      if (upsert && !target.keys?.length) return location + " needs an upsert key.";
      for (const feed of target.sources) {
        if (!feed.mapping?.length || feed.mapping.some((m: any) => !m.source?.trim() || !m.target?.trim()))
          return location + " needs complete column mappings.";
        if (upsert && target.keys.some((key: string) => !feed.mapping.some((m: any) => m.target === key)))
          return location + " needs mappings for all upsert keys.";
        if (["incremental", "incremental-upsert"].includes(target.strategy) && !feed.watermark?.column)
          return location + " needs a watermark.";
      }
    }
  }
  return "";
}

function JsonSettings({ value, label, update }: { value: unknown; label: string; update: (value: any) => void }) {
  const [text, setText] = useState(JSON.stringify(value, null, 2));
  const [invalid, setInvalid] = useState(false);
  return <label className="w-full">{label}
    <Input.TextArea rows={5} value={text} status={invalid ? "error" : undefined} onChange={(e) => {
      setText(e.target.value);
      try { update(JSON.parse(e.target.value)); setInvalid(false); } catch { setInvalid(true); }
    }} />
    {invalid && <span role="alert">Enter valid JSON to apply this change.</span>}
  </label>;
}

export default function EtlWorkflows() {
  const canManage = useEtlCanManage();
  const [draft, setDraft] = useState<Definition>(empty);
  const [selected, setSelected] = useState<string>();
  const [selectedEdge, setSelectedEdge] = useState<string>();
  const [baseline, setBaseline] = useState(draft);
  const changed = JSON.stringify(draft) !== JSON.stringify(baseline);
  const [stage, setStage] = useState(0);
  const launching = useRef(false);
  const [runError, setRunError] = useState("");
  const [tab, setTab] = useState("builder");
  const [runId, setRunId] = useState<number>();
  const [logs, setLogs] = useState<number>();
  const definitions = useQuery(WORKFLOWS, { fetchPolicy: "cache-and-network" });
  const projects = useQuery(ETL_PROJECTS);
  const jobs = useQuery(ETL_JOBS, { variables: { projectId: draft.projectId }, skip: !draft.projectId });
  const agents = useQuery(ETL_AGENTS);
  const scripts = useQuery(ETL_SCRIPTS, { variables: { projectId: draft.projectId }, skip: !draft.projectId });
  const connections = useQuery(ETL_CONNECTIONS, { variables: { projectId: draft.projectId }, skip: !draft.projectId });
  const files = useQuery(FILE_TRIGGERS);
  const locations = useQuery(STORAGE_LOCATIONS);
  const [auto, setAuto] = useState(true);
  const [checking, setChecking] = useState(false);
  const runs = useQuery(RUNS, { variables: { id: draft.id }, skip: !draft.id, pollInterval: 3500 });
  const shownId = runId ?? (tab === "builder" ? runs.data?.etlWorkflowRuns?.[0]?.id : undefined);
  const run = useQuery(RUN, { variables: { id: shownId }, skip: !shownId, pollInterval: 2200 });
  const [save, saving] = useMutation(SAVE);
  const [start, starting] = useMutation(START);
  const [cancel, cancelling] = useMutation(CANCEL);
  const [retry, retrying] = useMutation(RETRY);
  const [notice, context] = message.useMessage();
  const node = draft.nodes.find((item) => item.id === selected);
  const edge = draft.edges.find((item) => edgeId(item) === selectedEdge);
  const data = run.data?.etlWorkflowRun;
  const scoped = (rows: any[], allowGlobal = false) => rows.filter((row) => row.projectId === draft.projectId || (allowGlobal && row.projectId == null));
  const conns = scoped(connections.data?.etlConnections || [], true);

  const invalid = transferIssue(draft);
  const running = runs.data?.etlWorkflowRuns?.find((row: any) => active.includes(row.status));
  const reason = invalid || (!draft.id ? "Save this workflow before running it." :
    changed ? "Unsaved changes. Save or reopen the saved workflow to run it." :
    !draft.enabled ? "Enable this workflow and save it before running." :
    !draft.nodes.length ? "Add a workflow step." :
    draft.nodes.some(n => ["validate", "archive", "import"].includes(n.kind) && !n.config.key) ?
      "This workflow requires an incoming file event." :
    running ? "Run #" + running.id + " is already " + running.status + "." :
    checking ? "Checking connections and mappings…" : starting.loading ? "Starting workflow…" : "");
  const graph = workflowGraph(draft, conns, !changed && data?.id === shownId ? data : undefined, selected, selectedEdge, auto);
  const change = (value: Partial<Definition>) => { setRunError(""); setDraft((prev) => ({ ...prev, ...value })); };
  const open = (value: Definition) => {
    setAuto(true); setDraft(value); setBaseline(value); setRunError(""); setStage(0); setSelected(undefined); setSelectedEdge(undefined); setRunId(undefined); setTab("builder");
  };
  const changeStep = (value: Partial<Step>) => change({ nodes: draft.nodes.map((item) => item.id === selected ? { ...item, ...value } : item) });
  const configureStep = (value: any) => changeStep({ config: { ...node?.config, ...value } });
  const act = async (action: () => Promise<void>) => {
    try { await action(); } catch (error) { notice.error(gqlError(error)); }
  };
  const addStep = (kind: Kind) => {
    const id = "step-" + window.crypto.getRandomValues(new Uint32Array(4)).join("-");
    const index = draft.nodes.length;
    change({ nodes: [...draft.nodes, { id, kind, name: kinds[kind], x: 40 + (index % 4) * 200, y: 35 + Math.floor(index / 4) * 100, timeoutSec: 300, retries: 0, config: kind === "transfer" ? { destinations: [{ strategy: "append", sources: [{ mapping: [] }] }] } : {} }] });
    setStage(0); setSelected(id); setSelectedEdge(undefined);
  };
  const deleteStep = (id: string) => {
    change({ nodes: draft.nodes.filter((step) => step.id !== id), edges: draft.edges.filter((item) => item.from !== id && item.to !== id) });
    setSelected(undefined);
  };

  const saveDraft = () => void act(async () => {
    const result = await save({ variables: { input: draft } });
    const saved = result.data.etlSaveWorkflow;
    setDraft(saved);
    setBaseline(saved);
    setRunError("");
    await definitions.refetch();
    notice.success("Workflow saved");
  });
  const saveDisabled = !draft.projectId || !draft.name.trim() || !changed || !!invalid || checking;
  const runSaved = async () => {
    if (launching.current || reason) return;
    launching.current = true;
    setRunError("");
    setChecking(true);
    try {
      for (const step of draft.nodes.filter(n => n.kind === "transfer")) {
        const response = await run.client.query({ query: CHECK, fetchPolicy: "no-cache",
          variables: { projectId: draft.projectId, input: step.config } });
        const errors = response.data.etlWorkflowCompatibility.flatMap((entry: any) => entry.errors);
        if (errors.length) {
          setSelected(step.id);
          setStage(4);
          throw new Error(step.name + " · " + errors.join(", "));
        }
      }
      const result = await start({ variables: { id: draft.id } });
      setRunId(result.data.etlRunWorkflow.id);
      setTab("runs");
      await runs.refetch();
    } catch (error) {
      setRunError(gqlError(error));
    } finally {
      setChecking(false);
      launching.current = false;
    }
  };

  return <EtlShell title="ETL Workflows" fluidOnMobile actions={canManage && <Space wrap>
    <Button disabled={checking} onClick={() => open(empty())}>New workflow</Button>
    <Button loading={saving.loading} disabled={saveDisabled} type="primary" onClick={saveDraft}>Save workflow</Button>
    <Button loading={starting.loading || checking} disabled={!!reason} title={reason} onClick={runSaved}>Run workflow</Button>
  </Space>}>
    {context}
    <div className="etl-card etl-workflows-builder p-3">
      {canManage && (reason || runError) && <Alert showIcon className="mb-2" type={runError ? "error" : "info"} message={runError || reason} />}
      {definitions.error && <Alert type="error" message={gqlError(definitions.error)} />}
      <Select disabled={checking || saving.loading} aria-label="Existing workflow" className="w-full" placeholder="Open a workflow" value={draft.id}
        options={names(definitions.data?.etlWorkflows || [])} onChange={(id) => {
          const definition = (definitions.data?.etlWorkflows || []).find((item: Definition) => item.id === id);
          if (definition) open(definition);
        }} />
      <Tabs activeKey={tab} onChange={setTab} items={[
        { key: "builder", label: "Builder", children: <>
          <Space wrap className="mb-3">
            <Input aria-label="Workflow name" placeholder="Workflow name" value={draft.name} disabled={!canManage} onChange={(e) => change({ name: e.target.value })} />
            <Select aria-label="Project" placeholder="Project" style={{ minWidth: 180 }} options={names(projects.data?.etlProjects || [])}
              value={draft.projectId} disabled={!canManage || !!draft.id || draft.nodes.length > 0} onChange={(projectId) => change({ projectId })} />
            <Checkbox disabled={!canManage} checked={draft.enabled} onChange={(e) => change({ enabled: e.target.checked })}>Enabled</Checkbox>
            <Input aria-label="Cron schedule" placeholder="Cron schedule (optional)" value={draft.cron || ""} disabled={!canManage} onChange={(e) => change({ cron: e.target.value })} />
            <Input aria-label="Schedule time zone" placeholder="Time zone" value={draft.timezone || ""} disabled={!canManage} onChange={(e) => change({ timezone: e.target.value })} />
            <Select aria-label="File trigger" placeholder="File trigger (optional)" style={{ minWidth: 180 }} allowClear value={draft.fileTriggerId}
              disabled={!canManage} onChange={(fileTriggerId) => change({ fileTriggerId })} options={names(scoped(files.data?.etlFileTriggers || []))} />
            <Select aria-label="Add step" placeholder="Add step" style={{ minWidth: 190 }} disabled={!canManage || !draft.projectId}
              value={undefined} options={Object.entries(kinds).map(([value, label]) => ({ value, label }))} onChange={addStep} />
          </Space>
          <Space className="mb-2">
            <Checkbox checked={auto} onChange={e => setAuto(e.target.checked)}>Auto-layout</Checkbox>
            <span className="text-muted">{!changed && shownId ? "Run #" + shownId : "Configuration"} · Select a node to configure it</span>
          </Space>
          <div className="etl-workflow-canvas" style={{ height: graph.nodes.length <= 4 ? 300 : 460 }}>
            <ReactFlow key={JSON.stringify([draft.id, auto, graph.nodes.map(n => n.id)])} fitView fitViewOptions={{ padding: 0.08, maxZoom: 1.12 }} minZoom={0.08}
              nodes={graph.nodes} edges={graph.edges} nodesDraggable={canManage && !auto} nodesConnectable={canManage} deleteKeyCode={null}
              onNodesChange={(items) => {
                if (auto || !canManage) return;
                const moves = draft.nodes.flatMap((step) => items.getForNode(step.id))
                  .filter((item) => item.type === "position" && item.position);
                if (moves.length) {
                  setDraft((prev) => ({ ...prev, nodes: prev.nodes.map((step) => {
                    const move = moves.find((item) => item.id === step.id);
                    return move?.type === "position" && move.position ? { ...step, ...move.position } : step;
                  }) }));
                }
              }}
              onConnect={(connection) => {
                if (!canManage || !draft.nodes.some(n => n.id === connection.source) ||
                    !draft.nodes.some(n => n.id === connection.target) || connection.source === connection.target ||
                    draft.edges.some((item) => item.from === connection.source && item.to === connection.target)) return;
                const reachable = new Set([connection.target]);
                for (const from of reachable) for (const item of draft.edges) if (item.from === from) reachable.add(item.to);
                if (reachable.has(connection.source)) { notice.error("This dependency would create a cycle"); return; }
                change({ edges: [...draft.edges, { from: connection.source, to: connection.target, when: "success" }] });
              }}
              onNodeClick={(_, item) => {
                const panelName = String(item.data.panel);
                setStage(panelName.includes("etl-transfer-source") ? 0 : panelName.includes("etl-transfer-destination") ? 1 : 2);
                setSelected(String(item.data.owner) || undefined);
                setSelectedEdge(undefined);
                requestAnimationFrame(() => {
                  const panel = document.querySelector<HTMLElement>(String(item.data.panel));
                  panel?.scrollIntoView({ block: "center", behavior: "smooth" });
                  if (!item.data.owner) panel?.focus({ preventScroll: true });
                });
              }}
              onEdgeClick={(_, item) => { if (!item.selectable) return; setSelectedEdge(item.id); setSelected(undefined); }}>
              <Background /><Controls />
            </ReactFlow>
          </div>
          {edge && <Space className="mt-3">
            <span>Run downstream step on</span>
            <Select aria-label="Dependency condition" value={edge.when} disabled={!canManage} options={choices(["success", "failure", "always"])}
              onChange={(when) => change({ edges: draft.edges.map((item) => item === edge ? { ...item, when } : item) })} />
            <Button danger disabled={!canManage} onClick={() => { change({ edges: draft.edges.filter((item) => item !== edge) }); setSelectedEdge(undefined); }}>Remove dependency</Button>
          </Space>}
          {node && <section className="etl-card etl-workflow-step p-3 mt-3" key={node.id}>
            <Space wrap className="mb-3">
              <Input aria-label="Step name" value={node.name} disabled={!canManage} onChange={(e) => changeStep({ name: e.target.value })} />
              <label>Timeout (s) <InputNumber value={node.timeoutSec} min={1} disabled={!canManage} onChange={(timeoutSec) => changeStep({ timeoutSec: timeoutSec ?? 300 })} /></label>
              <label>Retries <InputNumber value={node.retries} min={0} max={10} disabled={!canManage} onChange={(retries) => changeStep({ retries: retries ?? 0 })} /></label>
              <Button danger disabled={!canManage} onClick={() => deleteStep(node.id)}>Remove step</Button>
            </Space>
            {["job", "script"].includes(node.kind) && <Select aria-label="Execution location" className="mb-2 me-2" style={{ minWidth: 230 }}
              value={node.config.agentId ?? (node.kind === "job" && node.config.agentId === undefined ? -1 : 0)} disabled={!canManage}
              onChange={(value) => configureStep({ agentId: value === -1 ? undefined : value || null })}
              options={[...(node.kind === "job" ? [{ value: -1, label: "Use job's execution location" }] : []),
                { value: 0, label: "Central CX server" },
                ...scoped(agents.data?.etlAgents || []).map((agent: any) => ({
                  value: agent.id, label: `${agent.name} (${agent.status})`, disabled: agent.status === "revoked",
                }))]} />}
            {node.kind === "job" && <Select placeholder="Select an ETL job" style={{ minWidth: 250 }} value={node.jobId} disabled={!canManage}
              options={names(scoped(jobs.data?.etlJobs || []))} onChange={(jobId) => changeStep({ jobId })} />}
            {node.kind === "script" && <Space direction="vertical" className="w-full">
              <Select placeholder="Select a published script or SQL procedure" style={{ minWidth: 280 }} value={node.scriptId} disabled={!canManage}
                options={names(scoped(scripts.data?.etlScripts || [], true).filter((script) => script.publishedVersion))} onChange={(scriptId) => changeStep({ scriptId })} />
              <Checkbox checked={!!node.config.commitSql} disabled={!canManage} onChange={(e) => configureStep({ commitSql: e.target.checked })}>Commit SQL changes</Checkbox>
              {canManage && <JsonSettings label="Script parameters (JSON)" value={node.config.params || {}} update={(params) => configureStep({ params })} />}
            </Space>}
            {node.kind === "transfer" && draft.projectId && <TransferEditor stage={stage} setStage={setStage} projectId={draft.projectId} connections={conns}
              value={node.config} onChange={configureStep} disabled={!canManage} />}
            {node.kind === "transfer" && stage === 4 && canManage &&
              <Button className="mt-3" loading={saving.loading} disabled={saveDisabled} type="primary" onClick={saveDraft}>Save reviewed workflow</Button>}
            {["import", "validate", "archive"].includes(node.kind) && <Space direction="vertical" className="w-full">
              <Space wrap>
                <Select placeholder="Storage location" style={{ minWidth: 180 }} value={node.config.locationId} disabled={!canManage}
                  options={names(scoped(locations.data?.etlStorageLocations || []))} onChange={(locationId) => configureStep({ locationId })} />
                <Input aria-label="File key" placeholder="File path (blank uses trigger)" value={node.config.key || ""} disabled={!canManage}
                  onChange={(e) => configureStep({ key: e.target.value })} />
                {node.kind === "archive" && <Input aria-label="Archive folder" placeholder="Archive folder" value={node.config.folder || ""} disabled={!canManage}
                  onChange={(e) => configureStep({ folder: e.target.value })} />}
                {node.kind === "import" && <Select placeholder="Target connection" style={{ minWidth: 180 }} value={node.config.connectionId} disabled={!canManage}
                  options={names(conns)} onChange={(connectionId) => configureStep({ connectionId })} />}
              </Space>
              {canManage && node.kind !== "archive" && <JsonSettings label={node.kind === "import" ? "File import mapping and options (JSON)" : "File parser options (JSON)"}
                value={node.kind === "import" ? { schema: node.config.schema || "", table: node.config.table || "", mapping: node.config.mapping || [], options: node.config.options || {} } : node.config.options || {}}
                update={(value) => configureStep(node.kind === "import" ? value : { options: value })} />}
            </Space>}
          </section>}
        </> },
        { key: "runs", label: "Runs", disabled: !draft.id, children: <>
          {(runs.error || run.error) && <Alert type="error" message={gqlError(runs.error || run.error)} />}
          <Space wrap className="mb-3">
            <Select aria-label="Workflow run" placeholder="Select a run" style={{ minWidth: 310 }} value={runId} onChange={setRunId}
              options={(runs.data?.etlWorkflowRuns || []).map((item: any) => ({ value: item.id, label: "#" + item.id + " · " + item.status + " · " + fmtTime(item.createdAt) }))} />
            {data && <RunStatusTag status={data.status} />}
            {!!data && canManage && active.includes(data.status) && <Button danger loading={cancelling.loading}
              onClick={() => void act(async () => { await cancel({ variables: { id: runId } }); await run.refetch(); })}>Cancel workflow</Button>}
          </Space>
          {data && <>
            <p>{fmtTime(data.startedAt)} – {fmtTime(data.finishedAt)} · {fmtDuration(data.startedAt ? new Date(data.finishedAt || Date.now()).getTime() - new Date(data.startedAt).getTime() : null)}</p>
            {data.steps.map((step: any) => <section key={step.key} className="etl-card mb-2 p-3">
              <Space wrap><strong>{step.name}</strong><RunStatusTag status={step.status} />
                {step.execution && <Button size="small" onClick={() => setLogs(step.execution.id)}>Execution logs</Button>}
                {canManage && !active.includes(data.status) && ["failed", "timeout", "cancelled"].includes(step.status) &&
                  <Button size="small" loading={retrying.loading} onClick={() => void act(async () => {
                    await retry({ variables: { id: runId, step: step.key } }); await run.refetch();
                  })}>Retry step</Button>}
              </Space>
              {step.execution && <div>{fmtTime(step.execution.startedAt)} – {fmtTime(step.execution.finishedAt)} · {fmtDuration(step.execution.durationMs)} · Attempt {step.execution.attempt}</div>}
              {step.error && <Alert type="error" className="my-2" message={step.error} />}
              {!!step.summary && <div>{Object.entries(step.summary).map(([name, count]) => <Tag key={name}>{name} {String(count)}</Tag>)}</div>}
              {step.destinations.map((item: any, index: number) => <div className="mt-2" key={index}>
                <RunStatusTag status={item.status} /> {item.table} {item.error}
                {Object.entries(item.metrics || {}).map(([name, count]) => <Tag key={name}>{name} {String(count)}</Tag>)}
                {(item.checkpoints || []).map((mark: any) => <div className="small mt-1" key={mark.source}>
                  Source {mark.source} watermark {mark.column} · {mark.previous ?? "none"} → {mark.saved ?? "none"}
                  {mark.from == null ? " · Full source" : ` · Replayed from ${mark.from}`}
                </div>)}
              </div>)}
              {!!step.previous.length && <div className="mt-2">Prior attempts {step.previous.map((attempt: any) => <Button size="small" key={attempt.id} onClick={() => setLogs(attempt.id)}>#{attempt.id} · {attempt.status}</Button>)}</div>}
            </section>)}
          </>}
        </> },
      ]} />
    </div>
    <Drawer width={760} title={"Execution #" + logs} open={!!logs} onClose={() => setLogs(undefined)}>
      {logs && <RunConsole executionId={logs} canManage={canManage} onFinished={() => { void run.refetch(); }} />}
    </Drawer>
  </EtlShell>;
}

