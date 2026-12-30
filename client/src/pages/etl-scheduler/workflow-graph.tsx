import { MarkerType, Position } from "@xyflow/react";
import type { Node, Edge } from "@xyflow/react";
import type { Definition } from "./workflows";

const metrics = ["extracted", "transformed", "inserted", "updated", "rejected"];
function counters(values: any) {
  return <div style={{ display: "flex", flexWrap: "wrap", gap: "2px 10px", textTransform: "capitalize" }}>
    {metrics.map(key => typeof values?.[key] === "number" && <span key={key}>{key} <b>{values[key]}</b></span>)}
  </div>;
}

const colors: Record<string, string> = { success: "#087854", running: "#155ac2", failed: "#b42318", skipped: "#8456a1" };
const engines: Record<string, string> = { postgres: "PostgreSQL", mssql: "MSSQL", mysql: "MySQL", mongodb: "MongoDB", opensearch: "OpenSearch" };

export function workflowGraph(draft: Definition, connections: any[], run: any, selected?: string, selectedEdge?: string, auto = true) {
  const nodes: Node[] = [];
  const edges: Edge[] = [];
  const nodeIds = new Set<string>();
  const edgeIds = new Set<string>();
  const link = (source: string, target: string, when?: string) => {
    const id = source + ":" + target;
    if (edgeIds.has(id)) return;
    edgeIds.add(id);
    const color = when === "failure" ? "#bf4040" : "#6984a9";
    edges.push({ id, source, target, label: when, selected: !!when && selectedEdge === id, selectable: !!when,
      type: "smoothstep", style: { stroke: color, strokeWidth: 1.6 }, markerEnd: { type: MarkerType.ArrowClosed, color } });
  };
  function card(id: string, owner: string, role: string, x: number, y: number, content: React.ReactNode,
    status = "pending", panel = ".etl-workflow-step", accent = "#335cb7") {
    if (nodeIds.has(id)) return;
    nodeIds.add(id);
    const real = id === owner;
    nodes.push({ id, position: { x, y }, sourcePosition: Position.Right, targetPosition: Position.Left,
      selected: real && owner === selected, connectable: real, draggable: real && !auto,
      className: "etl-graph-node",
      data: { owner, panel, label: <div className="etl-node-card" style={{ "--role": accent } as React.CSSProperties}>
        <div className="etl-node-heading">
          <span>{role}</span>
          <span className="etl-node-status" style={{ "--status": colors[status] ?? "#64748b" } as React.CSSProperties}>● {status}</span>
        </div>{content}</div> } });
  }
  card("@trigger", "", "Trigger", 0, 0, <strong>{[draft.cron && "Cron · " + draft.cron, draft.fileTriggerId && "File Trigger"].filter(Boolean).join(" / ") || "Manual"}</strong>,
    run?.status, draft.fileTriggerId ? '[aria-label="File trigger"]' : '[aria-label="Cron schedule"]', "#965324");
  const depth = new Map<string, number>();
  function level(id: string): number {
    if (!depth.has(id)) {
      depth.set(id, 0);
      depth.set(id, Math.max(0, ...draft.edges.filter(e => e.to === id).map(e => 1 + level(e.from))));
    }
    return depth.get(id)!;
  }
  const offsets = new Map<number, number>();
  function relation(item: any) {
    const conn = connections.find(c => c.id === item.connectionId);
    const schema = item.schema || ({ postgres: "public", mssql: "dbo" } as Record<string, string>)[conn?.engine];
    return <><strong><svg width="17" height="17" viewBox="0 0 20 20" fill="none" stroke="currentColor" strokeWidth="1.6" aria-hidden="true">
      {conn?.engine === "opensearch" ? <><circle cx="8" cy="8" r="6"/><path d="M13 13l5 5"/></> :
        <><ellipse cx="10" cy="4" rx="7" ry="3"/><path d="M3 4v12c0 4 14 4 14 0V4M3 10c0 4 14 4 14 0"/></>}
    </svg> {engines[conn?.engine]} · {conn?.name ?? "Select connection"}</strong>
      <div>{[schema, item.table].filter(Boolean).join(".") || "Select relation"}</div></>;
  }
  for (const step of draft.nodes) {
    if (nodeIds.has(step.id)) continue;
    const result = run?.steps?.find((s: any) => s.key === step.id);
    const targets: any[] = step.kind === "transfer" ? step.config.destinations ?? [] : [];
    const feeds = targets.flatMap(t => t.sources ?? []);
    const marks = targets.flatMap(t => (t.sources ?? []).filter((f: any) =>
      f.watermark && ["incremental", "incremental-upsert"].includes(t.strategy))
      .map((f: any) => ({ ...f.watermark, replay: t.strategy === "incremental-upsert" })));
    const col = level(step.id);
    const x = auto ? 590 + col * 945 : step.x;
    const y = auto ? offsets.get(col) ?? 0 : step.y;
    offsets.set(col, y + Math.max(260, feeds.length * 205, targets.length * 260, 180 + feeds.length * 48));
    const root = !draft.edges.some(edge => edge.to === step.id);
    if (root && !feeds.length) link("@trigger", step.id);
    card(step.id, step.id, step.kind === "transfer" ? "Transformation" : step.kind, x, y, <>
      <strong>{step.name}</strong>
      {!!targets.length && <div>{feeds.reduce((count, f) => count + (f.mapping?.length ?? 0), 0)} mappings · {[...new Set(targets.map(t => t.strategy))].join(", ")}</div>}
      {marks.map((mark, i) => <div key={i}>Watermark {mark.column}
        {mark.replay && <> · Lookback {mark.lookback ?? (mark.type === "datetime" ? 300 : 0)} {mark.type === "datetime" ? "s" : "units"}</>}</div>)}
      {counters(result?.summary)}</>, result?.status);
    let row = 0;
    targets.forEach((target, i) => {
      const panel = ".etl-transfer-destination:nth-of-type(" + (i + 1) + ")";
      const dest = "@" + step.id + "/" + i;
      const detail = result?.destinations?.[i];
      card(dest, step.id, "Destination " + (i + 1), x + 295, y + i * 260, <>
        {relation(target)}<div>{target.strategy} · Keys {target.keys?.join(", ") || "—"}</div>{counters(detail?.metrics)}</>,
        detail?.status ?? (result?.status === "skipped" ? "skipped" : "pending"), panel, "#087854");
      link(step.id, dest);
      target.sources?.forEach((source: any, j: number) => {
        const id = dest + "/" + j;
        card(id, step.id, "Source " + (i + 1) + "." + (j + 1), x - 295, y + row++ * 205, relation(source),
          detail?.status ?? result?.status, panel + " .etl-transfer-source:nth-of-type(" + (j + 1) + ")", "#6545ac");
        if (root) link("@trigger", id);
        link(id, step.id);
      });
    });
  }
  draft.edges.forEach(edge => link(edge.from, edge.to, edge.when));
  return { nodes, edges };
}
