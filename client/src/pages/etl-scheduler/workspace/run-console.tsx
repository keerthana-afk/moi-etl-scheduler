import { useCallback, useEffect, useRef, useState } from "react";
import { useApolloClient, useMutation, useSubscription } from "@apollo/client";
import { Button, Checkbox, Empty, Space, Tag, Tooltip, message } from "antd";
import {
  ETL_CANCEL_EXECUTION, ETL_EXECUTION, ETL_EXECUTION_EVENTS, ETL_EXECUTION_LOGS,
} from "../../../core/data/queries/etl";
import { gqlError } from "../etl-shell";
import { ACTIVE_RUN, RunStatusTag, fmtDuration, fmtTime } from "../common";

type Line = { seq: number; stream: string; level: string; message: string; loggedAt: string };

const STREAM_COLOR: Record<string, string> = { stdout: "#e2e8f0", stderr: "#fca5a5", system: "#93c5fd" };

// Live console for one execution: lines arrive over the GraphQL WebSocket; the stored log is
// fetched first and again when the run ends, so nothing is missed if the socket drops.
export default function RunConsole({ executionId, canManage, onFinished }: {
  executionId: number | null; canManage: boolean; onFinished?: (e: any) => void;
}) {
  const client = useApolloClient();
  const [lines, setLines] = useState<Line[]>([]);
  const [execution, setExecution] = useState<any>(null);
  const [follow, setFollow] = useState(true);
  const [cancel, cancelling] = useMutation(ETL_CANCEL_EXECUTION);
  const lastSeq = useRef(0);
  const box = useRef<HTMLDivElement>(null);
  const finishedFor = useRef<number | null>(null);
  const active = !!execution && ACTIVE_RUN.includes(execution.status);

  const addLines = useCallback((incoming: Line[]) => {
    const fresh = incoming.filter((l) => l.seq > lastSeq.current);
    if (!fresh.length) return;
    lastSeq.current = fresh[fresh.length - 1].seq;
    setLines((old) => [...old, ...fresh]);
  }, []);

  const fetchLogs = useCallback(async (id: number) => {
    const { data } = await client.query({ query: ETL_EXECUTION_LOGS, variables: { executionId: id, afterSeq: lastSeq.current, limit: 5000 }, fetchPolicy: "network-only" });
    addLines(data?.etlExecutionLogs || []);
  }, [client, addLines]);

  const fetchExecution = useCallback(async (id: number) => {
    const { data } = await client.query({ query: ETL_EXECUTION, variables: { id }, fetchPolicy: "network-only" });
    setExecution(data?.etlExecution || null);
    return data?.etlExecution;
  }, [client]);

  // New execution: reset and load what is already stored.
  useEffect(() => {
    setLines([]);
    setExecution(null);
    lastSeq.current = 0;
    finishedFor.current = null;
    if (!executionId) return;
    fetchExecution(executionId).then(() => fetchLogs(executionId)).catch((e) => message.error(gqlError(e)));
  }, [executionId, fetchExecution, fetchLogs]);

  useSubscription(ETL_EXECUTION_EVENTS, {
    variables: { executionId: executionId ?? 0 },
    skip: !executionId || (!!execution && !active),
    onData: ({ data }) => {
      const ev = data.data?.etlExecutionEvents;
      if (!ev || ev.executionId !== executionId) return;
      if (ev.lines?.length) addLines(ev.lines);
      if (ev.execution) setExecution(ev.execution);
    },
  });

  // Fallback poll of the status while running (also covers a dropped WebSocket).
  useEffect(() => {
    if (!executionId || !active) return;
    const t = setInterval(() => fetchExecution(executionId).catch(() => undefined), 2500);
    return () => clearInterval(t);
  }, [executionId, active, fetchExecution]);

  // Run finished: fetch any lines not yet received and tell the page.
  useEffect(() => {
    if (!executionId || !execution || active || finishedFor.current === executionId) return;
    finishedFor.current = executionId;
    fetchLogs(executionId).catch(() => undefined);
    onFinished?.(execution);
  }, [executionId, execution, active, fetchLogs, onFinished]);

  useEffect(() => {
    if (follow && box.current) box.current.scrollTop = box.current.scrollHeight;
  }, [lines, follow]);

  const doCancel = async () => {
    try {
      await cancel({ variables: { id: executionId } });
      message.info("Cancelling…");
    } catch (e) {
      message.error(gqlError(e));
    }
  };

  if (!executionId) return <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="Start a test run to see its output here" />;

  return (
    <div>
      <div className="flex justify-between items-center flex-wrap gap-2 mb-2">
        <Space wrap size="middle">
          <span className="font-medium">Run #{executionId}</span>
          {execution && <span>v{execution.scriptVersion}</span>}
          <RunStatusTag status={execution?.status} />
          {execution?.exitCode != null && <Tag className="m-0">exit {execution.exitCode}</Tag>}
          <span className="text-gray-500 text-xs">Duration {fmtDuration(execution?.durationMs)}</span>
          {execution?.rowsRead != null && <span className="text-gray-500 text-xs">Rows read {execution.rowsRead}</span>}
          {execution?.rowsWritten != null && <span className="text-gray-500 text-xs">Rows written {execution.rowsWritten}</span>}
          {execution?.startedAt && <span className="text-gray-500 text-xs">Started {fmtTime(execution.startedAt)}</span>}
        </Space>
        <Space>
          <Checkbox checked={follow} onChange={(e) => setFollow(e.target.checked)}>Follow</Checkbox>
          <Tooltip title="Copy the log">
            <Button size="small" icon={<i className="ti ti-copy" />} onClick={() => navigator.clipboard?.writeText(lines.map((l) => l.message).join("\n"))} />
          </Tooltip>
          {canManage && active && <Button size="small" danger loading={cancelling.loading} icon={<i className="ti ti-player-stop" />} onClick={doCancel}>Cancel</Button>}
        </Space>
      </div>
      {execution?.error && <div className="text-red-600 text-sm mb-2">{execution.error}</div>}
      <div
        ref={box}
        className="etl-mono"
        style={{ background: "#0f172a", borderRadius: 8, padding: "8px 12px", height: 300, overflow: "auto", whiteSpace: "pre-wrap", wordBreak: "break-word" }}
      >
        {lines.length === 0 && <div style={{ color: "#64748b" }}>{active ? "Waiting for output…" : "No output"}</div>}
        {lines.map((l) => (
          <div key={l.seq} style={{ color: STREAM_COLOR[l.stream] || "#e2e8f0" }}>
            <span style={{ color: "#475569", userSelect: "none" }}>{String(l.seq).padStart(4, " ")} </span>
            {l.message}
          </div>
        ))}
      </div>
      <div className="text-gray-500 text-xs mt-1">
        <span style={{ color: "#2563eb" }}>■</span> system <span className="ms-2" style={{ color: "#64748b" }}>■</span> stdout{" "}
        <span className="ms-2" style={{ color: "#dc2626" }}>■</span> stderr · secrets are replaced with *** before logs are stored or sent.
      </div>
    </div>
  );
}
