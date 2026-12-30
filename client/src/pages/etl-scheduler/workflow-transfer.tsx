import { useEffect, useRef, useState } from "react";
import { gql, useLazyQuery, useMutation, useQuery } from "@apollo/client";
import { Alert, AutoComplete, Button, Checkbox, Input, InputNumber, Select, Space, Steps, Table, Tag, Typography } from "antd";
import { gqlError } from "./etl-shell";
import { TransferMappingTable } from "./transfer-mapping-table";
import { mappingProgress, proposeMappings, uniqueColumns } from "./transfer-mapping";
import type { RelationMetadata } from "./transfer-mapping";
import "./workflow-transfer.css";

const CATALOG = gql("query WorkflowCatalog($projectId: Int!, $connectionId: Int!) { etlWorkflowCatalog(projectId: $projectId, connectionId: $connectionId) }");
const PREVIEW = gql("query WorkflowPreview($projectId: Int!, $input: JSON!) { etlWorkflowPreview(projectId: $projectId, input: $input) }");
export const CHECK = gql("query WorkflowCompatibility($projectId: Int!, $input: JSON!) { etlWorkflowCompatibility(projectId: $projectId, input: $input) }");
const SCHEMA = gql("mutation WorkflowSchema($projectId: Int!, $input: JSON!) { etlWorkflowSchema(projectId: $projectId, input: $input) }");
const strategies = [
  ["append", "Append"], ["incremental", "Incremental watermark"], ["incremental-upsert", "Incremental Upsert"], ["upsert", "Upsert"],
  ["today", "Replace current day"], ["yesterday", "Replace previous day"], ["range", "Replace date range"], ["refresh", "Full refresh"],
].map(([value, label]) => ({ value, label }));
const opts = (values: string[]) => values.map((value) => ({ value, label: value }));
const replace = (items: any[], index: number, value: any) => items.map((item, i) => i === index ? { ...item, ...value } : item);
const omit = (items: any[], index: number) => items.filter((_, i) => index !== i);
interface Common { projectId: number; connections: any[]; disabled: boolean }

const relationInput = (value: any) => ({ connectionId: value.connectionId, schema: value.schema || "", table: value.table || "" });

function useRelationMetadata(projectId: number, value: any, disabled: boolean) {
  const key = JSON.stringify(relationInput(value));
  const [settledKey, setSettledKey] = useState(key);
  useEffect(() => {
    if (key === settledKey) return;
    const timer = window.setTimeout(() => setSettledKey(key), 250);
    return () => window.clearTimeout(timer);
  }, [key, settledKey]);
  const input = relationInput(value);
  const selected = !disabled && !!input.connectionId && !!input.table.trim();
  const skip = !selected || key !== settledKey;
  const query = useQuery(PREVIEW, { skip, variables: { projectId, input: { ...input, metadataOnly: true } }, fetchPolicy: "cache-and-network" });
  const result: RelationMetadata | undefined = skip ? undefined : query.data?.etlWorkflowPreview;
  const data = result && { ...result, columns: uniqueColumns(result.columns) };
  return { refresh: query.refetch, key: `${projectId}:${key}`, data,
    loading: selected && (query.loading || key !== settledKey), error: skip ? undefined : query.error };
}

function RelationPicker({ projectId, connections, disabled, value, onChange, target, metadata }: Common & {
  value: any; onChange: (value: any) => void; target?: boolean; metadata: ReturnType<typeof useRelationMetadata>;
}) {
  const [sample, setSample] = useState<{ key: string; rows: Record<string, unknown>[] }>();
  const [previewKey, setPreviewKey] = useState("");
  const [showDetails, setShowDetails] = useState(false);
  const catalog = useQuery(CATALOG, { variables: { projectId, connectionId: value.connectionId }, skip: disabled || !value.connectionId });
  const [load, result] = useLazyQuery(PREVIEW, { fetchPolicy: "network-only" });
  const columns = metadata.data?.columns || [];
  const rows = sample?.key === metadata.key ? sample.rows : undefined;
  const keys = metadata.data?.keys;
  const relationName = [value.schema, value.table].filter(Boolean).join(".");
  const relationLabel = target ? "Target" : "Source";
  const currentRelation = value.table ? JSON.stringify([value.schema || "", value.table]) : undefined;
  const relations = (catalog.data?.etlWorkflowCatalog || []).map((row: any) => ({
    value: JSON.stringify([row.schema, row.table]), label: [row.schema, row.table].filter(Boolean).join("."),
  }));
  if (currentRelation && !relations.some((option: any) => option.value === currentRelation)) relations.push({ value: currentRelation, label: relationName });
  const connectionsForType = target ? connections.filter((row) => ["postgres", "mssql"].includes(row.engine)) :
    connections.filter((row) => ["postgres", "mssql", "mysql", "mongodb", "opensearch"].includes(row.engine));
  const change = (update: any) => { setSample(undefined); setPreviewKey(""); onChange(update); };
  const error = metadata.error || catalog.error || (previewKey === metadata.key ? result.error : undefined);
  return <>
    <div className="etl-transfer-relation">
      <label><span>Connection</span><Select aria-label={relationLabel + " connection"} placeholder={"Select " + relationLabel.toLowerCase() + " connection"}
        value={value.connectionId} disabled={disabled} options={connectionsForType.map((row) => ({ value: row.id, label: row.name + " · " + row.engine }))}
        onChange={(connectionId) => change({ connectionId, schema: "", table: "" })} /></label>
      <label><span>Browse relations</span><Select aria-label={relationLabel + " relation"} showSearch optionFilterProp="label" placeholder="Browse tables or collections"
        value={currentRelation} disabled={disabled || !value.connectionId} loading={catalog.loading} options={relations}
        onChange={(selection) => { const [schema, table] = JSON.parse(selection); change({ schema, table }); }} /></label>
      <label><span>Schema</span><Input aria-label={relationLabel + " schema"} placeholder="Default schema" disabled={disabled}
        value={value.schema || ""} onChange={(e) => change({ schema: e.target.value })} /></label>
      <label><span>Table or collection</span><Input aria-label={relationLabel + " table"} placeholder="Table or collection" disabled={disabled}
        value={value.table || ""} onChange={(e) => change({ table: e.target.value })} /></label>
    </div>
    <Space wrap className="my-2">
      {metadata.data && <Button size="small" disabled={metadata.loading} onClick={() => void metadata.refresh().catch(() => undefined)}>Refresh metadata</Button>}
      {metadata.loading && <Typography.Text type="secondary" role="status">Loading columns…</Typography.Text>}
      {metadata.data && <Typography.Text type="secondary">{columns.length ? `${columns.length} columns${metadata.data.inferred ? " (inferred)" : ""}` : "No columns found"}</Typography.Text>}
      {!!keys?.primary.length && <Tag color="blue">Primary key · {keys.primary.join(", ")}</Tag>}
      {keys?.unique.filter((key) => JSON.stringify(key) !== JSON.stringify(keys.primary))
        .map((key) => <Tag key={JSON.stringify(key)} color="cyan">Unique key · {key.join(", ")}</Tag>)}
      {!!columns.length && <Button size="small" onClick={() => setShowDetails(!showDetails)}>{showDetails ? "Hide columns" : "Inspect columns"}</Button>}
      {!target && <Button size="small" loading={previewKey === metadata.key && result.loading} disabled={disabled || !value.connectionId || !value.table}
        onClick={async () => {
          if (rows) { setSample(undefined); return; }
          setPreviewKey(metadata.key);
          const response = await load({ variables: { projectId, input: relationInput(value) } }).catch(() => null);
          if (response?.data?.etlWorkflowPreview) setSample({ key: metadata.key, rows: response.data.etlWorkflowPreview.rows });
        }}>{rows ? "Hide preview" : "Preview source"}</Button>}
    </Space>
    {error && <Alert className="mb-2" type="error" message={gqlError(error)} />}
    {showDetails && <Space wrap className="mb-2">
      {columns.map((column) => <Tag key={column.name}>{column.name} · {column.type}{column.nullable ? " · nullable" : " · required"}
        {column.generated ? " · generated" : column.hasDefault ? " · default" : ""}</Tag>)}
    </Space>}
    {rows && <Table size="small" scroll={{ x: "max-content" }} dataSource={rows.map((row, index) => ({ index, row }))}
        rowKey="index" pagination={{ pageSize: 5 }} columns={columns.map((column) => ({
          title: column.name, key: column.name, render: (_: any, record: any) => {
            const item = record.row[column.name];
            return item == null ? "—" : typeof item === "object" ? JSON.stringify(item) : String(item);
          },
        }))} />}
  </>;
}

function SourceEditor({ stage, source, targetMetadata, requiredKeys, onChange, strategy, ...common }: Common & {
  stage: number; source: any; targetMetadata: ReturnType<typeof useRelationMetadata>; requiredKeys: string[];
  onChange: (value: any) => void; strategy: string;
}) {
  const metadata = useRelationMetadata(common.projectId, source, common.disabled);
  const columns = metadata.data?.columns ?? [];
  // Only a user-selected relation pair can initialize mappings. Opening a saved
  // definition, refreshing metadata and resetting the grid must preserve intent.
  const pair = JSON.stringify([metadata.key, targetMetadata.key]);
  const initialized = useRef(pair);
  useEffect(() => {
    if (common.disabled || metadata.loading || targetMetadata.loading || !metadata.data || !targetMetadata.data ||
        initialized.current === pair) return;
    initialized.current = pair;
    if (source.mapping?.length) return;
    const { automatic } = proposeMappings([], columns, targetMetadata.data.columns, targetMetadata.data.keys.primary);
    if (automatic.length) onChange({ mapping: automatic.slice(0, 128) });
  }, [pair, metadata, targetMetadata, source.mapping, common.disabled, columns, onChange]);
  const incrementalUpsert = strategy === "incremental-upsert";
  const mark = source.watermark ?? {};
  const type = mark.type ?? "integer";
  const setType = (type: string) => onChange({ watermark: { ...mark, type, lookback: undefined } });
  return <>
    <div hidden={stage !== 0}><RelationPicker {...common} value={source} onChange={onChange} metadata={metadata} /></div>
    {stage === 4 && <div>{[source.schema, source.table].filter(Boolean).join(".") || "Select source"} · {mappingProgress(source.mapping ?? [], targetMetadata.data?.columns)}
      {source.watermark && <span> · Watermark {source.watermark.column}</span>}</div>}
    {stage === 3 && <>
    {(strategy === "incremental" || incrementalUpsert) && <>
      <div className="etl-transfer-watermark etl-transfer-relation my-2">
        <label><span>Watermark column</span><AutoComplete aria-label="Watermark column" aria-busy={metadata.loading}
          placeholder={metadata.loading ? "Loading columns…" : "Watermark column"}
          popupMatchSelectWidth={false} options={[...columns].sort((a,b) => Number(b.family === type) - Number(a.family === type)).map((column) => ({ value: column.name,
            label: `${column.name} · ${column.type}${column.nullable ? " · nullable" : ""}` }))} disabled={common.disabled}
          filterOption={(text, option) => option?.value.toLowerCase().includes(text.toLowerCase()) ?? false}
          value={mark.column || ""} onChange={(column) => {
            const family = columns.find((entry) => entry.name === column)?.family;
            const next = incrementalUpsert && (family === "datetime" || family === "integer") ? family : type;
            onChange({ watermark: { ...mark, column, type: next, lookback: next === type ? mark.lookback : undefined } });
          }} /></label>
        <label><span>Watermark type</span><Select aria-label="Watermark type" value={type} options={opts(["integer", "datetime"])}
          disabled={common.disabled} onChange={setType} /></label>
        {incrementalUpsert && <label><span>Lookback ({type === "datetime" ? "seconds" : "integer units"})</span>
          <InputNumber aria-label="Watermark lookback" min={0} max={type === "datetime" ? 315360000 : Number.MAX_SAFE_INTEGER}
            precision={0} value={mark.lookback ?? (type === "datetime" ? 300 : 0)} disabled={common.disabled}
            onChange={(lookback) => onChange({ watermark: { ...mark, type, lookback } })} /></label>}
      </div>
      {incrementalUpsert && <Typography.Paragraph type="secondary" className="small mb-2">
        The first run reads the full source. Later runs replay the saved boundary and lookback window, then skip unchanged target rows.
      </Typography.Paragraph>}
    </>}
    </>}
    {(stage === 2 || stage === 4) && <TransferMappingTable reviewOnly={stage === 4} mapping={source.mapping || []} source={metadata.data} target={targetMetadata.data} requiredKeys={requiredKeys}
      disabled={common.disabled} onChange={(mapping) => onChange({ mapping })} />}
  </>;
}

function DestinationEditor({ stage, target, onChange, ...common }: Common & { stage: number; target: any; onChange: (value: any) => void }) {
  const targetMetadata = useRelationMetadata(common.projectId, target, common.disabled);
  const columns = targetMetadata.data?.columns.map((column) => column.name) ?? [];
  const [schema, schemaResult] = useMutation(SCHEMA);
  const [review, setReview] = useState<{ input: any; sql: string; executed?: boolean }>();
  const feeds = target.sources || [];
  const latestFeeds = useRef(feeds);
  latestFeeds.current = feeds;
  const replacement = ["today", "yesterday", "range", "refresh"].includes(target.strategy);
  const reviewSchema = async (createSchema: boolean) => {
    const input = { connectionId: target.connectionId, schema: target.schema, table: target.table, createSchema,
      keys: target.keys, columns: feeds[0]?.mapping?.map((entry: any) => ({
        name: entry.target, type: entry.type, required: entry.nulls === "reject" || target.keys?.includes(entry.target),
      })) };
    const response = await schema({ variables: { projectId: common.projectId, input } }).catch(() => null);
    if (response?.data?.etlWorkflowSchema) setReview({ input, ...response.data.etlWorkflowSchema });
  };
  return <>
    {stage === 4 && <strong>{[target.schema, target.table].filter(Boolean).join(".") || "Select destination"} · {target.strategy} {target.keys?.join(", ")}</strong>}
    <div hidden={stage !== 1}><RelationPicker {...common} value={target} onChange={(value) => { setReview(undefined); onChange(value); }} target metadata={targetMetadata} /></div>
    {stage === 3 && <>
    <Space wrap className="etl-transfer-load mb-3">
      <Select aria-label="Load strategy" style={{ width: 194 }} value={target.strategy || "append"} options={strategies} disabled={common.disabled}
        onChange={(strategy) => { setReview(undefined); onChange({ strategy, confirmReplace: false }); }} />
      {["upsert", "incremental-upsert"].includes(target.strategy) && <Select aria-label="Unique key columns" mode="tags" placeholder="Primary or unique key columns" style={{ minWidth: 230 }}
        value={target.keys || []} options={opts(columns)} disabled={common.disabled} onChange={(keys) => onChange({ keys })} />}
      {replacement && <Checkbox checked={!!target.confirmReplace} disabled={common.disabled} onChange={(e) => onChange({ confirmReplace: e.target.checked })}>Confirm data replacement</Checkbox>}
      {replacement && target.strategy !== "refresh" && <>
        <AutoComplete aria-label="Date column" placeholder="Destination date column" value={target.dateColumn} options={opts(columns)}
          disabled={common.disabled} onChange={(dateColumn) => onChange({ dateColumn })} />
        <Input aria-label="Calendar time zone" placeholder="Time zone (UTC)" value={target.timezone || ""} disabled={common.disabled} onChange={(e) => onChange({ timezone: e.target.value })} />
      </>}
      {target.strategy === "range" && <>
        <label>From <Input type="date" value={target.from} disabled={common.disabled} onChange={(e) => onChange({ from: e.target.value })} /></label>
        <label>Through <Input type="date" value={target.to} disabled={common.disabled} onChange={(e) => onChange({ to: e.target.value })} /></label>
      </>}
    </Space>
    {["upsert", "incremental-upsert"].includes(target.strategy) && targetMetadata.data?.keys.unique.map(key =>
      <Button key={JSON.stringify(key)} size="small" disabled={common.disabled} onClick={() => onChange({ keys: key })}>Use key · {key.join(", ")}</Button>)}
    </>}
    {feeds.map((source: any, index: number) => <section hidden={stage === 1} className="etl-transfer-source p-3 border rounded mb-2" key={index}>
      <div className="d-flex justify-content-between mb-2">
        <strong>Source {index + 1}</strong>
        <Button size="small" danger disabled={common.disabled} onClick={() => onChange({ sources: omit(feeds, index) })}>Remove source</Button>
      </div>
      <SourceEditor {...common} stage={stage} source={source} targetMetadata={targetMetadata} strategy={target.strategy}
        requiredKeys={[...(target.keys || []), ...(replacement && target.strategy !== "refresh" && target.dateColumn ? [target.dateColumn] : [])]}
        onChange={(value) => { setReview(undefined); latestFeeds.current = replace(latestFeeds.current, index, value); onChange({ sources: latestFeeds.current }); }} />
    </section>)}
    {stage === 0 && <Button disabled={common.disabled} onClick={() => onChange({ sources: [...feeds, { mapping: [] }] })}>Add source</Button>}
    {stage === 1 && <><Space wrap>
      <Button disabled={common.disabled || !target.connectionId || !target.schema} loading={schemaResult.loading} onClick={() => void reviewSchema(true)}>Review CREATE SCHEMA</Button>
      <Button disabled={common.disabled || !target.connectionId || !target.table} loading={schemaResult.loading} onClick={() => void reviewSchema(false)}>Review CREATE TABLE</Button>
    </Space>
    {schemaResult.error && <Alert className="mt-2" type="error" message={gqlError(schemaResult.error)} />}
    {review && <div className="mt-2">
      <pre className="etl-mono bg-light p-2">{review.sql}</pre>
      <Button loading={schemaResult.loading} disabled={common.disabled || review.executed} onClick={async () => {
        const response = await schema({ variables: { projectId: common.projectId, input: { ...review.input, execute: true, reviewedSql: review.sql } } }).catch(() => null);
        if (response?.data?.etlWorkflowSchema) setReview({ ...review, executed: true });
      }}>{review.executed ? "Created" : "Execute reviewed statement"}</Button>
    </div>}
    </>}
  </>;
}

export function TransferEditor({ stage, setStage, value, onChange, ...common }: Common & { stage: number; setStage: (stage: number) => void; value: any; onChange: (value: any) => void }) {
  const targets = value.destinations || [];
  const [check, result] = useLazyQuery(CHECK, { fetchPolicy: "network-only" });
  const [checked, setChecked] = useState("");
  const latestTargets = useRef(targets);
  latestTargets.current = targets;
  return <div className="etl-transfer">
    <Steps className="mb-3" size="small" current={stage} onChange={setStage}
      items={["Source", "Destination", "Column mapping", "Load strategy", "Review and save"].map(title => ({ title }))} />
    {targets.map((target: any, index: number) => <section key={index} className="etl-transfer-destination p-3 border rounded mb-2">
      <div className="d-flex justify-content-between mb-2">
        <strong>Destination {index + 1}</strong>
        <Button size="small" danger disabled={common.disabled} onClick={() => onChange({ destinations: omit(targets, index) })}>Remove destination</Button>
      </div>
      <DestinationEditor {...common} stage={stage} target={target} onChange={(value) => {
        latestTargets.current = replace(latestTargets.current, index, value);
        onChange({ destinations: latestTargets.current });
      }} />
    </section>)}
    <Space wrap>
      <Button disabled={!stage} onClick={() => setStage(stage - 1)}>Back</Button>
      {stage < 4 && <Button type="primary" onClick={() => setStage(stage + 1)}>Next</Button>}
      <Button disabled={common.disabled} onClick={() => { setStage(0); onChange({ destinations: [...targets, { strategy: "append", sources: [{ mapping: [] }] }] }); }}>Add destination</Button>
      <Button disabled={common.disabled || !targets.length} loading={result.loading} onClick={() => {
        setChecked(JSON.stringify(targets));
        void check({ variables: { projectId: common.projectId, input: value } }).catch(() => undefined);
      }}>Check compatibility</Button>
    </Space>
    {checked === JSON.stringify(targets) && result.error && <Alert className="mt-2" type="error" message={gqlError(result.error)} />}
    {checked === JSON.stringify(targets) && (result.data?.etlWorkflowCompatibility || []).map((entry: any, index: number) =>
      <Alert key={index} className="mt-2" type={entry.errors.length ? "error" : entry.warnings.length ? "warning" : "success"}
        message={"Destination " + (index + 1) + (entry.errors.length ? " needs changes" : " passed compatibility checks")}
        description={[...entry.errors, ...entry.warnings].map((text: string, i: number) => <div key={i}>{text}</div>)} />)}
  </div>;
}

