
import { Alert, AutoComplete, Button, Input, Select, Space, Table, Tag, Tooltip, Typography } from "antd";
import type { ColumnsType } from "antd/es/table";
import { mappingProgress, uniqueColumns, duplicateTargets, inspectMapping, newMapping, proposeMappings, transformTypes } from "./transfer-mapping";
import type { RelationMetadata, TransferColumn, TransferMapping } from "./transfer-mapping";

const nullOptions = [
  { value: "keep", label: "Keep NULL" }, { value: "reject", label: "Reject NULL" }, { value: "default", label: "Use default" },
];
const transformationOptions = transformTypes.map((value) => ({ value, label: value }));
const columnOptions = (columns: TransferColumn[]) => columns.map(({ name }) => ({ value: name }));

interface Props {
  reviewOnly?: boolean;
  mapping: TransferMapping[];
  onChange: (mapping: TransferMapping[]) => void;
  source?: RelationMetadata;
  target?: RelationMetadata;
  requiredKeys: string[];
  disabled: boolean;
}

export function TransferMappingTable({ reviewOnly, mapping, onChange, source, target, requiredKeys, disabled }: Props) {
  const sourceColumns = uniqueColumns(source?.columns ?? []);
  const targetColumns = uniqueColumns(target?.columns ?? []);
  const duplicate = duplicateTargets(mapping);
  const mapped = new Set(mapping.filter((entry) => entry.source).map((entry) => entry.target));
  const required = [...new Set([...targetColumns.filter((column) => !column.generated && !column.nullable && !column.hasDefault)
    .map((column) => column.name), ...requiredKeys])].filter((name) => !mapped.has(name));
  if (reviewOnly) return required.length ? <Alert type="error" showIcon message={"Required mappings missing · " + required.join(", ")} /> : null;
  const { automatic, suggestions } = proposeMappings(mapping, sourceColumns, targetColumns, target?.keys?.primary);
  const canAdd = !disabled && mapping.length < 128;
  const entries = [...mapping, ...targetColumns.filter(c => !mapping.some(m => m.target === c.name))
    .map(c => newMapping(undefined, c))];
  const update = (index: number, patch: Partial<TransferMapping>) => {
    if (index >= mapping.length) {
      if (canAdd && patch.source) onChange([...mapping, { ...entries[index], ...patch }]);
    } else onChange(mapping.map((entry, i) => i === index ? { ...entry, ...patch } : entry));
  };
  const sourcePickerWidth = 174;
  const targetPickerWidth = 154;

  const order = new Map(targetColumns.map((column, i) => [column.name, i]));
  const blocked = new Set(sourceColumns.filter(c => c.internalId && c.family !== "integer").map(c => c.name));
  const rows = entries.map((entry, index) => ({ entry, index,
    from: sourceColumns.find((column) => column.name === (entry.source || automatic.find(m => m.target === entry.target)?.source)),
    to: targetColumns.find((column) => column.name === entry.target),
  })).sort((a, b) => (order.get(a.entry.target) ?? Infinity) - (order.get(b.entry.target) ?? Infinity));
  const locked = (i: number) => disabled || i >= mapping.length;
  const columns: ColumnsType<typeof rows[number]> = [
    { title: "Target column", key: "target", width: targetPickerWidth, render: (_, { entry, index, from }) => index >= mapping.length ?
      <strong className={required.includes(entry.target) ? "text-danger" : ""}>{entry.target}{required.includes(entry.target) && " *"}</strong> : <AutoComplete
      className="etl-transfer-column" style={{ minWidth: targetPickerWidth }} aria-label={`Target column ${index + 1}`} placeholder="Target column" value={entry.target}
      options={columnOptions(targetColumns.filter((column) => !column.generated))} disabled={disabled} popupMatchSelectWidth={false}
      filterOption={(input, option) => String(option?.value).toLowerCase().includes(input.toLowerCase()) ?? false}
      onChange={(value) => {
        const to = targetColumns.find((column) => column.name === value);
        const suggested = newMapping(from, to);
        update(index, { target: value, ...(to && { type: suggested.type, nulls: entry.nulls === "default" ? "default" : suggested.nulls }) });
      }} /> },
    { title: "Source column", key: "source", width: sourcePickerWidth, render: (_, { entry, index, to }) => {
      const best = automatic.find(m => m.target === entry.target);
      const candidates = suggestions.find(s => s.target.name === entry.target)?.candidates ?? [];
      const ranked = new Map<string, string>(candidates.map(c => [c.source.name, c.reason]));
      const names = new Set([...(best ? [best.source] : []), ...ranked.keys(), ...sourceColumns.map(c => c.name)]);
      const choose = (source: string) => update(index, { source, ...(!to && { type: sourceColumns.find(c => c.name === source)?.family ?? "text" }) });
      if (!sourceColumns.length || source?.inferred && !!entry.source && !names.has(entry.source))
        return <AutoComplete className="etl-transfer-column" aria-label={`Source column ${index + 1}`}
          options={columnOptions(sourceColumns)} value={entry.source} disabled={disabled || !!to?.generated}
          onChange={choose} placeholder="Enter source field" />;
      return <Select showSearch optionFilterProp="value" className="etl-transfer-column"
        aria-label={`Source column ${index + 1}`} placeholder={best?.source ?? candidates[0]?.source.name ?? "Choose source"}
        value={entry.source || undefined} disabled={disabled || !!to?.generated || (index >= mapping.length && !canAdd)}
        optionLabelProp="value" popupMatchSelectWidth={false} options={[...names].map(value => ({
          value, label: [value, best?.source === value ? "High" : ranked.get(value)].filter(Boolean).join(" · "),
          disabled: !!(to?.family === "integer" && blocked.has(value)),
        }))} filterOption={(input, option) => String(option?.value).toLowerCase().includes(input.toLowerCase()) ?? false}
        onChange={choose} />;
    } },
    { title: "Confidence", key: "confidence", width: 102, render: (_, { entry, to }) => {
      const candidate = suggestions.find(s => s.target.name === entry.target)?.candidates[0];
      return to?.generated ? "Generated" : entry.source ? "Mapped" :
        automatic.some(m => m.target === entry.target) ? <Tag color="green">High</Tag> :
        candidate ? <Tag color="gold">{candidate.rank >= 3 && candidate.compatible ? "Medium" : "Low"}</Tag> : "None";
    } },
    { title: "Source type", key: "sourceType", width: 91, render: (_, { from }) => <ColumnType column={from} /> },
    { title: "Target type", key: "targetType", width: 91, render: (_, { to }) => <ColumnType column={to} /> },
    { title: "Transform", key: "type", width: 119, render: (_, { entry, index }) => <Select
      aria-label={`Transformation type ${index + 1}`} className="w-100" value={entry.type ?? "text"} options={transformationOptions}
      disabled={locked(index)} onChange={(type) => update(index, { type })} /> },
    { title: "NULL handling", key: "nulls", width: 142, render: (_, { entry, index }) => <Select
      aria-label={`NULL handling ${index + 1}`} className="w-100" value={entry.nulls ?? "keep"} options={nullOptions}
      disabled={locked(index)} onChange={(nulls) => update(index, { nulls, ...(nulls === "default" && entry.defaultValue == null && { defaultValue: "" }) })} /> },
    { title: "Default value", key: "default", width: 112, render: (_, { entry, index }) => <Input aria-label={`Default value ${index + 1}`}
      placeholder="Default value" value={entry.defaultValue == null ? "" : String(entry.defaultValue)} disabled={locked(index) || entry.nulls !== "default"}
      onChange={(event) => update(index, { defaultValue: event.target.value })} /> },
    { title: "Compatibility status", key: "status", width: 145, render: (_, { entry, from, to }) => {
      if (!entry.source && to) return to.generated ? "Read only" : required.includes(entry.target) ? <Tag color="red">Required</Tag> : "Optional";
      let { status, message } = inspectMapping(entry, from, to);
      if (entry.target && duplicate.has(entry.target.toLowerCase())) { status = "error"; message = "Duplicate target column"; }
      else if ((source && !from && entry.source && !source.inferred) || (target && !to && entry.target)) {
        status = "error"; message = "Column is missing from the selected table.";
      }
      return <div><Tag color={status}>{status === "success" ? "Compatible" : status === "warning" ? "Review" : "Needs attention"}</Tag>
        {status !== "success" && <div className="small mt-1">{message}</div>}</div>;
    } },
    { title: "Remove", key: "remove", width: 86, render: (_, { index }) => <Button danger type="link" size="small" disabled={locked(index)}
      aria-label={`Remove mapping ${index + 1}`} onClick={() => onChange(mapping.filter((_, i) => i !== index))}>Remove</Button> },
  ];

  return <div className="etl-transfer-mapping">
    <Space wrap className="mb-2">
      <Typography.Text strong>Column Mapping</Typography.Text>
      <Button type="primary" disabled={!canAdd || !automatic.length}
        onClick={() => onChange([...mapping, ...automatic.slice(0, 128 - mapping.length)])}>Confirm All Suggested Mappings ({Math.min(automatic.length, 128 - mapping.length)})</Button>
      <Button disabled={!canAdd} onClick={() => onChange([...mapping, newMapping()])}>Add column mapping</Button>
      <Button disabled={disabled || !mapping.length} onClick={() => onChange([])}>Reset Mapping</Button>
      <Typography.Text type="secondary">{mappingProgress(mapping, target?.columns)} · Bulk confirmation includes only high-confidence matches.</Typography.Text>
    </Space>
    {required.length > 0 && <Alert className="mb-2" showIcon type="warning" message="Unmapped required target columns"
      description={required.join(", ")} />}
    <Table size="small" bordered pagination={false} rowKey={row => row.to && !duplicate.has(row.to.name.toLowerCase()) ? "column:" + row.to.name : "custom:" + row.index} tableLayout="fixed" scroll={{ x: 1216 }}
      columns={columns} dataSource={rows} locale={{ emptyText: "Add mappings or select both tables to auto map columns." }} />
  </div>;
}

function ColumnType({ column }: { column?: TransferColumn }) {
  if (!column) return <Typography.Text type="secondary">—</Typography.Text>;
  const details = [column.nullable ? "Nullable" : "Required", column.generated && "Generated", column.hasDefault && "Database default"].filter(Boolean);
  return <Tooltip title={details.join(" · ")}><Typography.Text className="etl-transfer-type">{column.type}</Typography.Text></Tooltip>;
}

