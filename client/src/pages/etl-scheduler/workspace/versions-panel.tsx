import { useState } from "react";
import { useQuery } from "@apollo/client";
import Editor from "@monaco-editor/react";
import { Button, Modal, Popconfirm, Space, Spin, Table, Tabs, Tag, Tooltip } from "antd";
import { ETL_SCRIPT_VERSION } from "../../../core/data/queries/etl";
import { RunStatusTag, ValidationTag, fmtTime } from "../common";
import { LANGUAGES, ScriptLanguage } from "./templates";

type Props = {
  language: ScriptLanguage; versions: any[]; publishedVersion: number | null; canManage: boolean; busy: boolean;
  onTest: (v: any) => void; onRestore: (v: any) => void; onPublish: (v: any) => void; onShowRun: (executionId: number) => void;
  runtimes: any[]; canApprove: boolean; onApprove: (v: any) => void;
};

// Saved versions are immutable snapshots of the script, its dependencies and settings.
// Publishing needs a valid version with a successful test run.
export default function VersionsPanel({ language, versions, publishedVersion, canManage, busy, onTest, onRestore, onPublish, onShowRun, runtimes, canApprove, onApprove }: Props) {
  const [viewing, setViewing] = useState<number | null>(null);
  // A version that uses a native runtime must be approved by an administrator before it can run.
  const native = (v: any) => ["native", "venv"].includes(runtimes.find((r) => r.id === v.runtimeId)?.mode);
  const blocked = (v: any) => native(v) && !v.nativeApproved;
  const sorted = [...versions].sort((a, b) => b.version - a.version);

  return (
    <>
      <Table
        size="small"
        rowKey="id"
        dataSource={sorted}
        pagination={{ pageSize: 8, hideOnSinglePage: true }}
        locale={{ emptyText: "No versions yet. Use “Save version” to snapshot the working copy." }}
        columns={[
          {
            title: "Version", dataIndex: "version", width: 110,
            render: (v, r: any) => <Space>v{v}{publishedVersion === v && <Tag color="green" className="m-0">Published</Tag>}</Space>,
          },
          { title: "Notes", dataIndex: "notes", render: (v) => v || <span className="text-gray-400">—</span> },
          {
            title: "Validation", dataIndex: "validationStatus", width: 120,
            render: (s, r: any) => (
              <Tooltip title={r.validation?.issues?.length ? r.validation.issues.map((i: any) => `${i.line ? `Line ${i.line}: ` : ""}${i.message}`).join("\n") : undefined}>
                <span><ValidationTag status={s} /></span>
              </Tooltip>
            ),
          },
          {
            title: "Native approval", width: 130,
            render: (_: any, r: any) => !native(r) ? <span className="text-gray-400">Not needed</span>
              : r.nativeApproved ? <Tooltip title={`Approved ${fmtTime(r.nativeApprovedAt)}`}><Tag color="green" className="m-0">Approved</Tag></Tooltip>
                : <Tag color="gold" className="m-0">Needs approval</Tag>,
          },
          {
            title: "Test run", dataIndex: "testStatus", width: 120,
            render: (s, r: any) => (r.testExecutionId ? <a onClick={() => onShowRun(r.testExecutionId)}><RunStatusTag status={s} /></a> : <span className="text-gray-400">Not tested</span>),
          },
          { title: "Saved", dataIndex: "createdAt", width: 170, render: fmtTime },
          {
            title: "", key: "actions", align: "right" as const,
            render: (_: any, r: any) => (
              <Space>
                <Button size="small" icon={<i className="ti ti-eye" />} onClick={() => setViewing(r.id)}>View</Button>
                {canManage && (
                  <>
                    {canApprove && blocked(r) && r.validationStatus === "valid" && (
                      <Popconfirm
                        title={`Approve v${r.version} for native execution?`}
                        description="It will run on the CX host with the server's account. Review the code first (View)."
                        onConfirm={() => onApprove(r)}
                      >
                        <Button size="small" icon={<i className="ti ti-shield-check" />}>Approve</Button>
                      </Popconfirm>
                    )}
                    <Tooltip title={r.validationStatus !== "valid" ? "Only valid versions can be run" : blocked(r) ? "Needs administrator approval for native execution" : native(r) ? "Run this version on the CX host" : "Run this version in an isolated container"}>
                      <Button size="small" disabled={busy || r.validationStatus !== "valid" || blocked(r)} icon={<i className="ti ti-player-play" />} onClick={() => onTest(r)}>Test</Button>
                    </Tooltip>
                    <Popconfirm title={`Copy v${r.version} into the working copy?`} description="Unsaved edits are replaced. The version itself is not changed." onConfirm={() => onRestore(r)}>
                      <Button size="small" disabled={busy} icon={<i className="ti ti-restore" />}>Restore</Button>
                    </Popconfirm>
                    <Tooltip title={r.validationStatus !== "valid" ? "The version did not pass validation" : blocked(r) ? "Needs administrator approval for native execution" : r.testStatus !== "success" ? "Needs a successful test run first" : publishedVersion === r.version ? "Already published" : "Mark as the version jobs will run"}>
                      <Popconfirm title={`Publish v${r.version}?`} description="Jobs (Phase 3) will run this version." onConfirm={() => onPublish(r)}>
                        <Button size="small" type="primary" disabled={busy || r.validationStatus !== "valid" || blocked(r) || r.testStatus !== "success" || publishedVersion === r.version} icon={<i className="ti ti-rocket" />}>Publish</Button>
                      </Popconfirm>
                    </Tooltip>
                  </>
                )}
              </Space>
            ),
          },
        ]}
      />
      <VersionViewer id={viewing} language={language} onClose={() => setViewing(null)} />
    </>
  );
}

function VersionViewer({ id, language, onClose }: { id: number | null; language: ScriptLanguage; onClose: () => void }) {
  const { data, loading } = useQuery(ETL_SCRIPT_VERSION, { variables: { id: id ?? 0 }, skip: !id, fetchPolicy: "network-only" });
  const v = data?.etlScriptVersion;
  const info = LANGUAGES[language];
  const view = (value: string, lang: string, path: string) => (
    <Editor path={path} height="55vh" language={lang} value={value} options={{ readOnly: true, minimap: { enabled: false }, fontSize: 13, scrollBeyondLastLine: false, automaticLayout: true }} />
  );
  return (
    <Modal open={!!id} onCancel={onClose} footer={null} width={960} title={v ? `Version ${v.version} (read-only)` : "Version"} destroyOnHidden>
      {loading || !v ? <div className="flex justify-center py-5"><Spin /></div> : (
        <>
          <Space wrap className="mb-2 text-xs text-gray-500">
            <span>Saved {fmtTime(v.createdAt)}</span>
            <span className="etl-mono">sha256 {String(v.checksum).slice(0, 16)}…</span>
            <ValidationTag status={v.validationStatus} />
            {v.published && <Tag color="green" className="m-0">Published {fmtTime(v.publishedAt)}</Tag>}
            {v.sourceType === "file" && <Tag className="m-0 etl-mono">Trusted file {v.sourcePath}</Tag>}
          </Space>
          {v.notes && <p className="mb-2">{v.notes}</p>}
          <Tabs
            items={[
              { key: "s", label: <span className="etl-mono">{info.fileName}</span>, children: view(v.source, info.monaco, `etl-version/${v.id}/${info.fileName}`) },
              ...(info.dependencyFile ? [{ key: "d", label: <span className="etl-mono">{info.dependencyFile.name}</span>, children: view(v.dependencies || "", info.dependencyFile.monaco, `etl-version/${v.id}/${info.dependencyFile.name}`) }] : []),
              { key: "c", label: "Settings", children: <pre className="etl-mono" style={{ maxHeight: "55vh", overflow: "auto" }}>{JSON.stringify({ runtimeId: v.runtimeId, sqlConnectionId: v.sqlConnectionId, settings: v.settings, envVars: v.envVars, connectionRefs: v.connectionRefs }, null, 2)}</pre> },
            ]}
          />
        </>
      )}
    </Modal>
  );
}
