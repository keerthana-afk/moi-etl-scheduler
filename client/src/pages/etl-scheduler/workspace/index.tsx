import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useMutation, useQuery } from "@apollo/client";
import { useSearchParams } from "react-router-dom";
import Editor, { OnMount } from "@monaco-editor/react";
import {
  Alert, Badge, Button, Empty, Form, Input, Modal, Popconfirm, Segmented, Select, Space, Spin, Table, Tabs, Tag, Tooltip, Upload, message,
} from "antd";
import monaco from "./monaco-setup";
import {
  ETL_APPROVE_SCRIPT_VERSION_NATIVE, ETL_CONNECTIONS, ETL_DELETE_SCRIPT, ETL_NATIVE_STATUS, ETL_EXECUTIONS, ETL_PROJECTS, ETL_PUBLISH_SCRIPT_VERSION, ETL_RESTORE_SCRIPT_VERSION,
  ETL_RUNTIMES, ETL_SAVE_SCRIPT, ETL_SAVE_SCRIPT_VERSION, ETL_SCRIPT, ETL_SCRIPTS, ETL_TEST_RUN_SCRIPT, ETL_VALIDATE_SCRIPT,
} from "../../../core/data/queries/etl";
import EtlShell, { PhaseTag, gqlError, useEtlCanApproveNative, useEtlCanManage } from "../etl-shell";
import { LANGUAGE_ICON, LANGUAGE_LABEL, ModeTag, RunStatusTag, fmtDuration, fmtTime } from "../common";
import { LANGUAGES, ScriptLanguage } from "./templates";
import { Draft, EnvRow, RefRow, SettingsPanel, paramsFromText, rowKey } from "./settings-panel";
import VersionsPanel from "./versions-panel";
import TestRunDialog, { TestFiles } from "./test-run-dialog";
import RunConsole from "./run-console";

const MAX_FILE_BYTES = 1024 * 1024;
type Validation = { ok: boolean; checks: { name: string; ok: boolean; message: string }[]; issues: { line?: number; message: string }[] };

const toDraft = (s: any): Draft => ({
  name: s.name || "", description: s.description || "", projectId: s.projectId ?? null,
  source: s.source ?? "", dependencies: s.dependencies ?? "",
  runtimeId: s.runtimeId ?? null, sqlConnectionId: s.sqlConnectionId ?? null,
  settings: { timeoutSec: s.settings.timeoutSec, memoryMb: s.settings.memoryMb, cpus: s.settings.cpus, network: s.settings.network, commitSql: !!s.settings.commitSql },
  paramsText: Object.keys(s.settings.params || {}).length ? JSON.stringify(s.settings.params, null, 2) : "",
  envVars: (s.envVars || []).map((v: any): EnvRow => ({ key: rowKey(), name: v.name, value: v.secret ? "" : v.value ?? "", secret: v.secret, hasValue: v.hasValue })),
  connectionRefs: (s.connectionRefs || []).map((r: any): RefRow => ({ key: rowKey(), alias: r.alias, connectionId: r.connectionId, role: r.role })),
  sourceType: s.sourceType === "file" ? "file" : "editor", sourcePath: s.sourcePath ?? null,
});

// Comparable form of a draft (row keys and secret placeholders do not count as changes).
const fingerprint = (d: Draft | null) =>
  d && JSON.stringify({ ...d, envVars: d.envVars.map(({ name, value, secret }) => ({ name, value, secret })), connectionRefs: d.connectionRefs.map(({ alias, connectionId, role }) => ({ alias, connectionId, role })) });

export default function EtlScriptWorkspace() {
  const canManage = useEtlCanManage();
  const canApprove = useEtlCanApproveNative();
  const [params, setParams] = useSearchParams();
  const scriptId = Number(params.get("script")) || null;
  const projectFilter = Number(params.get("project")) || undefined;
  const [search, setSearch] = useState("");

  const projects = useQuery(ETL_PROJECTS, { fetchPolicy: "network-only" });
  const runtimes = useQuery(ETL_RUNTIMES, { fetchPolicy: "network-only" });
  const nativeStatus = useQuery(ETL_NATIVE_STATUS, { fetchPolicy: "network-only" });
  const connections = useQuery(ETL_CONNECTIONS, { fetchPolicy: "network-only" });
  const scripts = useQuery(ETL_SCRIPTS, { variables: { projectId: projectFilter ?? null }, fetchPolicy: "network-only" });
  const script = useQuery(ETL_SCRIPT, { variables: { id: scriptId ?? 0 }, skip: !scriptId, fetchPolicy: "network-only" });
  const history = useQuery(ETL_EXECUTIONS, { variables: { scriptId: scriptId ?? 0, limit: 25 }, skip: !scriptId, fetchPolicy: "network-only" });

  const [saveScript] = useMutation(ETL_SAVE_SCRIPT);
  const [deleteScript] = useMutation(ETL_DELETE_SCRIPT);
  const [validateScript] = useMutation(ETL_VALIDATE_SCRIPT);
  const [saveVersion] = useMutation(ETL_SAVE_SCRIPT_VERSION);
  const [restoreVersion] = useMutation(ETL_RESTORE_SCRIPT_VERSION);
  const [publishVersion] = useMutation(ETL_PUBLISH_SCRIPT_VERSION);
  const [approveVersion] = useMutation(ETL_APPROVE_SCRIPT_VERSION_NATIVE);
  const [testRun] = useMutation(ETL_TEST_RUN_SCRIPT);

  const s = script.data?.etlScript;
  const language: ScriptLanguage = s?.language || "python";
  const info = LANGUAGES[language];
  const [draft, setDraft] = useState<Draft | null>(null);
  const [baseline, setBaseline] = useState<string | null>(null);
  const [tab, setTab] = useState("source");
  const [bottomTab, setBottomTab] = useState("console");
  const [busy, setBusy] = useState<string | null>(null);
  const [validation, setValidation] = useState<Validation | null>(null);
  const [execId, setExecId] = useState<number | null>(null);
  const [creating, setCreating] = useState(false);
  const [versionModal, setVersionModal] = useState(false);
  const [testVersion, setTestVersion] = useState<{ id: number; version: number; scriptId: number }>();
  const [notes, setNotes] = useState("");
  const editorRef = useRef<any>(null);

  const dirty = !!draft && fingerprint(draft) !== baseline;
  const projectOptions = (projects.data?.etlProjects || []).map((p: any) => ({ value: p.id, label: p.name }));
  const readOnly = !canManage || !!busy;

  // Load the script into the editor when it changes (not on every refetch, so edits are kept).
  const loadedFor = useRef<string | null>(null);
  useEffect(() => {
    if (!s) return;
    const stamp = `${s.id}:${s.updatedAt}`;
    if (loadedFor.current === stamp) return;
    loadedFor.current = stamp;
    const d = toDraft(s);
    setDraft(d);
    setBaseline(fingerprint(d));
  }, [s]);

  useEffect(() => {
    setValidation(null);
    setExecId(null);
    setTestVersion(undefined);
    setTab("source");
    loadedFor.current = null;
  }, [scriptId]);

  // Show the latest run of this script in the console.
  useEffect(() => {
    if (execId === null && history.data?.etlExecutions?.length) setExecId(history.data.etlExecutions[0].id);
  }, [history.data]); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => {
    const warn = (e: BeforeUnloadEvent) => { if (dirty) { e.preventDefault(); e.returnValue = ""; } };
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, [dirty]);

  // Validation errors as editor markers on the script file.
  useEffect(() => {
    const model = monaco.editor.getModels().find((m) => m.uri.path.endsWith(`/etl-script/${scriptId}/${info.fileName}`));
    if (!model) return;
    const markers = (validation?.issues || []).filter((i) => i.line).map((i) => ({
      severity: monaco.MarkerSeverity.Error, message: i.message, startLineNumber: i.line!, endLineNumber: i.line!,
      startColumn: 1, endColumn: model.getLineMaxColumn(Math.min(i.line!, model.getLineCount())),
    }));
    monaco.editor.setModelMarkers(model, "etl-validation", markers);
  }, [validation, scriptId, info.fileName, tab]);

  const patch = (p: Partial<Draft>) => setDraft((d) => (d ? { ...d, ...p } : d));

  const select = (id: number | null) => {
    const go = () => {
      const next = new URLSearchParams(params);
      if (id) next.set("script", String(id)); else next.delete("script");
      setParams(next);
    };
    if (dirty && id !== scriptId) Modal.confirm({ title: "Discard unsaved changes?", okText: "Discard", okButtonProps: { danger: true }, onOk: go });
    else go();
  };

  const input = (d: Draft) => ({
    id: s.id, name: d.name, description: d.description, projectId: d.projectId, dependencies: d.dependencies,
    ...(d.sourceType === "file" ? { sourceType: "file", sourcePath: d.sourcePath } : { sourceType: "editor", source: d.source }),
    ...(language === "sql" ? { sqlConnectionId: d.sqlConnectionId } : { runtimeId: d.runtimeId }),
    settings: { ...d.settings, params: paramsFromText(d.paramsText) },
    envVars: d.envVars.filter((v) => v.name.trim()).map((v) => ({ name: v.name.trim(), value: v.value, secret: v.secret })),
    connectionRefs: d.connectionRefs.filter((r) => r.connectionId).map((r) => ({ alias: r.alias, connectionId: r.connectionId, role: r.role })),
  });

  const save = useCallback(async (quiet = false) => {
    if (!draft || !s) return false;
    let body;
    try { body = input(draft); } catch { message.error("Run parameters are not valid JSON"); setTab("settings"); return false; }
    setBusy("save");
    try {
      const { data } = await saveScript({ variables: { input: body } });
      const fresh = data.etlSaveScript;
      loadedFor.current = `${fresh.id}:${fresh.updatedAt}`;
      const d = toDraft(fresh);
      setDraft(d);
      setBaseline(fingerprint(d));
      script.refetch();
      scripts.refetch();
      if (!quiet) message.success("Saved");
      return true;
    } catch (e) {
      message.error(gqlError(e));
      return false;
    } finally {
      setBusy(null);
    }
  }, [draft, s]); // eslint-disable-line react-hooks/exhaustive-deps

  const saveRef = useRef(save);
  saveRef.current = save;
  const onMount: OnMount = (editor, m) => {
    editorRef.current = editor;
    editor.addCommand(m.KeyMod.CtrlCmd | m.KeyCode.KeyS, () => { if (canManage) saveRef.current(); });
  };

  const validate = async () => {
    if (!draft || !s) return;
    setBusy("validate");
    setValidation(null);
    try {
      const { data } = await validateScript({
        variables: {
          input: {
            scriptId: s.id, source: draft.source, dependencies: draft.dependencies,
            ...(language === "sql" ? { sqlConnectionId: draft.sqlConnectionId } : { runtimeId: draft.runtimeId }),
          },
        },
      });
      setValidation(data.etlValidateScript);
      data.etlValidateScript.ok ? message.success("Validation passed") : message.warning("Validation found problems");
    } catch (e) {
      message.error(gqlError(e));
    } finally {
      setBusy(null);
    }
  };

  const createVersion = async () => {
    if (dirty && !(await save(true))) return;
    setBusy("version");
    try {
      const { data } = await saveVersion({ variables: { scriptId: s.id, notes: notes.trim() || null } });
      const v = data.etlSaveScriptVersion;
      setValidation(v.validation);
      setVersionModal(false);
      setNotes("");
      v.validationStatus === "valid" ? message.success(`Version ${v.version} saved and validated`) : message.warning(`Version ${v.version} saved, but it did not pass validation`);
      setBottomTab("versions");
      script.refetch();
      scripts.refetch();
    } catch (e) {
      message.error(gqlError(e));
    } finally {
      setBusy(null);
    }
  };

  const runVersion = async (versionId: number, files?: TestFiles) => {
    setBusy("run");
    try {
      const { data } = await testRun({ variables: { scriptId: s.id, versionId, files } });
      setTestVersion(undefined);
      setExecId(data.etlTestRunScript.id);
      setBottomTab("console");
      history.refetch();
    } catch (e) {
      message.error(gqlError(e));
    } finally {
      setBusy(null);
    }
  };

  const requestTest = (version: { id: number; version: number }) => {
    if (language === "sql") void runVersion(version.id);
    else setTestVersion({ id: version.id, version: version.version, scriptId: s.id });
  };

  const restore = async (v: any) => {
    setBusy("restore");
    try {
      const { data } = await restoreVersion({ variables: { id: v.id } });
      const fresh = data.etlRestoreScriptVersion;
      loadedFor.current = `${fresh.id}:${fresh.updatedAt}`;
      const d = toDraft(fresh);
      setDraft(d);
      setBaseline(fingerprint(d));
      message.success(`Version ${v.version} copied into the working copy`);
      script.refetch();
    } catch (e) {
      message.error(gqlError(e));
    } finally {
      setBusy(null);
    }
  };

  const publish = async (v: any) => {
    setBusy("publish");
    try {
      await publishVersion({ variables: { id: v.id } });
      message.success(`Version ${v.version} published`);
      script.refetch();
      scripts.refetch();
    } catch (e) {
      message.error(gqlError(e));
    } finally {
      setBusy(null);
    }
  };

  const approve = async (v: any) => {
    setBusy("approve");
    try {
      await approveVersion({ variables: { id: v.id } });
      message.success(`Version ${v.version} approved for native execution`);
      script.refetch();
    } catch (e) {
      message.error(gqlError(e));
    } finally {
      setBusy(null);
    }
  };

  const remove = async () => {
    try {
      await deleteScript({ variables: { id: s.id } });
      message.success("Script deleted");
      loadedFor.current = null;
      setDraft(null);
      setBaseline(null);
      const next = new URLSearchParams(params);
      next.delete("script");
      setParams(next);
      scripts.refetch();
    } catch (e) {
      message.error(gqlError(e));
    }
  };

  const onRunFinished = useCallback(() => { script.refetch(); history.refetch(); }, []); // eslint-disable-line react-hooks/exhaustive-deps

  // Upload into the open script: requirements.txt / package.json go to the dependency file.
  const uploadInto = (file: File) => {
    if (file.size > MAX_FILE_BYTES) { message.error("Files larger than 1 MB are not accepted"); return false; }
    const reader = new FileReader();
    reader.onload = () => {
      const content = String(reader.result || "");
      const toDeps = !!info.dependencyFile && file.name.toLowerCase() === info.dependencyFile.name;
      patch(toDeps ? { dependencies: content } : { source: content });
      setTab(toDeps ? "dependencies" : "source");
      message.success(`${file.name} loaded into ${toDeps ? info.dependencyFile!.name : info.fileName}. Save to keep it.`);
    };
    reader.readAsText(file);
    return false;
  };

  const shownScripts = useMemo(
    () => (scripts.data?.etlScripts || []).filter((x: any) => !search || x.name.toLowerCase().includes(search.toLowerCase())),
    [scripts.data, search],
  );
  const latest = s?.versions?.length ? s.versions.reduce((a: any, b: any) => (b.version > a.version ? b : a)) : null;
  const runtime = (runtimes.data?.etlRuntimes || []).find((r: any) => r.id === draft?.runtimeId);
  const latestRuntime = (runtimes.data?.etlRuntimes || []).find((r: any) => r.id === latest?.runtimeId);
  const latestNeedsApproval = !!latest && ["native", "venv"].includes(latestRuntime?.mode) && !latest.nativeApproved;
  const fileSource = draft?.sourceType === "file";

  const editor = (value: string, lang: string, file: string, key: "source" | "dependencies") => (
    <Editor
      path={`etl-script/${scriptId}/${file}`}
      height="calc(100vh - 470px)"
      language={lang}
      value={value}
      onMount={onMount}
      onChange={(v) => patch({ [key]: v ?? "" } as Partial<Draft>)}
      loading={<Spin />}
      options={{ readOnly: readOnly || (fileSource && key === "source"), minimap: { enabled: false }, fontSize: 13, tabSize: language === "python" ? 4 : 2, scrollBeyondLastLine: false, automaticLayout: true, wordWrap: "on" }}
    />
  );

  return (
    <EtlShell title="Script Workspace" badge={<PhaseTag status="available" phase={2} />}>
      <div className="flex gap-3 items-start" style={{ minHeight: "calc(100vh - 170px)" }}>
        {/* Script list */}
        <div className="etl-card p-2" style={{ width: 270, flex: "0 0 270px" }}>
          <Select
            className="w-full mb-2" allowClear placeholder="All projects" value={projectFilter} options={projectOptions}
            onChange={(v) => { const next = new URLSearchParams(params); if (v) next.set("project", String(v)); else next.delete("project"); setParams(next); }}
          />
          <Input.Search allowClear className="mb-2" placeholder="Search scripts" onChange={(e) => setSearch(e.target.value)} />
          {canManage && <Button block type="primary" className="mb-2" icon={<i className="ti ti-plus" />} onClick={() => setCreating(true)}>New script</Button>}
          {scripts.loading && !scripts.data ? <div className="flex justify-center py-4"><Spin /></div> : shownScripts.length === 0 ? (
            <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="No scripts" />
          ) : (
            <div style={{ maxHeight: "calc(100vh - 330px)", overflow: "auto" }}>
              {shownScripts.map((x: any) => (
                <div
                  key={x.id}
                  onClick={() => select(x.id)}
                  className="px-2 py-2 rounded cursor-pointer"
                  style={{ background: x.id === scriptId ? "#eef2ff" : undefined, borderBottom: "1px solid #f1f3f5" }}
                >
                  <div className="flex items-center gap-2">
                    <i className={`ti ti-${LANGUAGE_ICON[x.language]}`} />
                    <span className="font-medium truncate" style={{ flex: 1 }}>{x.name}</span>
                    {x.publishedVersion && <Tooltip title={`Published v${x.publishedVersion}`}><Badge status="success" /></Tooltip>}
                  </div>
                  <div className="text-xs text-gray-500">{LANGUAGE_LABEL[x.language]} · {x.currentVersion ? `v${x.currentVersion}` : "no versions"}</div>
                </div>
              ))}
            </div>
          )}
        </div>

        {/* Editor */}
        <div style={{ flex: 1, minWidth: 0 }}>
          {!scriptId ? (
            <div className="etl-card p-5"><Empty description={canManage ? "Choose a script or create a new one" : "Choose a script"} /></div>
          ) : script.error ? (
            <Alert type="error" showIcon message={gqlError(script.error)} />
          ) : !s || !draft ? (
            <div className="etl-card p-5 flex justify-center"><Spin /></div>
          ) : (
            <>
              <div className="etl-card p-3 mb-3">
                <div className="flex justify-between items-center flex-wrap gap-2 mb-2">
                  <Space wrap>
                    <i className={`ti ti-${LANGUAGE_ICON[language]}`} style={{ fontSize: 20 }} />
                    <span className="font-semibold text-base">{s.name}</span>
                    <Tag className="m-0">{LANGUAGE_LABEL[language]}</Tag>
                    {language !== "sql" && runtime && <Tag className="m-0">{runtime.name}</Tag>}
                    {language !== "sql" ? runtime && <ModeTag mode={runtime.mode} /> : <Tag color="blue" className="m-0">Direct database driver</Tag>}
                    {fileSource && <Tooltip title="Trusted file on the server; edit the file itself, then save to refresh"><Tag className="m-0 etl-mono">{draft.sourcePath}</Tag></Tooltip>}
                    {latest ? <Tag className="m-0">Latest v{latest.version}</Tag> : <Tag className="m-0">No versions</Tag>}
                    {s.publishedVersion && <Tag color="green" className="m-0">Published v{s.publishedVersion}</Tag>}
                    {dirty && <Tag color="gold" className="m-0">Unsaved changes</Tag>}
                  </Space>
                  {canManage && (
                    <Space wrap>
                      {!fileSource && <Upload beforeUpload={uploadInto} showUploadList={false} accept={`${info.fileName.slice(info.fileName.lastIndexOf("."))},.txt,.json,.sql,.py,.js,.mjs,.cjs`}>
                        <Button disabled={!!busy} icon={<i className="ti ti-upload" />}>Upload</Button>
                      </Upload>}
                      <Tooltip title="Ctrl+S"><Button disabled={!dirty || !!busy} loading={busy === "save"} icon={<i className="ti ti-device-floppy" />} onClick={() => save()}>Save</Button></Tooltip>
                      <Button disabled={!!busy} loading={busy === "validate"} icon={<i className="ti ti-checks" />} onClick={validate}>Validate</Button>
                      <Button disabled={!!busy} loading={busy === "version"} icon={<i className="ti ti-git-commit" />} onClick={() => setVersionModal(true)}>Save version</Button>
                      <Tooltip title={!latest ? "Save a version first" : latest.validationStatus !== "valid" ? `v${latest.version} did not pass validation` : latestNeedsApproval ? `v${latest.version} runs natively and needs administrator approval (Versions tab)` : dirty ? `Runs v${latest.version}; unsaved edits are not included` : `Run v${latest.version} in an isolated container`}>
                        <Button type="primary" disabled={!!busy || !latest || latest.validationStatus !== "valid" || latestNeedsApproval} loading={busy === "run"} icon={<i className="ti ti-player-play" />} onClick={() => requestTest(latest)}>Test run</Button>
                      </Tooltip>
                      <Popconfirm title="Delete this script?" description="Its versions and test-run history are deleted too." okButtonProps={{ danger: true }} onConfirm={remove}>
                        <Button danger disabled={!!busy} icon={<i className="ti ti-trash" />} />
                      </Popconfirm>
                    </Space>
                  )}
                </div>
                {!canManage && <Alert className="mb-2" type="info" showIcon message="Read-only: you need the Manage ETL Scheduler permission to edit or run scripts." />}
                {fileSource && <Alert className="mb-2" type="info" showIcon message={`Trusted file: ${draft.sourcePath} in ${runtime?.workingDirectory || "the runtime's working directory"}`} description="The editor shows the file read-only. Change the file on the server, then Save version: the new content is validated and needs approval again." />}
                <Tabs
                  activeKey={tab}
                  onChange={setTab}
                  items={[
                    { key: "source", label: <span className="etl-mono">{info.fileName}</span>, children: tab === "source" && editor(draft.source, info.monaco, info.fileName, "source") },
                    ...(info.dependencyFile ? [{ key: "dependencies", label: <span className="etl-mono">{info.dependencyFile.name}</span>, children: tab === "dependencies" && editor(draft.dependencies, info.dependencyFile.monaco, info.dependencyFile.name, "dependencies") }] : []),
                    {
                      key: "settings", label: <span><i className="ti ti-adjustments me-1" />Settings{language !== "sql" ? ", variables & connections" : ""}</span>,
                      children: (
                        <div style={{ maxHeight: "calc(100vh - 470px)", overflow: "auto" }}>
                          <SettingsPanel
                            language={language} draft={draft} onChange={patch} disabled={readOnly} projects={projectOptions}
                            runtimes={runtimes.data?.etlRuntimes || []} connections={connections.data?.etlConnections || []}
                            nativeEnabled={!!nativeStatus.data?.etlNativeStatus?.enabled} canApprove={canApprove} canManage={canManage}
                            nativePlatform={nativeStatus.data?.etlNativeStatus?.platform}
                          />
                        </div>
                      ),
                    },
                  ]}
                />
                {validation && <ValidationResult v={validation} onLine={(line) => { setTab("source"); setTimeout(() => { editorRef.current?.revealLineInCenter(line); editorRef.current?.setPosition({ lineNumber: line, column: 1 }); editorRef.current?.focus(); }, 50); }} onClose={() => setValidation(null)} />}
              </div>

              <div className="etl-card p-3">
                <Tabs
                  activeKey={bottomTab}
                  onChange={setBottomTab}
                  items={[
                    { key: "console", label: <span><i className="ti ti-terminal-2 me-1" />Run console</span>, children: <RunConsole executionId={execId} canManage={canManage} onFinished={onRunFinished} /> },
                    {
                      key: "versions", label: <span><i className="ti ti-versions me-1" />Versions ({s.versions.length})</span>,
                      children: <VersionsPanel language={language} versions={s.versions} publishedVersion={s.publishedVersion} canManage={canManage} busy={!!busy}
                        runtimes={runtimes.data?.etlRuntimes || []} canApprove={canApprove} onApprove={approve}
                        onTest={requestTest} onRestore={restore} onPublish={publish} onShowRun={(id) => { setExecId(id); setBottomTab("console"); }} />,
                    },
                    {
                      key: "history", label: <span><i className="ti ti-history me-1" />Run history</span>,
                      children: (
                        <Table
                          size="small" rowKey="id" loading={history.loading} dataSource={history.data?.etlExecutions || []} pagination={false}
                          locale={{ emptyText: "No runs yet" }}
                          onRow={(r: any) => ({ onClick: () => { setExecId(r.id); setBottomTab("console"); }, style: { cursor: "pointer" } })}
                          columns={[
                            { title: "Run", dataIndex: "id", render: (v) => `#${v}` },
                            { title: "Version", dataIndex: "scriptVersion", render: (v) => `v${v}` },
                            { title: "Status", dataIndex: "status", render: (v) => <RunStatusTag status={v} /> },
                            { title: "Exit", dataIndex: "exitCode", render: (v) => v ?? "—" },
                            { title: "Duration", dataIndex: "durationMs", render: fmtDuration },
                            { title: "Started", dataIndex: "startedAt", render: fmtTime },
                            { title: "Error", dataIndex: "error", ellipsis: true, render: (v) => v || "" },
                          ]}
                        />
                      ),
                    },
                  ]}
                />
              </div>
            </>
          )}
        </div>
      </div>

      <NewScriptModal
        open={creating} onClose={() => setCreating(false)} projects={projectOptions} defaultProject={projectFilter}
        onCreate={async (values) => {
          try {
            const { data } = await saveScript({ variables: { input: values } });
            setCreating(false);
            scripts.refetch();
            select(data.etlSaveScript.id);
            message.success("Script created");
          } catch (e) {
            message.error(gqlError(e));
          }
        }}
      />

      {testVersion && testVersion.scriptId === s?.id && <TestRunDialog version={testVersion.version} projectId={s.projectId ?? null}
        busy={busy === "run"} onCancel={() => setTestVersion(undefined)} onRun={(files) => void runVersion(testVersion.id, files)} />}
      <Modal
        title="Save version" open={versionModal} onCancel={() => setVersionModal(false)} onOk={createVersion} okText="Save version"
        confirmLoading={busy === "version" || busy === "save"} destroyOnHidden
      >
        <p className="text-gray-600">
          {dirty ? "Your unsaved edits are saved first. " : ""}The working copy (script, dependency file and settings) is stored as
          an immutable version {latest ? `v${latest.version + 1}` : "v1"} and validated. Only valid versions can be test-run and published.
        </p>
        <Input.TextArea rows={3} maxLength={1000} placeholder="What changed (optional)" value={notes} onChange={(e) => setNotes(e.target.value)} />
      </Modal>
    </EtlShell>
  );
}

function ValidationResult({ v, onLine, onClose }: { v: Validation; onLine: (line: number) => void; onClose: () => void }) {
  return (
    <Alert
      className="mt-2"
      closable
      onClose={onClose}
      type={v.ok ? "success" : "error"}
      showIcon
      message={v.ok ? "Validation passed" : `Validation failed: ${v.issues.length} problem${v.issues.length === 1 ? "" : "s"}`}
      description={
        <div>
          {v.checks.map((c) => (
            <div key={c.name} className="text-sm"><i className={`ti ti-${c.ok ? "check text-green-600" : "x text-red-600"} me-1`} /><b>{c.name}:</b> <span className="etl-mono" style={{ whiteSpace: "pre-wrap" }}>{c.message}</span></div>
          ))}
          {v.issues.filter((i) => i.line).map((i, n) => (
            <div key={n} className="text-sm"><a onClick={() => onLine(i.line!)}>Line {i.line}</a>: <span className="etl-mono">{i.message}</span></div>
          ))}
        </div>
      }
    />
  );
}

function NewScriptModal({ open, onClose, onCreate, projects, defaultProject }: {
  open: boolean; onClose: () => void; onCreate: (input: any) => Promise<void>; projects: { value: number; label: string }[]; defaultProject?: number;
}) {
  const [form] = Form.useForm();
  const [language, setLanguage] = useState<ScriptLanguage>("python");
  const [files, setFiles] = useState<{ source?: { name: string; text: string }; dependencies?: { name: string; text: string } }>({});
  const [saving, setSaving] = useState(false);
  const info = LANGUAGES[language];

  useEffect(() => { if (open) { setFiles({}); setLanguage("python"); } }, [open]);

  const read = (file: File, key: "source" | "dependencies") => {
    if (file.size > MAX_FILE_BYTES) { message.error("Files larger than 1 MB are not accepted"); return false; }
    const r = new FileReader();
    r.onload = () => {
      setFiles((f) => ({ ...f, [key]: { name: file.name, text: String(r.result || "") } }));
      if (key === "source" && !form.getFieldValue("name")) form.setFieldsValue({ name: file.name.replace(/\.[^.]+$/, "") });
    };
    r.readAsText(file);
    return false;
  };

  const submit = async () => {
    const v = await form.validateFields();
    setSaving(true);
    await onCreate({
      name: v.name, description: v.description, projectId: v.projectId ?? null, language,
      source: files.source?.text ?? info.template,
      dependencies: info.dependencyFile ? files.dependencies?.text ?? info.dependencyFile.template : "",
    });
    setSaving(false);
  };

  return (
    <Modal title="New script" open={open} onCancel={onClose} onOk={submit} okText="Create" confirmLoading={saving} destroyOnHidden width={600}>
      <Form form={form} layout="vertical" preserve={false} initialValues={{ projectId: defaultProject }}>
        <Form.Item label="Language">
          <Segmented<ScriptLanguage> value={language} onChange={(l) => { setLanguage(l); setFiles({}); }} options={Object.values(LANGUAGES).map((l) => ({ value: l.key, label: l.label }))} />
        </Form.Item>
        <Form.Item name="name" label="Name" rules={[{ required: true, whitespace: true, message: "Enter a name" }, { max: 150 }]}><Input placeholder="e.g. aacc-loader" /></Form.Item>
        <Form.Item name="projectId" label="Project"><Select allowClear placeholder="No project" options={projects} /></Form.Item>
        <Form.Item name="description" label="Description"><Input.TextArea rows={2} maxLength={1000} /></Form.Item>
        <Form.Item label="Start from" extra={`Without an uploaded file the starter ${info.fileName} is used.`}>
          <Space wrap>
            <Upload beforeUpload={(f) => read(f, "source")} showUploadList={false} accept={language === "python" ? ".py" : language === "node" ? ".js,.mjs,.cjs" : ".sql,.txt"}>
              <Button icon={<i className="ti ti-upload" />}>{files.source ? files.source.name : `Upload ${info.fileName.slice(info.fileName.lastIndexOf("."))} file`}</Button>
            </Upload>
            {info.dependencyFile && (
              <Upload beforeUpload={(f) => read(f, "dependencies")} showUploadList={false} accept={info.dependencyFile.name.endsWith(".json") ? ".json" : ".txt"}>
                <Button icon={<i className="ti ti-upload" />}>{files.dependencies ? files.dependencies.name : `Upload ${info.dependencyFile.name}`}</Button>
              </Upload>
            )}
          </Space>
        </Form.Item>
      </Form>
    </Modal>
  );
}
