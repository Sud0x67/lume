import { DisposalClient } from "./disposal-client";
import React, { useEffect, useState, useCallback } from "react";
import { createRoot } from "react-dom/client";
import { request, closeSqlSession, ApiError, terminal, operationTerminal } from "./api";
import type { SqlSessionInfo, ControlOperation } from "./api";
import {SqlClient} from "./sql-client";
import type {SqlTicket} from "./sql-client";
import { ControlClient } from "./control-client";
import type { ControlTicket,ControlBody } from "./control-client";
import { ControlStatus } from "./components/ControlStatus";
import type {
  Job,
  Cluster,
  Graph,
  PlanNode,
  SchemaField,
  Submission,
  Diagnostic,
  Worker,
} from "./api";
import "./style.css";
import { CheckpointPanel } from "./components/CheckpointPanel";
import { RestoreDialog } from "./components/RestoreDialog";
import type { Checkpoint } from "./api";
const example = `-- 同一条 SQL，统一处理流与批\nSET 'execution.runtime-mode' = 'streaming';\n\nCREATE TABLE IF NOT EXISTS orders (\n    user_id BIGINT,\n    amount DECIMAL(18, 2),\n    event_time TIMESTAMP(3),\n    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND\n) WITH (\n    'connector' = 'datagen',\n    'number-of-rows' = '18',\n    'rows-per-second' = '12',\n    'fields.user_id.start' = '1',\n    'fields.user_id.end' = '3'\n);\n\nSELECT user_id, window_start, window_end, SUM(amount) AS total\nFROM TABLE(\n    TUMBLE(TABLE orders, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)\n)\nGROUP BY user_id, window_start, window_end;`;
const icons: Record<string, string> = {
  overview: "◫",
  sql: "⌘",
  jobs: "⧉",
  workers: "▤",
  catalog: "▦",
};
const nav = [
  ["overview", "集群概览"],
  ["sql", "SQL 工作台"],
  ["jobs", "作业管理"],
  ["workers", "计算节点"],
  ["catalog", "数据目录"],
];
const labels: Record<string, string> = {
  created: "待部署",
  deploying: "部署中",
  running: "运行中",
  succeeded: "已完成",
  stopped: "已停止",
  failed: "失败",
  cancelled: "已取消",
  cancelling: "取消中",
  recovering: "恢复中",
};
const date = (n: number | null | undefined) =>
  n ? new Date(n).toLocaleString("zh-CN", { hour12: false }) : "—";
function storageSize(value?: string) {
  if (value === undefined || !Number.isFinite(Number(value))) return "未采集";
  let bytes = Number(value);
  const units = ["B", "KB", "MB", "GB", "TB"];
  let unit = 0;
  while (bytes >= 1024 && unit < units.length - 1) {
    bytes /= 1024;
    unit++;
  }
  return `${bytes.toFixed(unit ? 1 : 0)} ${units[unit]}`;
}
function Badge({ state }: { state: string }) {
  return (
    <span className={`badge ${state}`}>
      <i />
      {labels[state] || state}
    </span>
  );
}
function GraphView({
  graph,
  onNode,
}: {
  graph: Graph;
  onNode?: (node: PlanNode) => void;
}) {
  const marker = `lume-edge-${React.useId().replace(/[^a-zA-Z0-9]/g, "")}`;
  const card = (node: PlanNode, index: number, style?: React.CSSProperties) => <button
    key={node.id} data-node-id={node.id}
    className={`graph-node ${node.inputs.length === 0 ? "source" : index === graph.nodes.length - 1 ? "sink" : ""}`}
    style={style} onClick={() => onNode?.(node)}>
    <span className="node-symbol">{node.inputs.length === 0 ? "↗" : node.label.includes("Aggregate") ? "Σ" : node.label === "Sink" || node.label === "Finalize" ? "↘" : "◇"}</span>
    <span className="node-index">{node.id.padStart(2, "0")}</span>
    <strong>{node.label}</strong>
    <small>{node.detail.length > 60 ? node.detail.slice(0, 60) + "…" : node.detail}</small>
    <span className="node-footer">{node.worker_pid ? `Worker PID ${node.worker_pid}` : node.label.endsWith("Exchange") ? "字节额度 · 有序传输" : graph.execution ? "规划节点 · 未部署" : node.label === "Blocking Shuffle" ? "封存分区 · 分阶段消费" : node.label.startsWith("Compute ") || node.label === "Finalize" ? "尚无执行位置记录" : "单任务 · 并行度 1"}</span>
  </button>;
  const children = new Map<string, number>();
  for (const node of graph.nodes) for (const input of node.inputs) children.set(input, (children.get(input) ?? 0) + 1);
  const branched = graph.nodes.some(node => node.inputs.length > 1 || (children.get(node.id) ?? 0) > 1);
  if (!branched) return <div className="dag-scroll"><div className="dag" style={{minWidth:graph.nodes.length*215}}>
    {graph.nodes.map((node,index)=><React.Fragment key={node.id}>{index>0&&<span className="flow-line">→</span>}{card(node,index)}</React.Fragment>)}
  </div></div>;
  // Lay out the actual input edges; peer partition tasks share a column.
  const levels = new Map<string, number>();
  for (let pass=0;pass<graph.nodes.length;pass++) for (const node of graph.nodes) {
    if (!levels.has(node.id) && node.inputs.every(input=>levels.has(input))) levels.set(node.id,node.inputs.length?1+Math.max(...node.inputs.map(input=>levels.get(input)!)):0);
  }
  const columns = new Map<number, PlanNode[]>();
  for (const node of graph.nodes) {const level=levels.get(node.id)??0;columns.set(level,[...(columns.get(level)??[]),node]);}
  const height=Math.max(...[...columns.values()].map(nodes=>nodes.length))*155+24;
  const width=columns.size*240;
  const positions=new Map<string,{x:number;y:number}>();
  for (const [level,nodes] of columns) nodes.forEach((node,index)=>positions.set(node.id,{x:level*240+12,y:(height-nodes.length*155)/2+index*155+16}));
  return <div className="dag-scroll"><div className="dag-branched" aria-label="并行执行图" style={{width,height}}>
    <svg width={width} height={height} aria-hidden="true">
      <defs><marker id={marker} viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z" fill="#91a77d"/></marker></defs>
      {graph.nodes.flatMap(node=>node.inputs.map(input=>{const from=positions.get(input),to=positions.get(node.id);if(!from||!to)return null;const x=from.x+170,y=from.y+61.5,mid=(x+to.x)/2;return <path key={`${input}-${node.id}`} data-from={input} data-to={node.id} d={`M ${x} ${y} C ${mid} ${y}, ${mid} ${to.y+61.5}, ${to.x-4} ${to.y+61.5}`} fill="none" stroke="#91a77d" strokeWidth="1.5" markerEnd={`url(#${marker})`}/>;}))}
    </svg>
    {graph.nodes.map((node,index)=>{const p=positions.get(node.id)!;return card(node,index,{position:"absolute",left:p.x,top:p.y});})}
  </div></div>;
}

function ResultTable({
  schema,
  rows,
}: {
  schema: SchemaField[];
  rows: unknown[][];
}) {
  return (
    <div className="table-scroll">
      <table>
        <thead>
          <tr>
            {schema.map((field, i) => (
              <th key={i}>
                {field.name}
                <small>{field.type}</small>
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.length ? (
            rows.map((row, i) => (
              <tr key={i}>
                {row.map((value, j) => (
                  <td key={j}>
                    {value === null ? <em>NULL</em> : String(value)}
                  </td>
                ))}
              </tr>
            ))
          ) : (
            <tr>
              <td colSpan={schema.length || 1} className="empty-cell">
                暂无结果，等待作业产生数据。
              </td>
            </tr>
          )}
        </tbody>
      </table>
    </div>
  );
}
function App() {
  const [page, setPage] = useState("sql"),
    [sql, setSql] = useState(localStorage.getItem("lume.sql") || example),
    [session, setSession] = useState(""),
    [sqlClient] = useState(()=>new SqlClient()),
    [sqlTicket,setSqlTicket] = useState<SqlTicket|null>(()=>sqlClient.ticket()),
    [cluster, setCluster] = useState<Cluster | null>(null),
    [jobs, setJobs] = useState<Job[]>([]),
    [workers,setWorkers] = useState<Worker[]>([]),
    [selected, setSelected] = useState<Job | null>(null),
    [graph, setGraph] = useState<Graph | null>(null),
    [planView,setPlanView]=useState("physical"),
    [node, setNode] = useState<PlanNode | null>(null),
    [diagnostic, setDiagnostic] = useState<Diagnostic | null>(null),
    [busy, setBusy] = useState(false),
    [sessionBusy,setSessionBusy] = useState(false),
    [disposalClient]=useState(()=>new DisposalClient()),
    [disposalTicket,setDisposalTicket]=useState(()=>disposalClient.ticket()),
    [disposalBusy,setDisposalBusy]=useState(false),
    [disposalMessage,setDisposalMessage]=useState(""),
    [sessionInfo,setSessionInfo] = useState<SqlSessionInfo|null>(null),
    [notice, setNotice] = useState(""),
    [resultTab, setResultTab] = useState("plan"),
    [jobTab, setJobTab] = useState("overview"),
    [tables, setTables] = useState<{ name: string; schema: SchemaField[] }[]>(
      [],
    ),
    [admin, setAdmin] = useState<{
      schema: SchemaField[];
      rows: unknown[][];
    } | null>(null),
    [connected, setConnected] = useState(false),
    [restoreOpen, setRestoreOpen] = useState(false),
    [controlClient] = useState(()=>new ControlClient()),
    [controlTickets,setControlTickets] = useState<ControlTicket[]>(()=>controlClient.tickets()),
    [controlOperations,setControlOperations] = useState<ControlOperation[]>([]);
  const partitionedDistinct = !!selected?.relational_stages?.some(s => s.label === "Partition Distinct");
  async function disposeSavepoint(location:string){
    setDisposalBusy(true);setDisposalMessage("");
    try{
      const receipt=await disposalClient.send(location);
      setDisposalMessage(`保存点已释放，确认移除 ${receipt.reclaimed_files} 个受管文件；已发布输出保留。`);
      if(selected){const value=await request<Job>(`/jobs/${selected.id}`).catch(()=>undefined);if(value)setSelected(current=>current?.id===selected.id?value:current);}
    }catch(error){setDisposalMessage(String(error));}
    finally{setDisposalTicket(disposalClient.ticket());setDisposalBusy(false);}
  }
  const refresh = useCallback(async () => {
    try {
      const [c, j, w] = await Promise.all([
        request<Cluster>("/cluster"),
        request<{ items: Job[] }>("/jobs"),
        request<{ items: Worker[] }>("/workers"),
      ]);
      setCluster(c);
      setJobs(j.items);
      setWorkers(w.items);
      setConnected(true);
    } catch {
      setConnected(false);
    }
  }, []);
  useEffect(() => {
    void refresh();
    const timer = setInterval(() => void refresh(), 1500);
    return () => clearInterval(timer);
  }, [refresh]);
  useEffect(() => {
    if(!cluster?.instance_id)return;
    let stopped=false;
    async function resume(){
      let id=sessionStorage.getItem("lume.sql-session.v1");
      let info:SqlSessionInfo|null=null;
      if(id){try{info=await request<SqlSessionInfo>(`/sql/sessions/${id}`);}catch(error){if(error instanceof ApiError&&error.status===404)id=null;else throw error;}}
      if(stopped)return;
      if(info?.state==="closed"){
        sessionStorage.removeItem("lume.sql-session.v1");setSession("");setSessionInfo(info);setTables([]);
        setNotice(info.close_reason==="idle_timeout"?"SQL 会话已过期。已提交的作业继续运行，可新建会话。":"SQL 会话已关闭。已提交的作业继续运行，可新建会话。");return;
      }
      if(!id){info=await request<SqlSessionInfo>("/sql/sessions",{});id=info.id;}
      if(!stopped){sessionStorage.setItem("lume.sql-session.v1",id);setSession(id);setSessionInfo(info);}
    }
    void resume().catch(()=>{if(!stopped)setNotice("无法恢复 SQL 会话，请确认服务已连接后刷新页面。");});
    return()=>{stopped=true;};
  }, [cluster?.instance_id]);
  useEffect(() => {
    localStorage.setItem("lume.sql", sql);
  }, [sql]);
  useEffect(() => {
    if(!session)return;
    let stopped=false;
    const inspect=async()=>{
      const info=await request<SqlSessionInfo>(`/sql/sessions/${session}`);
      if(stopped)return;
      setSessionInfo(info);setTables(info.tables||[]);
      if(info.state==="closed"){
        if(sessionStorage.getItem("lume.sql-session.v1")===session)sessionStorage.removeItem("lume.sql-session.v1");
        setSession("");
        setNotice(info.close_reason==="idle_timeout"?"SQL 会话已过期。已提交的作业继续运行，可新建会话。":"SQL 会话已关闭。已提交的作业继续运行，可新建会话。");
      }
    };
    void inspect().catch(()=>{});
    const timer=cluster?.capabilities.sql_session_lifecycle?setInterval(()=>void inspect().catch(()=>{}),1500):undefined;
    return()=>{stopped=true;if(timer)clearInterval(timer);};
  }, [session,busy,cluster?.capabilities.sql_session_lifecycle]);
  async function changeSqlSession(close:boolean){
    if(busy||sessionBusy||sqlTicket||!cluster)return;
    setSessionBusy(true);
    try{
      if(close&&session){
        const info=await closeSqlSession(session,cluster.instance_id);
        sessionStorage.removeItem("lume.sql-session.v1");setSession("");setSessionInfo(info);setTables([]);
        setNotice(info.close_reason==="idle_timeout"?"SQL 会话已过期。已提交的作业继续运行，可新建会话。":"SQL 会话已关闭。已提交的作业继续运行，可新建会话。");
      }else if(!close){
        const info=await request<SqlSessionInfo>("/sql/sessions",{});
        sessionStorage.setItem("lume.sql-session.v1",info.id);setSession(info.id);setSessionInfo(info);setTables(info.tables||[]);setNotice("新的 SQL 会话已就绪。");
      }
    }catch(error){setNotice(String(error));}finally{setSessionBusy(false);}
  }
  useEffect(() => {
    if (!selected) return;
    const fetchJob = () =>
      request<Job>(`/jobs/${selected.id}`)
        .then((job) =>
          setSelected((current) => (current?.id === job.id ? job : current)),
        )
        .catch(() => {});
    void fetchJob();
    const timer = setInterval(() => void fetchJob(), 800);
    return () => clearInterval(timer);
  }, [selected?.id]);
  async function run(explain = false) {
    if (busy || sessionBusy || !session || (sqlTicket&&!explain)) return;
    setBusy(true);
    setDiagnostic(null);
    setNotice("");
    setAdmin(null);
    setSelected(null);
    setGraph(null);
    try {
      if (explain) {
        const r = await request<{ plans: Graph[] }>("/sql/explain", {
          sql,
          session_id: session,
        });
        setGraph(r.plans.at(-1) || null);
        setPlanView("physical");setNode(null);
        setResultTab("plan");
        setSelected(null);
        setNotice("计划已生成，尚未执行作业。");
      } else {
        const pending=sqlClient.send(session,sql,cluster?.instance_id||"",!!cluster?.capabilities.durable_sql);
        setSqlTicket(sqlClient.ticket());
        const r=await pending;
        await presentSubmission(r);

      }
    } catch (error) {
      setDiagnostic(
        error instanceof ApiError
          ? error.diagnostic
          : { code: "ConnectionError", message: String(error) },
      );
    } finally {
      setSqlTicket(sqlClient.ticket());
      setBusy(false);
    }
  }
  async function presentSubmission(r:Submission){
    setAdmin(null);setSelected(null);setGraph(null);
    if(r.code)setDiagnostic({code:r.code,message:r.message||"SQL 执行失败",span:r.span});else setDiagnostic(null);
    const jobId = r.job_ids.at(-1);
    if (jobId) {
      const job = await request<Job>(`/jobs/${jobId}`);
      setSelected(job);
      setGraph(job.graph || null);
      setResultTab("results");
      setNotice(`已提交 ${r.job_ids.length} 个作业`);
    } else {
      const last = r.results.filter((r) => r.kind === "rows" || r.kind === "explain").at(-1);
      if (last?.kind === "rows" && last.schema && last.rows) {
        setAdmin({ schema: last.schema, rows: last.rows });
        setResultTab("results");
      } else if (last?.kind === "explain" && last.graph) {
        setGraph(last.graph);setPlanView("physical");setNode(null);
        setResultTab("plan");
      }
      setNotice(
        r.results
          .map((r) => r.message)
          .filter(Boolean)
          .join(" · ") || "执行完成",
      );
    }
    await refresh();
  }
  async function retrySql(){
    if(!sqlTicket||busy)return;setBusy(true);setDiagnostic(null);
    try{const r=await sqlClient.send(sqlTicket.session,sqlTicket.sql,cluster?.instance_id||"",!!cluster?.capabilities.durable_sql);await presentSubmission(r);}
    catch(error){setDiagnostic(error instanceof ApiError?error.diagnostic:{code:"ConnectionError",message:String(error)});}
    finally{setSqlTicket(sqlClient.ticket());setBusy(false);}
  }
  async function cancel(job: Job) {
    try {
      await sendControl(`/jobs/${job.id}/actions`, { action: "cancel" });
      setSelected(await request<Job>(`/jobs/${job.id}`));
      await refresh();
    } catch (error) {
      setNotice(String(error));
    }
  }
  async function recordControl(operation:ControlOperation){
    setControlOperations(previous=>{
      const found=previous.find(op=>op.id===operation.id);
      if(found&&(BigInt(found.revision)>BigInt(operation.revision)||(BigInt(found.revision)===BigInt(operation.revision)&&found.instance_id===operation.instance_id)))return previous;
      return [...previous.filter(op=>op.id!==operation.id),operation].slice(-16);
    });
    if(operationTerminal(operation.state)){
      controlClient.settle(operation.id);setControlTickets(controlClient.tickets());
      const messages:Record<string,string>={failed:"操作失败，请查看操作错误。",cancelled:"操作已取消。",superseded:"作业先于操作完成，请查看实际终态。",recovery_required:"原操作结果尚不能确认，请核对错误与恢复点。"};
      setNotice(operation.state!=="succeeded"?messages[operation.state]||"操作已结束":operation.kind==="stop"?"保存完成，作业已停止，可从最新恢复点继续。":operation.kind==="restore"?"恢复已完成，可查看作业运行状态。":operation.kind==="cancel"?(operation.outcome==="already_terminal"?"作业已经结束，无需再次取消。":"作业已取消。"):"Savepoint 已完成。停止作业后，可从最新恢复点继续。");
      try{
        const job=await request<Job>(`/jobs/${operation.job_id}`);
        setSelected(current=>current?.id===job.id?job:current);
        await refresh();
      }catch{/* The operation result stays visible even if the job view is unavailable. */}
    }
  }
  async function sendControl(path:string,body:ControlBody){
    try{
      const pending=controlClient.send(path,body,cluster?.instance_id||"",!!cluster?.capabilities.durable_controls);
      setControlTickets(controlClient.tickets());
      const operation=await pending;
      await recordControl(operation);return operation;
    }finally{setControlTickets(controlClient.tickets());}
  }
  useEffect(()=>{
    let stopped=false;
    async function poll(){
      await Promise.all(controlTickets.filter(ticket=>ticket.operation_id&&(ticket.instance_id===cluster?.instance_id||cluster?.capabilities.durable_controls)).map(async ticket=>{
        try{
          const operation=await request<ControlOperation>(`/operations/${encodeURIComponent(ticket.operation_id!)}`);
          if(!stopped)await recordControl(operation);
        }catch{/* Keep the exact ticket. An explicit retry can recover a lost response. */}
      }));
    }
    void poll();const timer=setInterval(()=>void poll(),600);
    return()=>{stopped=true;clearInterval(timer);};
  },[controlTickets,cluster?.instance_id,cluster?.capabilities.durable_controls]);
  async function retryControl(ticket:ControlTicket){
    try{
      if(ticket.instance_id!==cluster?.instance_id&&!cluster?.capabilities.durable_controls)throw new Error("服务实例已改变，请核对原操作。");
      const operation=ticket.operation_id
        ?await request<ControlOperation>(`/operations/${encodeURIComponent(ticket.operation_id)}`)
        :await sendControl(ticket.path,ticket.body);
      if(ticket.operation_id)await recordControl(operation);
      if(operation.kind==="restore"){
        const job=await request<Job>(`/jobs/${operation.job_id}`);openJob(job);
      }
    }catch(error){setNotice(error instanceof Error?error.message:String(error));}
  }
  async function snapshotAction(action: string) {
    if (!selected) return;
    try {
      const operation=await sendControl(`/jobs/${selected.id}/actions`,{action});
      if(!operationTerminal(operation.state))setNotice(action==="stop"?"已请求保存并停止，等待操作完成。":"Savepoint 请求已接收，正在执行。");
    }catch(error){setNotice(error instanceof Error?error.message:String(error));}
  }
  async function restoreLocation(location: string, parallelism?: number) {
    const response=await sendControl("/jobs/restore",parallelism===undefined?{location}:{location,parallelism});
    const job=await request<Job>(`/jobs/${response.job_id}`);
    openJob(job);
    setNotice(operationTerminal(response.state)?"恢复操作已结束，请查看实际作业状态。":"恢复请求已接收，正在加载恢复状态。");
    await refresh();
  }
  async function restoreSnapshot(point: Pick<Checkpoint, "location">) {
    try {
      await restoreLocation(point.location);
      setJobTab("checkpoints");
    } catch (error) {
      setNotice(error instanceof Error ? error.message : String(error));
    }
  }
  function openJob(job: Job) {
    setNotice("");
    setSelected(job);
    setJobTab("overview");
    setNode(null);
    setPage("detail");
  }
  const activeGraph = selected?.graph || graph;
  const displayedError = diagnostic || selected?.error;
  const outputRows = admin?.rows || selected?.rows || [];
  const outputSchema = admin?.schema || selected?.schema || [];
  return (
    <div className="app-shell">
      {restoreOpen && (
        <RestoreDialog
          keyGroups={cluster?.capabilities.key_groups}
          onClose={() => setRestoreOpen(false)}
          onRestore={restoreLocation}
        />
      )}
      <aside className="sidebar">
        <a
          href="#"
          className="brand"
          onClick={(e) => {
            e.preventDefault();
            setPage("overview");
          }}
        >
          <span className="brand-mark">l</span>
          <span>
            lume<span className="brand-period">.</span>
          </span>
        </a>
        <div className="workspace">
          <span className="workspace-icon">L</span>
          <div>
            <strong>{cluster?.mode === "coordinator" ? "计算工作空间" : "本地工作空间"}</strong>
            <small>{cluster?.mode === "coordinator" ? "WORKER POOL" : "LOCAL CLUSTER"}</small>
          </div>
          <span className="chevron">⌄</span>
        </div>
        <div className="nav-label">工作空间</div>
        <nav>
          {nav.map(([key, label]) => (
            <button
              key={key}
              className={
                page === key || (key === "jobs" && page === "detail")
                  ? "active"
                  : ""
              }
              onClick={() => setPage(key)}
            >
              <span className="nav-icon">{icons[key]}</span>
              {label}
              {key === "jobs" && jobs.length > 0 && (
                <span className="nav-count">{jobs.length}</span>
              )}
            </button>
          ))}
        </nav>
        <div className="sidebar-bottom">
          <div className="engine-status">
            <span className={connected ? "live-dot" : "live-dot offline"} />
            <div>
              <strong>{connected ? "引擎已连接" : "引擎连接中断"}</strong>
              <small>Rust · Apache Arrow</small>
            </div>
          </div>
          <div className="version">
            LUME CONSOLE <span>v{cluster?.version || "0.1.0"}</span>
          </div>
        </div>
      </aside>
      <main>
        <header className="topbar">
          <div className="breadcrumb">
            工作空间<span>/</span>
            {page === "detail"
              ? "作业详情"
              : nav.find(([key]) => key === page)?.[1]}
          </div>
          <div className="topbar-right">
            <span className="environment">
              <i />
              {cluster?.mode === "coordinator" ? "WORKER POOL" : "LOCAL"}
            </span>
            <span className="avatar">L</span>
          </div>
        </header>
        <div className="page-content">
          {disposalMessage&&<p role="status">{disposalMessage}</p>}
          {disposalTicket&&<section className="control-status" aria-label="保存点释放核对">
            <h2>保存点释放结果待核对</h2><code>{disposalTicket.location}</code>
            <p>请求 key：{disposalTicket.key}。核对会复用原请求；忘记本地记录不会撤销已执行的释放。</p>
            <button disabled={disposalBusy} onClick={()=>void disposeSavepoint(disposalTicket.location)}>核对原释放请求</button>
            <button disabled={disposalBusy} onClick={()=>{disposalClient.forget();setDisposalTicket(null);}}>忘记释放请求</button>
          </section>}
          {sqlTicket&&!busy&&<section className="control-status" aria-label="SQL 提交核对">
            <h2>SQL 提交结果待确认</h2>
            <p>{sqlTicket.instance_id!==cluster?.instance_id&&!cluster?.capabilities.durable_sql?"服务实例已改变，无法核对原提交。请检查作业后再移除本地记录。":"请求可能已经执行。核对将复用原提交身份，页面刷新不会自动重新提交。"}</p>
            <details><summary>查看原 SQL</summary><pre>{sqlTicket.sql}</pre></details>
            <button className="button secondary" disabled={!cluster||(sqlTicket.instance_id!==cluster.instance_id&&!cluster.capabilities.durable_sql)} onClick={()=>void retrySql()}>核对原 SQL 提交</button>
            <button className="text-button" onClick={()=>{sqlClient.forget();setSqlTicket(null);}}>仅移除 SQL 本地记录</button>
          </section>}
          <ControlStatus operations={controlOperations} tickets={controlTickets} instance={cluster?.instance_id||""} persistent={!!cluster?.capabilities.durable_controls} onRetry={retryControl} onForget={ticket=>{try{controlClient.forget(ticket);setControlTickets(controlClient.tickets());}catch(error){setNotice(String(error));}}}/>

          {page === "sql" && (
            <>
              <div className="page-heading">
                <div className="eyebrow">BUILD WITH SQL</div>
                <h1>
                  让数据，持续流动<span>。</span>
                </h1>
                <p>一套 SQL，两种执行方式。从实时计算到离线分析。</p>
              </div>
              <div className="workspace-layout">
                <section className="panel editor-panel">
                  <div className="panel-header">
                    <div className="file-tab">
                      <span className="sql-file-icon">SQL</span>workspace.sql
                      <i />
                    </div>
                    <span className="dialect">Flink 2.0 方言</span>
                  </div>
                  <div className="editor">
                    <div className="line-numbers" aria-hidden="true">
                      {sql.split("\n").map((_, i) => (
                        <div key={i}>{i + 1}</div>
                      ))}
                    </div>
                    <textarea
                      aria-label="SQL 编辑器"
                      spellCheck={false}
                      value={sql}
                      onChange={(e) => setSql(e.target.value)}
                      onScroll={(e) => {
                        const gutter = e.currentTarget.previousElementSibling;
                        if (gutter)
                          gutter.scrollTop = e.currentTarget.scrollTop;
                      }}
                      onKeyDown={(e) => {
                        if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
                          e.preventDefault();
                          void run();
                        }
                      }}
                    />
                  </div>
                  {cluster?.capabilities.sql_session_lifecycle&&<div className="sql-session-status" role="region" aria-label="SQL 会话">
                    <span>{session?"会话已就绪":sessionInfo?.close_reason==="idle_timeout"?"会话已过期":sessionInfo?.state==="closed"?"会话已关闭":"正在建立会话…"}{session&&sessionInfo?.expires_at!=null&&<small>空闲过期时间：{new Date(sessionInfo.expires_at).toLocaleTimeString()}</small>}</span>
                    {session?<button className="text-button" disabled={busy||sessionBusy||!!sqlTicket} onClick={()=>void changeSqlSession(true)}>关闭会话</button>:<button className="text-button" disabled={busy||sessionBusy||!!sqlTicket||!sessionInfo} onClick={()=>void changeSqlSession(false)}>新建会话</button>}
                  </div>}
                  <div className="editor-toolbar">
                    <span>
                      <i className="tiny-dot" />
                      {session ? "会话已就绪" : sessionInfo?.state==="closed"?"请新建会话":"正在建立会话…"}
                      <kbd>Ctrl ↵</kbd>
                    </span>
                    <div>
                      <button
                        className="button secondary"
                        disabled={busy || sessionBusy || !session || !!sqlTicket}
                        onClick={() => void run(true)}
                      >
                        ◇ 执行计划
                      </button>
                      <button
                        className="button primary"
                        disabled={busy || sessionBusy || !session || !!sqlTicket}
                        onClick={() => void run()}
                      >
                        {busy ? "提交中…" : "▶ 运行 SQL"}
                      </button>
                    </div>
                  </div>
                </section>
                <aside className="context-panel">
                  <div className="context-title">
                    数据目录<span>{tables.length}</span>
                  </div>
                  {tables.length ? (
                    tables.map((table) => (
                      <details key={table.name} open>
                        <summary>▦ {table.name}</summary>
                        {table.schema.map((f) => (
                          <div className="schema-field" key={f.name}>
                            <span>{f.name}</span>
                            <small>{f.type}{f.computed?" · 计算列":""}</small>
                          </div>
                        ))}
                      </details>
                    ))
                  ) : (
                    <div className="catalog-empty">
                      <span>▦</span>
                      <p>等待你的第一张表</p>
                      <small>
                        运行 CREATE TABLE 后，
                        <br />
                        在这里浏览字段与类型。
                      </small>
                    </div>
                  )}
                  <div className="context-note">
                    <span>↗</span>
                    <strong>从一个窗口开始</strong>
                    <p>
                      示例会生成 18 条事件，按用户计算一分钟窗口内的金额。将
                      streaming 改为 batch，比较最终结果。
                    </p>
                    <button
                      onClick={() => {
                        setSql(example);
                        setDiagnostic(null);
                      }}
                    >
                      载入示例 →
                    </button>
                  </div>
                </aside>
              </div>
              <section className="panel results-panel">
                <div className="results-header">
                  <div className="tabs">
                    {[
                      ["plan", "执行计划"],
                      ["results", "查询结果"],
                    ].map(([key, name]) => (
                      <button
                        className={resultTab === key ? "active" : ""}
                        key={key}
                        onClick={() => setResultTab(key)}
                      >
                        {name}
                        {key === "results" && outputRows.length > 0 && (
                          <span>{outputRows.length}</span>
                        )}
                      </button>
                    ))}
                  </div>
                  <div className="results-state">
                    {selected && (
                      <>
                        <Badge state={selected.state} />
                        {!terminal(selected.state) && (
                          <button
                            className="text-button danger"
                            onClick={() => void cancel(selected)}
                          >
                            取消作业
                          </button>
                        )}
                      </>
                    )}
                    {activeGraph && (
                      <span className="mode-label">
                        {activeGraph.mode === "streaming" ? "STREAM" : "BATCH"}
                      </span>
                    )}
                  </div>
                </div>
                {displayedError && (
                  <div className="diagnostic" role="alert">
                    <strong>
                      {displayedError.code}
                      {displayedError.span &&
                        ` · ${displayedError.span.line}:${displayedError.span.column}`}
                    </strong>
                    <p>{displayedError.message}</p>
                  </div>
                )}
                {notice && <div className="notice">{notice}</div>}
                {resultTab === "plan" ? (
                  activeGraph ? (
                    <>
                      {activeGraph.execution && <section className="restore-origin" aria-label="物理执行计划">
                        <h3>计划布局 · {activeGraph.execution.layout}</h3>
                        <p>计算并发上限 {activeGraph.execution.parallelism} · 每任务预算 {storageSize(activeGraph.execution.task_memory_bytes)}</p>
                        <p>尚未读取或固定输入，尚未预留任务；提交时重新校验能力。预算不代表进程 RSS。</p>
                        {activeGraph.execution.notes.slice(2).map(note=><p key={note}>{note}</p>)}
                        <div className="tabs" role="group" aria-label="计划层次">
                          <button className={planView==="physical"?"active":""} onClick={()=>{setPlanView("physical");setNode(null);}}>物理计划</button>
                          <button className={planView==="logical"?"active":""} onClick={()=>{setPlanView("logical");setNode(null);}}>逻辑计划</button>
                        </div>
                      </section>}
                      <GraphView graph={planView==="logical"&&activeGraph.logical_nodes?{...activeGraph,nodes:activeGraph.logical_nodes}:activeGraph} onNode={setNode} />
                      {activeGraph.execution && planView==="physical" && <section className="restore-origin" aria-label="计划交换边">
                        <h3>交换 · {activeGraph.execution.edges.length}</h3>
                        {activeGraph.execution.edges.map(e=><p key={e.id}>{e.producer} → {e.consumer} · 输入端口 {e.input_port} · {e.distribution}{e.partition!=null?` [${e.partition}]`:""} · {e.blocking?"阻塞物化":"流水传输"}</p>)}
                      </section>}
                      {node && (
                        <div className="node-details">
                          <strong>{node.label}</strong>
                          <code>{node.detail}</code>
                        </div>
                      )}
                    </>
                  ) : (
                    <div className="empty-state">
                      <span>◇</span>
                      <h3>计算，从一张计划开始</h3>
                      <p>
                        点击「执行计划」查看算子如何连接，或运行 SQL
                        查看实际作业。
                      </p>
                    </div>
                  )
                ) : outputSchema.length ? (
                  <ResultTable schema={outputSchema} rows={outputRows} />
                ) : (
                  <div className="empty-state">
                    <span>▤</span>
                    <h3>结果将出现在这里</h3>
                    <p>运行 SQL 后查看返回数据、执行状态和诊断。</p>
                  </div>
                )}
              </section>
            </>
          )}
          {page === "overview" && (
            <>
              <div className="page-heading">
                <div className="eyebrow">CLUSTER OVERVIEW</div>
                <h1>
                  计算，一目了然<span>。</span>
                </h1>
                <p>引擎的运行状态与最近作业。</p>
              </div>
              <div className="stat-grid">
                {[
                  ["作业总数", jobs.length, "已提交作业"],
                  [
                    "运行中",
                    jobs.filter((j) => !terminal(j.state)).length,
                    "持续计算",
                  ],
                  [
                    "已完成",
                    jobs.filter((j) => j.state === "succeeded").length,
                    "成功提交结果",
                  ],
                  ["计算节点", cluster?.workers || 0, cluster?.mode === "coordinator" ? "独立 Worker" : "本地 Worker"],
                ].map(([label, value, caption]) => (
                  <div className="stat-card" key={label}>
                    <span>{label}</span>
                    <strong>{value}</strong>
                    <small>{caption}</small>
                  </div>
                ))}
              </div>
              <section className="panel">
                <div className="section-heading">
                  <h2>最近作业</h2>
                  <button
                    className="text-button"
                    onClick={() => setPage("sql")}
                  >
                    新建 SQL 作业 ↗
                  </button>
                </div>
                <JobsTable jobs={jobs.slice(0, 8)} onOpen={openJob} />
              </section>
            </>
          )}
          {page === "jobs" && (
            <>
              <div className="page-heading">
                <div className="eyebrow">JOBS</div>
                <h1>
                  每一次计算，都可追踪<span>。</span>
                </h1>
                <p>查看执行中的任务与已完成的计算。</p>
              </div>
              <section className="panel">
                <div className="section-heading">
                  <h2>
                    全部作业 <span className="count">{jobs.length}</span>
                  </h2>
                  <div className="job-create-actions">
                    <button
                      className="button secondary"
                      onClick={() => setRestoreOpen(true)}
                      disabled={(cluster?.capabilities.restore??cluster?.capabilities.savepoint)===false}
                    >
                      从恢复点恢复
                    </button>
                    <button
                      className="button primary"
                      onClick={() => setPage("sql")}
                    >
                      ＋ 提交 SQL
                    </button>
                  </div>
                </div>
                <JobsTable jobs={jobs} onOpen={openJob} />
              </section>
            </>
          )}
          {page === "detail" && selected && (
            <>
              <div className="detail-heading">
                <div>
                  <button className="back-link" onClick={() => setPage("jobs")}>
                    ← 返回作业
                  </button>
                  <h1>
                    {selected.name}
                    <Badge state={selected.state} />
                  </h1>
                  <code>{selected.id}</code>
                </div>
                {!terminal(selected.state) && (
                  <button
                    className="button secondary danger"
                    onClick={() => void cancel(selected)}
                  >
                    取消作业
                  </button>
                )}
              </div>
              <div className="stat-grid">
                <div className="stat-card">
                  <span>执行模式</span>
                  <strong className="small-value">
                    {selected.mode === "streaming" ? "Streaming" : "Batch"}
                  </strong>
                  <small>统一 SQL 关系模型</small>
                </div>
                <div className="stat-card">
                  <span>输入记录</span>
                  <strong>{selected.metrics.input_rows}</strong>
                  <small>{(selected.checkpoint_scope === "streaming_input_vector" || selected.checkpoint_scope === "multi_source_aligned") ? "各分支过滤/投影后合并的记录" : "实际已读取事件"}</small>
                </div>
                <div className="stat-card">
                  <span>输出变化</span>
                  <strong>{selected.metrics.output_rows}</strong>
                  <small>含更新前后记录</small>
                </div>
                <div className="stat-card">
                  <span>状态内存（估算）</span>
                  <strong>
                    {(selected.metrics.state_bytes / 1024).toFixed(1)}
                    <small>KB</small>
                  </strong>
                  <small>
                    {selected.state_backend === "disk"
                      ? "磁盘状态后端"
                      : "内存状态后端"}
                  </small>
                  {selected.state_backend === "disk" && (
                    <small className="state-storage">
                      逻辑状态{" "}
                      {storageSize(selected.metrics.state_logical_bytes)} ·
                      工作文件 {storageSize(selected.metrics.state_disk_bytes)}
                    </small>
                  )}
                </div>
              </div>
              <section className="panel">
                <div className="tabs detail-tabs">
                  {[
                    ["overview", "执行图"],
                    ["results", "结果"],
                    ["sql", "SQL"],
                    ["metrics", "运行指标"],
                    ["checkpoints", "恢复点"],
                  ].map(([key, name]) => (
                    <button
                      key={key}
                      className={jobTab === key ? "active" : ""}
                      onClick={() => setJobTab(key)}
                    >
                      {name}
                    </button>
                  ))}
                </div>
                {notice && (
                  <div className="notice" role="status">
                    {notice}
                  </div>
                )}
                {selected.error && (
                  <div className="diagnostic">
                    <strong>{selected.error.code}</strong>
                    <p>{selected.error.message}</p>
                  </div>
                )}
                {jobTab === "overview" && selected.graph && (
                  <>
                    <GraphView graph={selected.graph} onNode={setNode} />
                    {node && (
                      <div className="node-details">
                        <strong>{node.label}</strong>
                        <code>{node.detail}</code>
                      </div>
                    )}
                    <div className="detail-meta">
                      <span>
                        提交时间<strong>{date(selected.created_at)}</strong>
                      </span>
                      <span>
                        完成时间<strong>{date(selected.finished_at)}</strong>
                      </span>
                      <span>
                        恢复能力<strong>{selected.recovery_supported===false?"最终提交决定":selected.checkpoint_scope==="keyed_stage_aligned"?"分区状态与多 Stage 一致恢复":selected.checkpoint_scope==="multi_stage_change_aligned"?"多 Stage 关系变更恢复":selected.checkpoint_scope==="multi_source_change_aligned"?"多 Source 关系变更恢复":selected.checkpoint_scope==="sql_change_task"?"关系变更状态恢复":selected.checkpoint_scope==="multi_source_aligned"?"多 Source 一致切面":selected.checkpoint_scope==="streaming_input_vector"?"多输入流状态恢复":selected.checkpoint_scope==="relational_batch_final"?"多输入批最终提交":selected.checkpoint_scope==="batch_final_commit"?"批最终提交":selected.checkpoint_scope==="source_compute_aligned"?"Source / Compute 一致切面":"本地状态恢复"}</strong>
                      </span>
                      <span>自动重启<strong>{selected.mode==="batch" ? "批作业不适用" : selected.restart_policy?.attempts ? `${selected.restart_count||0} / ${selected.restart_policy.attempts}` : "未启用"}</strong></span>
                      {(selected.placements|| (selected.placement?[selected.placement]:[])).map(placement=><span key={placement.attempt_id}>执行进程<strong>PID {placement.process_id}</strong><code>{placement.worker_id}</code><code>{placement.attempt_id}</code></span>)}
                    </div>
                    {!!selected.relational_stages?.length&&<section className="restore-origin" aria-label="关系 Stage"><h3>关系 Stage</h3><div className="table-scroll"><table><thead><tr><th>Stage</th><th>阶段</th><th>PID</th><th>输出行</th><th>字节</th><th>Attempt</th></tr></thead><tbody>{selected.relational_stages.map(s=><tr key={s.id}><td>{s.id} · {s.label}{s.partition!=null?` [${s.partition}]`:""}</td><td>{s.phase}</td><td>{s.process_id??"—"}</td><td>{s.rows}</td><td>{s.bytes}</td><td><code>{s.attempt??"—"}</code></td></tr>)}</tbody></table></div></section>}
                    {!!selected.joins?.length && <section className="restore-origin" aria-label="Join 执行详情">
                      <h3>Join 执行详情</h3>
                      {selected.joins.map(j=><div key={j.path}><strong>{j.kind.toUpperCase()} · {j.algorithm} · {j.phase}</strong><p>左输入 {j.left_rows} 行 · 右输入 {j.right_rows} 行 · 输出 {j.output_rows} 行</p><p>分区 {j.partitions} · Spill {j.spill_bytes} B · 构建峰值 {j.peak_build_bytes} B</p></div>)}
                    </section>}
                    {selected.restarts?.map(restart=><div className="restore-origin" key={restart.number}>
                      <strong>自动重启 #{restart.number} · {({waiting:"等待重试",restoring:"恢复中",running:"已恢复运行",completed:"作业已完成",cancelled:"已取消",failed:"尝试失败"} as Record<string,string>)[restart.phase]||restart.phase}</strong>
                      <p>{restart.failure.message}</p>
                      <p>调度于 {date(restart.scheduled_at)}{restart.ready_at ? ` · 恢复就绪 ${date(restart.ready_at)}` : ""}</p>
                      {restart.restore_from&&<code>{restart.restore_from}</code>}
                      {restart.previous_placements.map(p=><p key={p.attempt_id}>原 {p.role} · PID {p.process_id} · {p.attempt_id}</p>)}
                    </div>)}
                    {selected.durable_recovery && <section className="restore-origin" aria-label="作业持久恢复">
                      <h3>作业持久恢复</h3>
                      <p>Coordinator 已恢复 {selected.durable_recovery.coordinator_recoveries} 次 · 自动重启 {selected.durable_recovery.attempts_used} / {selected.durable_recovery.attempt_limit}</p>
                      <p>服务重启后沿用当前作业 ID、输入切面与重试上限。{selected.durable_recovery.stop_requested ? "已保存停止请求。" : selected.durable_recovery.cancellation_requested ? "已保存取消请求。" : ""}</p>
                    </section>}
                    {selected.batch_recovery && <section className="restore-origin" aria-label="批作业持久恢复">
                      <h3>批作业持久恢复</h3>
                      <p>Coordinator 已恢复 {selected.batch_recovery.coordinator_recoveries} 次 · Stage 重试 {selected.batch_recovery.retries} / {selected.batch_recovery.retry_limit} · 第 {selected.batch_recovery.generation} 代</p>
                      <p>作业提交、分区接受与重试次数已保存；服务重启后沿用当前作业 ID。{selected.batch_recovery.cancellation_requested ? "已保存取消请求。" : ""}</p>
                    </section>}
                    {selected.batch_fanout&&<section className="restore-origin" aria-label="并行分区计算">
                      <h3>并行分区计算</h3>
                      <p>{selected.batch_fanout.partitions} 个计算分区 · 并发上限 {selected.batch_fanout.parallelism} · {selected.batch_fanout.mode==="complete_rows"?"分区完成计算":"最终阶段完成全局计算"}</p>
                      <div className="table-scroll"><table><thead><tr><th>分区</th><th>状态</th><th>Worker PID</th><th>已读取行数</th><th>物化字节</th><th>Attempt</th></tr></thead><tbody>{selected.batch_fanout.tasks.map(t=><tr key={t.partition}><td>{t.partition}</td><td>{t.phase}</td><td>{t.process_id??"—"}</td><td>{t.input_rows}</td><td>{storageSize(t.bytes)}</td><td>{t.attempt??"—"}</td></tr>)}</tbody></table></div>
                    </section>}
                    {selected.hash_shuffle&&<section className="restore-origin" aria-label="Hash 分区集合">
                      <h3>Hash 分区集合</h3>
                      <p>{selected.hash_shuffle.partition_count} 个分区 · {selected.hash_shuffle.consumer_tasks} 个 Compute 消费者 · 路由版本 {selected.hash_shuffle.hash_version}</p>
                      <p>本次生产记录；分区回收后，以下字节数不代表当前磁盘占用。</p>
                      <table><thead><tr><th>分区</th><th>行数</th><th>字节</th><th>帧数</th></tr></thead><tbody>{selected.hash_shuffle.partitions.map(p=><tr key={p.partition}><td>{p.partition}</td><td>{p.rows}</td><td>{storageSize(p.bytes)}</td><td>{p.frames}</td></tr>)}</tbody></table>
                    </section>}
                    {selected.stages?.length ? <section className="restore-origin" aria-label="批 Stage">
                      <h3>批 Stage · 资源按阶段复用</h3>
                      {[...selected.stages].sort((a,b)=>a.stage-b.stage).map(stage=><p key={stage.stage}>Stage {stage.stage} · {stage.stage===0?"Source 物化":stage.stage===2?"Finalize":"Compute"} · 第 {stage.generation} 代 · {({pending:"等待前置阶段",deploying:"部署中",running:"运行中",sealed:"已封存",invalidated:"分区不可用",released:"已完成并回收",completed:"已完成",failed:"失败",cancelled:"已取消"} as Record<string,string>)[stage.phase]||stage.phase} · {stage.rows} 行{stage.stage===0?` / ${storageSize(stage.bytes)}`:""}<br/><code>{stage.attempt}</code>{stage.error&&<span>{stage.error.message}</span>}</p>)}
                      {selected.stage_failures?.map((stage,index)=><p key={index}>原 Stage {stage.stage} / 第 {stage.generation} 代失败：{stage.error?.message}</p>)}
                    </section> : null}
                  </>
                )}
                {jobTab === "results" && (
                  <>
                    <ResultTable
                      schema={selected.schema || []}
                      rows={selected.rows || []}
                    />
                    {selected.output_files?.map((path) => (
                      <div className="output-file" key={path}>
                        ↳ {path}
                      </div>
                    ))}
                  </>
                )}
                {jobTab === "sql" && (
                  <pre className="sql-view">{selected.sql}</pre>
                )}
                {jobTab === "metrics" && (
                  <div className="metrics-list">
                    {[
                      ["输入记录", selected.metrics.input_rows],
                      ["输出变化", selected.metrics.output_rows],
                      ["迟到丢弃", selected.metrics.late_rows],
                      ["已处理批数", selected.metrics.batches],
                      [
                        "Watermark",
                        selected.metrics.watermark === null
                          ? "尚未生成"
                          : date(selected.metrics.watermark),
                      ],
                      [
                        "周期性 Checkpoint",
                        selected.mode === "batch"
                          ? "不适用（最终提交）"
                          : selected.checkpoints?.some(
                                (p) => p.kind === "checkpoint",
                              )
                            ? "已启用"
                            : "未配置周期快照",
                      ],
                    ].map(([name, value]) => (
                      <div key={name}>
                        <span>{name}</span>
                        <strong>{value}</strong>
                      </div>
                    ))}
                    {selected.sort&&<section className="exchange-metrics" aria-label={partitionedDistinct?"最终排序指标":selected.distinct?"外部去重指标":"外部排序指标"}>
                      <h3>{partitionedDistinct?"批最终排序":selected.distinct?"批外部去重":"批外部排序"} · {({collecting:"收集与分段",merging:"归并中",completed:"完成",cancelled:"已取消",failed:"失败"} as Record<string,string>)[selected.sort.phase]||selected.sort.phase}</h3>
                      <p>{selected.distinct&&!partitionedDistinct?"去重":"排序"}输入 {selected.sort.input_rows} 行 · 输出 {selected.sort.output_rows} 行</p>
                      {partitionedDistinct&&<p>以下为 Finalize 的全局排序指标；分区去重见关系 Stage。</p>}
                      <p>缓冲峰值估算 {storageSize(selected.sort.peak_buffer_bytes)} / {storageSize(selected.sort.buffer_budget_bytes)}</p>
                      <p>累计 Spill {storageSize(selected.sort.spill_bytes)} · {selected.sort.spill_runs} 段 · {selected.sort.merge_passes} 次归并</p>
                      <p>活动临时文件 {storageSize(selected.sort.active_spill_bytes)} · 缓冲估算不代表进程 RSS</p>
                    </section>}
                    {!selected.sort&&selected.graph?.nodes.some(n=>n.label==="Sort")&&<p>排序指标尚未采集。</p>}
                    {selected.exchanges?.map(exchange=><section className="exchange-metrics" key={exchange.edge_id} aria-label="Exchange 指标">
                      <h3>{exchange.edge_id}</h3>
                      <p>网络排队 {storageSize(exchange.pending_bytes)} / {storageSize(exchange.capacity_bytes)}</p>
                      <p>已确认帧 {exchange.acknowledged_frames} / {exchange.produced_frames} · 等待额度 {exchange.backpressure_ms} ms</p>
                    </section>)}
                  </div>
                )}
                {jobTab === "checkpoints" && (
                  <CheckpointPanel
                    job={selected}
                    pending={controlTickets.some(ticket=>ticket.path===`/jobs/${selected.id}/actions`&&"action" in ticket.body&&ticket.body.action!=="cancel")||controlOperations.some(op=>op.job_id===selected.id&&!operationTerminal(op.state)&&op.kind==="restore")}
                    onAction={snapshotAction}
                    onRestore={restoreSnapshot}
                    disposalEnabled={!!cluster?.capabilities.savepoint_disposal && !["sql_change_task","multi_source_change_aligned","multi_stage_change_aligned","keyed_stage_aligned"].includes(selected.checkpoint_scope ?? "")}
                    onDispose={disposeSavepoint}
                    disposalBusy={disposalBusy}
                    disposalPending={!!disposalTicket}
                  />
                )}
              </section>
            </>
          )}
          {page === "workers" && (
            <>
              <div className="page-heading">
                <div className="eyebrow">COMPUTE</div>
                <h1>
                  计算节点<span>。</span>
                </h1>
                <p>执行计算的节点与最近上报的资源预留。</p>
              </div>
              {workers.map(worker=><section className="panel worker-card" key={worker.id}>
                <div className="worker-symbol">▤</div>
                <div>
                  <h2>{worker.endpoint?`Worker · PID ${worker.process_id}`:worker.id}</h2>
                  <code>{worker.endpoint||"单机 · 进程内执行"}</code>
                  {worker.instance_id&&<code>{worker.instance_id}</code>}
                  {worker.observed_at&&<code>最近上报 {date(worker.observed_at)}</code>}
                </div>
                <Badge state={connected&&worker.state==="running" ? "running" : "failed"} />
                <div className="worker-meta">
                  <span>
                    {worker.slots==null?"并行度":"任务槽"}<strong>{worker.slots==null?"1":`${worker.active_tasks} / ${worker.slots}`}</strong>
                  </span>
                  <span>
                    引擎<strong>Rust + Arrow</strong>
                  </span>
                  {worker.memory_bytes&&<span>预留 / 容量<strong>{(Number(worker.reserved_bytes)/1048576).toFixed(1)} / {(Number(worker.memory_bytes)/1048576).toFixed(1)} MiB</strong></span>}
                </div>
              </section>)}
            </>
          )}
          {page === "catalog" && (
            <>
              <div className="page-heading">
                <div className="eyebrow">CATALOG</div>
                <h1>
                  数据目录<span>。</span>
                </h1>
                <p>当前 SQL 会话注册的表与字段。</p>
              </div>
              {tables.length ? (
                tables.map((table) => (
                  <section className="panel catalog-table" key={table.name}>
                    <div className="section-heading">
                      <h2>▦ {table.name}</h2>
                      <span>{table.schema.length} 个字段</span>
                    </div>
                    <table>
                      <thead>
                        <tr>
                          <th>字段</th>
                          <th>类型</th>
                          <th>可空</th>
                        </tr>
                      </thead>
                      <tbody>
                        {table.schema.map((f) => (
                          <tr key={f.name}>
                            <td>{f.name}{f.computed&&<small>计算列</small>}</td>
                            <td>
                              <code>{f.type}</code>
                            </td>
                            <td>{f.nullable ? "是" : "否"}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </section>
                ))
              ) : (
                <section className="panel empty-state">
                  <span>▦</span>
                  <h3>当前会话还没有表</h3>
                  <p>在 SQL 工作台执行 CREATE TABLE，开始构建数据管道。</p>
                  <button
                    className="button primary"
                    onClick={() => setPage("sql")}
                  >
                    打开 SQL 工作台 →
                  </button>
                </section>
              )}
            </>
          )}
          <footer className="page-footer">
            <span>
              <i className="tiny-dot" /> 一套关系模型 · 流批统一执行
            </span>
            <span>LUME / {cluster?.mode === "coordinator" ? "COORDINATOR" : "LOCAL"}</span>
          </footer>
        </div>
      </main>
    </div>
  );
}
function JobsTable({
  jobs,
  onOpen,
}: {
  jobs: Job[];
  onOpen: (j: Job) => void;
}) {
  return (
    <div className="table-scroll">
      <table className="jobs-table">
        <thead>
          <tr>
            <th>作业名称 / ID</th>
            <th>执行模式</th>
            <th>状态</th>
            <th>输入记录</th>
            <th>提交时间</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {jobs.length ? (
            jobs.map((job) => (
              <tr
                key={job.id}
                onClick={() => onOpen(job)}
                tabIndex={0}
                onKeyDown={(e) => {
                  if (e.key === "Enter") onOpen(job);
                }}
              >
                <td>
                  <strong>{job.name}</strong>
                  <small>{job.id}</small>
                </td>
                <td>
                  <span className="mode-label">
                    {job.mode === "streaming" ? "STREAM" : "BATCH"}
                  </span>
                </td>
                <td>
                  <Badge state={job.state} />
                </td>
                <td>{job.metrics.input_rows}</td>
                <td>{date(job.created_at)}</td>
                <td>↗</td>
              </tr>
            ))
          ) : (
            <tr>
              <td colSpan={6} className="empty-cell">
                还没有作业。在 SQL 工作台运行第一条查询。
              </td>
            </tr>
          )}
        </tbody>
      </table>
    </div>
  );
}
createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
