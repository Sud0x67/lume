import {useState} from "react";
import {operationTerminal} from "../api";
import type {ControlOperation} from "../api";
import type {ControlTicket} from "../control-client";
const kinds:Record<string,string>={cancel:"取消作业",checkpoint:"Checkpoint",savepoint:"Savepoint",stop:"保存并停止",restore:"恢复作业"};
const phases:Record<string,string>={accepted:"已接收",running:"执行中",succeeded:"已完成",failed:"失败",cancelled:"已取消",superseded:"已由作业终态取代",recovery_required:"需要恢复协调"};
export function ControlStatus({operations,tickets,instance,persistent=false,onRetry,onForget}:{operations:ControlOperation[];tickets:ControlTicket[];instance:string;persistent?:boolean;onRetry:(ticket:ControlTicket)=>Promise<void>;onForget:(ticket:ControlTicket)=>void}){
  const [busy,setBusy]=useState<string|null>(null);
  const unknown=tickets.filter(t=>!t.operation_id||!operations.some(op=>op.id===t.operation_id&&(t.instance_id===instance||(persistent&&op.instance_id===instance))));
  if(!operations.length&&!unknown.length)return null;
  async function retry(ticket:ControlTicket){setBusy(ticket.key);try{await onRetry(ticket);}finally{setBusy(null);}}
  return <section className="control-status" aria-label="作业控制操作">
    <h2>操作进度</h2>
    {unknown.map(ticket=>{
      const changed=!!instance&&ticket.instance_id!==instance;const stale=changed&&!persistent;
      return <div className="control-entry uncertain" key={ticket.key}>
        <strong>{"action" in ticket.body?kinds[ticket.body.action]:"恢复作业"} · {stale?"服务实例已改变":changed?"跨实例结果待核对":"结果未确认"}</strong>
        <p role="status">{stale?"原操作可能已执行，请核对作业或恢复点。旧请求不会自动重发到新实例。":changed?"服务支持持久控制记录，可查询原操作或用原 key 核对；未登记的旧请求会被拒绝。":"请求可能已被服务接收。重试将使用原请求标识，不会新建同一操作。"}</p>
        <button className="button secondary" disabled={!!busy||stale||!instance} onClick={()=>void retry(ticket)}>重试原请求</button>
        {changed&&<button className="text-button" onClick={()=>onForget(ticket)}>仅移除本地记录</button>}
      </div>;
    })}
    {[...operations].reverse().slice(0,4).map(op=><div className={`control-entry ${op.state}`} key={op.id}>
      <strong>{kinds[op.kind]} · {op.instance_id!==instance&&!operationTerminal(op.state)?"状态待核对":phases[op.state]}</strong>
      <code title={op.id}>{op.id}</code>
      {op.outcome==="already_terminal"&&<p>作业已结束，本次没有再次取消。</p>}
      {op.state==="superseded"&&<p>作业先于请求完成，请查看实际终态。</p>}
      {op.state==="recovery_required"&&<p>原操作结果尚不能确认，请核对错误与恢复点。旧请求不会自动重新执行。</p>}
      {op.error&&<p role="alert">{op.error.message}</p>}
      {(op.snapshot?.location||op.attempt?.location)&&<code>{op.snapshot?.location||op.attempt?.location}</code>}
      {tickets.find(ticket=>ticket.operation_id===op.id)&&<button className="text-button" disabled={!!busy||(op.instance_id!==instance&&!persistent)} onClick={()=>void retry(tickets.find(ticket=>ticket.operation_id===op.id)!)}>查询原操作</button>}
    </div>)}
  </section>;
}
