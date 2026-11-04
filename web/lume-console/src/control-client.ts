import { ApiError,request } from "./api";
import type { ControlOperation } from "./api";
export type ControlBody={action:string}|{location:string;parallelism?:number};
export type ControlTicket={key:string;instance_id:string;path:string;body:ControlBody;operation_id?:string};
const storageKey="lume.control-requests.v1";
const fingerprint=(path:string,body:ControlBody)=>path+"\n"+JSON.stringify(body);
/** Retain the exact request identity before sending; reload never triggers POST. */
export class ControlClient {
  private pending=new Map<string,ControlTicket>();
  constructor(){
    try {
      const saved:unknown=JSON.parse(sessionStorage.getItem(storageKey)||"[]");
      if(Array.isArray(saved))for(const ticket of saved){
        if(typeof ticket?.key==="string"&&typeof ticket.instance_id==="string"&&typeof ticket.path==="string"&&typeof ticket.body==="object"&&ticket.body&&(typeof ticket.body.action==="string"||typeof ticket.body.location==="string")&&/^\/jobs\/(?:restore|[^/]+\/actions)$/.test(ticket.path)){
          this.pending.set(fingerprint(ticket.path,ticket.body),ticket);
        }
      }
    }catch{/* An invalid local record is never submitted. */}
  }
  tickets(){return [...this.pending.values()];}
  private save(){sessionStorage.setItem(storageKey,JSON.stringify(this.tickets()));}
  settle(id:string){
    for(const [key,ticket] of this.pending)if(ticket.operation_id===id)this.pending.delete(key);
    this.save();
  }
  forget(ticket:ControlTicket){this.pending.delete(fingerprint(ticket.path,ticket.body));this.save();}
  async send(path:string,body:ControlBody,instance:string,persistent=false):Promise<ControlOperation>{
    if(!instance)throw new Error("服务身份尚未就绪，请稍后重试。");
    const signature=fingerprint(path,body);
    let ticket=this.pending.get(signature);
    if(ticket&&ticket.instance_id!==instance&&!persistent)throw new Error("服务已重启，原操作结果无法确认；不会向新实例重放旧请求。");
    if(!ticket){
      if(this.pending.size>=64)throw new Error("待确认操作过多，请先查询已有操作。");
      ticket={path,body,key:crypto.randomUUID(),instance_id:instance};this.pending.set(signature,ticket);
    }
    this.save();
    try {
      const operation=await request<ControlOperation>(path,ticket.body,ticket.key,ticket.instance_id,15000);
      if(operation.instance_id!==ticket.instance_id&&!(persistent&&operation.persistent&&operation.request_instance_id===ticket.instance_id))throw new Error("服务身份发生变化，操作结果需要核对。");
      ticket.operation_id=operation.id;this.save();return operation;
    }catch(error){
      if(error instanceof ApiError&&error.status>=400&&error.status<500&&error.status!==408&&!error.message.includes("service instance changed")){
        this.pending.delete(signature);this.save();
      }
      throw error;
    }
  }
}
