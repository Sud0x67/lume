import {ApiError,request} from "./api";
import type {Submission} from "./api";
export type SqlTicket={session:string;sql:string;key:string;instance_id:string};
const ticketKey="lume.sql-request.v1";
export class SqlClient {
  private pending:SqlTicket|null=null;
  constructor(){
    try{const t=JSON.parse(sessionStorage.getItem(ticketKey)||"null");if(t&&[t.session,t.sql,t.key,t.instance_id].every(v=>typeof v==="string"))this.pending=t;}catch{/* Invalid local records are never submitted. */}
  }
  ticket(){return this.pending;}
  forget(){sessionStorage.removeItem(ticketKey);this.pending=null;}
  async send(session:string,sql:string,instance:string,persistent:boolean):Promise<Submission>{
    if(!instance)throw new Error("服务身份尚未就绪。");
    if(this.pending&&(this.pending.session!==session||this.pending.sql!==sql))throw new Error("请先核对上一次 SQL 提交，或仅移除其本地记录。");
    const ticket=this.pending||{session,sql,instance_id:instance,key:crypto.randomUUID()};
    if(ticket.instance_id!==instance&&!persistent)throw new Error("服务实例已改变，无法核对原 SQL 提交；不会重发旧请求。");
    this.pending=ticket;sessionStorage.setItem(ticketKey,JSON.stringify(ticket));
    let receipt:Submission;
    try{receipt=await request<Submission>(`/sql/sessions/${ticket.session}/statements`,{sql:ticket.sql},ticket.key,ticket.instance_id,15000);}
    catch(error){
      // A script may have accepted earlier statements before a later failure.
      const partial=error instanceof ApiError?error.payload:null;
      if(partial&&typeof partial==="object"&&"id" in partial&&"job_ids" in partial&&"results" in partial)receipt=partial as Submission;
      else{
        if(error instanceof ApiError&&error.status>=400&&error.status<500&&error.status!==408&&!error.message.includes("service instance changed"))this.forget();
        throw error;
      }
    }
    if(receipt.instance_id!==ticket.instance_id&&!(persistent&&receipt.persistent&&receipt.request_instance_id===ticket.instance_id))throw new Error("服务身份发生变化，SQL 提交结果需要核对。");
    this.forget();return receipt;
  }
}
