import { request } from "./api";
export type DisposalTicket = { location: string; key: string };
export type DisposalReceipt = { state: "disposed"; location: string; key: string; checkpoint_id: string; completed_at: number; reclaimed_files: string; reclaimed_bytes: string; retained_files: string[] };
const storageKey = "lume.savepoint-disposal";
export class DisposalClient {
  private pending: DisposalTicket | null = null;
  constructor() {
    try {
      const saved: unknown = JSON.parse(sessionStorage.getItem(storageKey) || "null");
      if (saved && typeof saved === "object" && "location" in saved && typeof saved.location === "string" && "key" in saved && typeof saved.key === "string") this.pending = { location: saved.location, key: saved.key };
    } catch { /* Invalid browser data is never submitted. */ }
  }
  ticket() { return this.pending; }
  forget() { this.pending = null; sessionStorage.removeItem(storageKey); }
  async send(location: string): Promise<DisposalReceipt> {
    if (this.pending && this.pending.location !== location) throw new Error("请先核对原保存点释放请求。");
    if (!this.pending) this.pending = { location, key: crypto.randomUUID() };
    const ticket = this.pending;
    sessionStorage.setItem(storageKey, JSON.stringify(ticket));
    const result = await request<DisposalReceipt>("/checkpoints/dispose", { location }, ticket.key, undefined, 30000);
    if (result.state !== "disposed" || result.key !== ticket.key || result.location !== ticket.location) throw new Error("释放回执身份不符，请核对原请求。");
    this.forget();
    return result;
  }
}
