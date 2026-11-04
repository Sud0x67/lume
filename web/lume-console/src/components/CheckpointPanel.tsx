import { useState } from "react";
import type { Job, Checkpoint } from "../api";
import { terminal } from "../api";
const kindName: Record<string, string> = {
  checkpoint: "Checkpoint",
  savepoint: "Savepoint",
  stop: "停止保存点",
  final: "最终提交",
};
const phaseName: Record<string, string> = {
  preparing: "准备中",
  commit_decided: "正在提交",
  failed: "准备失败",
  recovery_required: "需要恢复协调",
};
export function CheckpointPanel({
  job,
  onAction,
  pending,
  onRestore,
  disposalEnabled=false,
  onDispose,
  disposalBusy=false,
  disposalPending=false,
}: {
  job: Job;
  disposalEnabled?: boolean;
  onDispose?: (location:string) => Promise<void>;
  disposalBusy?:boolean;
  disposalPending?:boolean;
  pending: boolean;
  onAction: (action: string) => Promise<void>;
  onRestore: (point: Pick<Checkpoint, "location">) => Promise<void>;
}) {
  const [busy, setBusy] = useState(false);
  const points = job.checkpoints || [];
  const attempts = (job.snapshot_attempts || []).filter((a) => a.phase !== "completed");
  async function act(action: string) {
    setBusy(true);
    try {
      await onAction(action);
    } finally {
      setBusy(false);
    }
  }
  async function restore(point: Pick<Checkpoint, "location">) {
    setBusy(true);
    try {
      await onRestore(point);
    } finally {
      setBusy(false);
    }
  }
  return (
    <div className="checkpoint-panel">
      <div className="checkpoint-heading">
        <div>
          <h2>恢复点</h2>
          <p>保存计算状态与输入位置，从持久化恢复点继续执行。</p>
        </div>
        {job.mode === "streaming" && !terminal(job.state) && (
          <div className="checkpoint-actions">
            <button
              className="button secondary"
              disabled={busy || pending || job.state !== "running" || job.recovery_supported===false}
              onClick={() => void act("savepoint")}
            >
              创建 Savepoint
            </button>
            <button
              className="button primary"
              disabled={busy || pending || job.state !== "running" || job.recovery_supported===false}
              onClick={() => void act("stop")}
            >
              保存并停止
            </button>
          </div>
        )}
      </div>
      {job.recovery_supported===false&&<p className="restore-origin">此布局的周期快照与恢复尚未开放。最终提交决定仍会保存，可使用完整计划布局或离线命令恢复。</p>}
      {job.restored_from && (
        <div className="restore-origin">
          本次作业恢复自 <code>{job.restored_from}</code>
        </div>
      )}
      {job.checkpoint_cleanup?.error && (
        <div className="restore-origin cleanup-warning" role="alert">
          恢复点回收未完成：{job.checkpoint_cleanup.error.message}。已提交的恢复点继续保留，将在下次成功提交后重试。
        </div>
      )}
      {!!attempts.length && (
        <section className="snapshot-attempts" aria-label="快照尝试">
          <h3>进行中与失败记录</h3>
          {[...attempts].reverse().map((attempt) => (
            <div className={`restore-origin snapshot-attempt ${attempt.phase}`} key={attempt.id}>
              <strong>#{attempt.id} · {kindName[attempt.kind] || attempt.kind} · {phaseName[attempt.phase]}</strong>
              <p>{new Date(attempt.started_at).toLocaleString("zh-CN", { hour12: false })}
                {attempt.finished_at !== null && ` · 耗时 ${attempt.finished_at - attempt.started_at} ms`}
              </p>
              {attempt.error && <p role="alert">{attempt.error.message}</p>}
              {attempt.phase === "recovery_required" && (
                <p>提交决定可能已持久化，外部输出可能已提交。恢复会先协调原决定，再继续计算。</p>
              )}
              {attempt.location && <code className="checkpoint-location">{attempt.location}</code>}
              {attempt.phase === "recovery_required" && attempt.location && (
                <button className="text-button" disabled={busy || !terminal(job.state) || job.recovery_supported===false}
                  onClick={() => void restore({ location: attempt.location! })}>从决定恢复 →</button>
              )}
            </div>
          ))}
        </section>
      )}
      <div className="table-scroll">
        <table>
          <thead>
            <tr>
              <th>编号 / 类型</th>
              <th>输入位置</th>
              <th>大小</th>
              <th>创建时间</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody>
            {points.length ? (
              [...points].reverse().map((point, index) => (
                <tr key={point.id}>
                  <td>
                    <strong>
                      #{point.id} · {kindName[point.kind] || point.kind}
                    </strong>
                    <small
                      className="checkpoint-location"
                      title={point.location}
                    >
                      {point.location}
                    </small>
                  </td>
                  <td>
                    {point.source_offset} 条记录
                    {!!point.source_partitions?.length && (
                      <details className="partition-offsets">
                        <summary>
                          {point.source_partitions.length} 个分区
                        </summary>
                        {point.source_partitions.map((partition) => (
                          <small
                            key={`${partition.source}/${partition.partition}`}
                          >
                            <code>
                              {partition.source} / {partition.partition}
                            </code>
                            ：下次 offset {partition.next_offset}
                            {partition.stop_offset !== null && (
                              <>，结束 offset {partition.stop_offset}（不含）</>
                            )}
                          </small>
                        ))}
                      </details>
                    )}
                  </td>
                  <td>
                    {(point.bytes / 1024).toFixed(1)} KB
                    {!!point.state_bytes && (
                      <small className="checkpoint-location">
                        状态文件 {(point.state_bytes / 1024).toFixed(1)} KB
                      </small>
                    )}
                    {!!point.sink_bytes && (
                      <small className="checkpoint-location">
                        提交数据 {(point.sink_bytes / 1024).toFixed(1)} KB
                      </small>
                    )}
                  </td>
                  <td>
                    {new Date(point.created_at).toLocaleString("zh-CN", {
                      hour12: false,
                    })}
                  </td>
                  <td>
                    <button
                      className="text-button"
                      disabled={busy || !terminal(job.state) || index !== 0 || point.restorable === false}
                      title={point.restorable === false ? "该恢复链已有更新的提交决定" : undefined}
                      onClick={() => void restore(point)}
                    >
                      从此恢复 →
                    </button>
                    {disposalEnabled&&(point.kind==="savepoint"||point.kind==="stop")&&<button
                      className="text-button" disabled={busy||disposalBusy||disposalPending||point.is_latest!==false}
                      title={point.is_latest!==false?"最新恢复决定必须保留":"释放旧手动保存点及无引用的受管状态文件"}
                      onClick={()=>void onDispose?.(point.location)}>释放保存点</button>}

                  </td>
                </tr>
              ))
            ) : (
              <tr>
                <td colSpan={5} className="empty-cell">
                  还没有恢复点。运行流作业后创建保存点，或配置周期性
                  Checkpoint。
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
      <div className="checkpoint-note">
        {["sql_change_task", "multi_source_change_aligned", "multi_stage_change_aligned", "keyed_stage_aligned"].includes(job.checkpoint_scope ?? "") ? <p>当前保留全部恢复决定；周期点回收和手动释放尚未开放。</p> : job.checkpoint_retention !== undefined && (
          <p>保留最近 {job.checkpoint_retention} 个周期 Checkpoint；手动保存点和最终提交持续保留；旧手动点可显式释放，最新恢复决定必须保留。
            {job.checkpoint_cleanup && <> 本次作业已回收 {job.checkpoint_cleanup.unlinked_files} 个文件（{(Number(job.checkpoint_cleanup.unlinked_bytes) / 1024).toFixed(1)} KB 逻辑大小）。</>}
          </p>
        )}
        恢复前需先停止同一恢复链的原作业；仅最新恢复点可以继续写入原文件输出。
      </div>
    </div>
  );
}
