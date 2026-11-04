import { useEffect, useRef, useState } from "react";
export function RestoreDialog({
  onClose,
  onRestore,
  keyGroups,
}: {
  onClose: () => void;
  onRestore: (location: string, parallelism?: number) => Promise<void>;
  keyGroups?: number|null;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [location, setLocation] = useState("");
  const [parallelism, setParallelism] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  useEffect(() => {
    dialog.current?.showModal();
  }, []);
  async function submit(event: React.FormEvent) {
    event.preventDefault();
    if (!location.trim() || busy) return;
    setBusy(true);
    setError("");
    try {
      await onRestore(location.trim(), parallelism === "" ? undefined : Number(parallelism));
      onClose();
    } catch (error) {
      setError(error instanceof Error ? error.message : String(error));
      setBusy(false);
    }
  }
  return (
    <dialog ref={dialog} className="restore-dialog" onCancel={onClose}>
      <form onSubmit={(event) => void submit(event)}>
        <div className="restore-dialog-heading">
          <div>
            <span className="eyebrow">CONTINUE COMPUTING</span>
            <h2>从恢复点继续</h2>
          </div>
          <button
            type="button"
            className="dialog-close"
            aria-label="关闭恢复窗口"
            onClick={onClose}
          >
            ×
          </button>
        </div>
        <p>
          输入引擎可以访问的最新恢复点路径。恢复会创建新作业，沿用保存的
          SQL、输入位置和计算状态。
        </p>
        <label htmlFor="checkpoint-location">恢复点路径</label>
        <input
          id="checkpoint-location"
          value={location}
          onChange={(e) => setLocation(e.target.value)}
          placeholder="/path/to/checkpoint-00000000000000000001.json"
          autoFocus
          required
        />
        {keyGroups != null && <>
          <label htmlFor="restore-parallelism">恢复并行度（可选）</label>
          <input id="restore-parallelism" type="number" min={1} max={Math.min(keyGroups,32)} step={1}
            value={parallelism} onChange={(e)=>setParallelism(e.target.value)} placeholder="沿用保存的并行度" />
          <p>调整并行度会重新分配 {keyGroups} 个状态组，保留保存的 SQL、输入位置和计算状态。</p>
        </>}
        {error && (
          <div className="diagnostic" role="alert">
            {error}
          </div>
        )}
        <div className="restore-dialog-actions">
          <button type="button" className="button secondary" onClick={onClose}>
            取消
          </button>
          <button
            className="button primary"
            type="submit"
            disabled={busy || !location.trim()}
          >
            {busy ? "恢复中…" : "恢复作业"}
          </button>
        </div>
      </form>
    </dialog>
  );
}
