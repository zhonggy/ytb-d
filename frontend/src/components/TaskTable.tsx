import { useMemo, useState } from "react";
import { api } from "../services/api";
import { normalizeError, useAppStore } from "../stores/appStore";
import { Icon } from "./Icon";
import type { DownloadTask as Task } from "../types";

const statusText: Record<string, string> = {
  pending: "等待处理",
  resolving: "解析中",
  queued: "排队中",
  downloading: "下载中",
  postprocessing: "合并处理中",
  completed: "已完成",
  failed: "失败",
  cancelled: "已取消",
  conflict: "存在同名文件，等待确认",
  skipped: "已跳过",
  paused: "已暂停",
};

const activeStatuses = ["pending", "resolving", "queued", "downloading", "postprocessing", "conflict"];

// 任务顺序固定按加入先后排列，状态变化不改变位置，下载也从最上面的任务开始

export function TaskTable() {
  const taskMap = useAppStore((state) => state.tasks);
  const tasks = useMemo(
    () =>
      Object.values(taskMap).sort((a, b) => a.createdAt.localeCompare(b.createdAt)),
    [taskMap],
  );
  const apply = useAppStore((state) => state.applyTaskEvent);
  const queuePaused = useAppStore((state) => state.queuePaused);
  const activeTasks = useMemo(
    () => tasks.filter((task) => activeStatuses.includes(task.status)),
    [tasks],
  );
  const [actionError, setActionError] = useState("");
  const [confirmClear, setConfirmClear] = useState(false);
  const failedCount = useMemo(
    () => tasks.filter((task) => task.status === "failed").length,
    [tasks],
  );

  if (!tasks.length) {
    return <div className="empty">下载任务会显示在这里</div>;
  }

  const displayStatus = (task: Task) =>
    queuePaused && ["queued", "pending", "resolving"].includes(task.status)
      ? "paused"
      : task.status;

  const retryFailed = async () => {
    setActionError("");
    try {
      await api.retryFailedTasks();
    } catch (reason) {
      setActionError(`重新下载失败任务失败：${normalizeError(reason)}`);
    }
  };

  const clearTasks = async () => {
    setActionError("");
    try {
      await api.clearTasks();
      setConfirmClear(false);
    } catch (reason) {
      setActionError(`清空任务列表失败：${normalizeError(reason)}`);
    }
  };

  return (
    <div className="task-list">
      <div className="task-list-toolbar">
        {confirmClear ? (<>
          <span className="muted">确定清空全部任务（包括未完成的）？</span>
          <button className="ghost danger" onClick={clearTasks}>确认清空</button>
          <button className="ghost" onClick={() => setConfirmClear(false)}>取消</button>
        </>) : (<>
          {failedCount > 0 && (
            <button className="ghost" onClick={retryFailed}>
              <Icon name="refresh" />重新下载失败任务 ({failedCount})
            </button>
          )}
          <button className="ghost" onClick={() => setConfirmClear(true)}>
            <Icon name="delete_sweep" />清空任务列表
          </button>
        </>)}
      </div>
      {actionError && <div className="alert error task-action-error" role="alert">
        <span>{actionError}</span><button onClick={() => setActionError("")}>关闭</button>
      </div>}
      {!!activeTasks.length && (
        <div className={`download-waiting${queuePaused ? " paused" : ""}`} role="status" aria-live="polite">
          <div className="download-waiting-icon"><Icon name={queuePaused ? "pause" : "downloading"} /></div>
          <div className="download-waiting-copy">
            <div>
              <strong>{queuePaused ? "下载队列已暂停" : `正在处理 ${activeTasks.length} 个下载任务`}</strong>
              <span>{queuePaused ? "点击继续下载以恢复任务" : "请保持应用运行"}</span>
            </div>
            <div className="download-waiting-progress"><i /></div>
          </div>
        </div>
      )}
      {tasks.map((task) => {
        const status = displayStatus(task);
        return (
        <article className={`task-row task-${status}`} key={task.id}>
          <div className="task-main">
            <strong>{task.title || task.url}</strong>
            <small className="task-status">
              {status !== "paused" && activeStatuses.includes(task.status) && <span className="mini-spinner" aria-hidden="true" />}
              {statusText[status] || status}
            </small>
            <div className="progress-track">
              <span style={{ width: `${Math.max(0, Math.min(100, task.progress))}%` }} />
            </div>
          </div>
          <div className="task-meta">
            <b>{task.progress.toFixed(1)}%</b>
            <small>{task.speed || task.eta || ""}</small>
          </div>
          <div className="task-actions">
            {activeStatuses.includes(task.status) && (
              <button className="ghost" onClick={() => api.cancelTask(task.id)}>取消</button>
            )}
            {task.status === "conflict" && (<>
              <button className="ghost" onClick={() => api.resolveTaskConflict(task.id, "overwrite")}>下载</button>
              <button className="ghost" onClick={() => api.resolveTaskConflict(task.id, "skip")}>跳过</button>
              <button className="ghost" onClick={() => api.resolveTaskConflict(task.id, "skipAll")}>全部跳过</button>
            </>)}
            {["failed", "cancelled"].includes(task.status) && (
              <button className="ghost" onClick={async () => {
                await api.retryTask(task.id);
                const updated = (await api.listTasks()).find((item) => item.id === task.id);
                if (updated) apply({ event: "snapshot", data: updated });
              }}>重试</button>
            )}
            {task.status === "completed" && (
              <button className="ghost" onClick={async () => {
                setActionError("");
                try {
                  await api.openTaskDirectory(task.id);
                } catch (reason) {
                  setActionError(`打开下载目录失败：${normalizeError(reason)}`);
                }
              }}><Icon name="folder_open" />打开目录</button>
            )}
          </div>
          {task.conflictPath && <p className="task-error">已存在同名文件：{task.conflictPath}</p>}
          {task.error && <p className="task-error">{task.error}</p>}
        </article>
        );
      })}
    </div>
  );
}
