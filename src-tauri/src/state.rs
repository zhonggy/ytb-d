use crate::{
    error::{AppError, AppResult},
    models::{ConflictAction, Settings, TaskEvent, TaskRecord, TaskStatus},
};
use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tauri::ipc::Channel;
use tokio::sync::{Mutex, RwLock, Semaphore};
use uuid::Uuid;

#[derive(Clone)]
pub struct AppState {
    inner: Arc<Inner>,
}

struct Inner {
    pub app_data_dir: PathBuf,
    pub resource_dir: PathBuf,
    pub settings: RwLock<Settings>,
    pub tasks: Mutex<HashMap<Uuid, TaskRecord>>,
    pub task_channels: Mutex<HashMap<Uuid, Channel<TaskEvent>>>,
    pub child_pids: Mutex<HashMap<Uuid, u32>>,
    pub queue_paused: AtomicBool,
    pub semaphore: RwLock<Arc<Semaphore>>,
    pub events: Mutex<Option<Channel<TaskEvent>>>,
    pub last_persist: Mutex<Instant>,
    pub persist_lock: Mutex<()>,
    pub conflict_actions: Mutex<HashMap<Uuid, ConflictAction>>,
    pub skip_existing: AtomicBool,
    /// 任务版本号，每次增删改变化，用于合并前端通知
    pub tasks_version: std::sync::atomic::AtomicU64,
    /// 是否有待发送的通知，以及通知发送任务是否已启动
    pub notify_pending: AtomicBool,
    pub notify_running: AtomicBool,
    pub persisted_version: std::sync::atomic::AtomicU64,
}

impl AppState {
    pub fn load(app_data_dir: PathBuf, resource_dir: PathBuf) -> AppResult<Self> {
        fs::create_dir_all(&app_data_dir)?;
        fs::create_dir_all(app_data_dir.join("config"))?;
        fs::create_dir_all(app_data_dir.join("cookies"))?;
        fs::create_dir_all(app_data_dir.join("temp"))?;
        fs::create_dir_all(app_data_dir.join("tools"))?;
        let settings =
            load_json::<Settings>(&app_data_dir.join("config/settings.json")).unwrap_or_default();
        let max = settings.max_concurrent.clamp(1, 4);
        Ok(Self {
            inner: Arc::new(Inner {
                app_data_dir,
                resource_dir,
                settings: RwLock::new(settings),
                tasks: Mutex::new(HashMap::new()),
                task_channels: Mutex::new(HashMap::new()),
                child_pids: Mutex::new(HashMap::new()),
                queue_paused: AtomicBool::new(false),
                semaphore: RwLock::new(Arc::new(Semaphore::new(max))),
                events: Mutex::new(None),
                last_persist: Mutex::new(Instant::now() - Duration::from_secs(10)),
                persist_lock: Mutex::new(()),
                conflict_actions: Mutex::new(HashMap::new()),
                skip_existing: AtomicBool::new(false),
                tasks_version: std::sync::atomic::AtomicU64::new(0),
                notify_pending: AtomicBool::new(false),
                notify_running: AtomicBool::new(false),
                persisted_version: std::sync::atomic::AtomicU64::new(0),
            }),
        })
    }

    /// 加载上次保存的任务，并把未完成的任务重置为排队状态，返回需要恢复执行的 id。
    pub async fn restore_tasks(&self) -> Vec<Uuid> {
        let path = self.inner.app_data_dir.join("config/tasks.json");
        let mut saved = load_json::<Vec<TaskRecord>>(&path).unwrap_or_default();
        // 按加入先后恢复，保证下载顺序与列表顺序一致
        saved.sort_by(|left, right| left.public.created_at.cmp(&right.public.created_at));
        let mut resumed = Vec::new();
        {
            let mut tasks = self.inner.tasks.lock().await;
            for mut record in saved {
                if matches!(
                    record.public.status,
                    TaskStatus::Pending
                        | TaskStatus::Resolving
                        | TaskStatus::Queued
                        | TaskStatus::Downloading
                        | TaskStatus::Postprocessing
                        | TaskStatus::Conflict
                ) {
                    record.public.status = TaskStatus::Queued;
                    record.public.speed = None;
                    record.public.eta = None;
                    record.public.conflict_path = None;
                    resumed.push(record.public.id);
                }
                tasks.insert(record.public.id, record);
            }
        }
        if !resumed.is_empty() {
            self.persist_tasks().await;
        }
        resumed
    }

    pub async fn subscribe(&self, channel: Channel<TaskEvent>) {
        *self.inner.events.lock().await = Some(channel);
    }

    pub fn skips_existing(&self) -> bool {
        self.inner.skip_existing.load(Ordering::SeqCst)
    }

    pub async fn decide_conflict(&self, id: Uuid, action: ConflictAction) {
        if action == ConflictAction::SkipAll {
            self.inner.skip_existing.store(true, Ordering::SeqCst);
            let tasks = self.inner.tasks.lock().await;
            let mut actions = self.inner.conflict_actions.lock().await;
            for record in tasks.values() {
                if record.public.status == TaskStatus::Conflict {
                    actions.insert(record.public.id, ConflictAction::Skip);
                }
            }
            return;
        }
        self.inner.conflict_actions.lock().await.insert(id, action);
    }

    pub async fn take_conflict_action(&self, id: Uuid) -> Option<ConflictAction> {
        self.inner.conflict_actions.lock().await.remove(&id)
    }

    async fn persist_tasks(&self) {
        self.schedule_notify();
        loop {
            let saved_version = {
                let _guard = self.inner.persist_lock.lock().await;
                let version = self.inner.tasks_version.load(Ordering::SeqCst);
                if self.inner.persisted_version.load(Ordering::SeqCst) == version {
                    // 其他任务已经保存过相同版本，直接跳过
                    return;
                }
                let records: Vec<TaskRecord> = self
                    .inner
                    .tasks
                    .lock()
                    .await
                    .values()
                    .cloned()
                    .collect();
                *self.inner.last_persist.lock().await = Instant::now();
                let path = self.inner.app_data_dir.join("config/tasks.json");
                let result = tokio::task::spawn_blocking(move || {
                    atomic_json_compact(&path, &records)
                })
                .await
                .unwrap_or_else(|error| Err(AppError::fatal("persist_tasks", error.to_string())));
                if let Err(error) = result {
                    log::warn!("无法保存下载任务：{error}");
                } else {
                    self.inner
                        .persisted_version
                        .store(version, Ordering::SeqCst);
                }
                version
            };
            if self.inner.tasks_version.load(Ordering::SeqCst) == saved_version {
                return;
            }
            // 保存期间任务又发生变化，稍后再补一次
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }

    /// 合并短时间内的多次变化，只向界面推送一次完整任务列表
    fn schedule_notify(&self) {
        self.inner
            .tasks_version
            .fetch_add(1, Ordering::SeqCst);
        self.inner.notify_pending.store(true, Ordering::SeqCst);
        if self.inner.notify_running.swap(true, Ordering::SeqCst) {
            return;
        }
        let state = self.clone();
        tokio::spawn(async move {
            loop {
                if !state.inner.notify_pending.swap(false, Ordering::SeqCst) {
                    state.inner.notify_running.store(false, Ordering::SeqCst);
                    // 关闭前可能有新变化，再确认一次
                    if !state.inner.notify_pending.swap(false, Ordering::SeqCst) {
                        return;
                    }
                    state.inner.notify_running.store(true, Ordering::SeqCst);
                }
                tokio::time::sleep(Duration::from_millis(120)).await;
                let snapshot = state.list_tasks().await;
                state.send_event(TaskEvent::Tasks(snapshot)).await;
            }
        });
    }

    async fn send_event(&self, event: TaskEvent) {
        for channel in self.inner.task_channels.lock().await.values() {
            let _ = channel.send(event.clone());
        }
        if let Some(channel) = self.inner.events.lock().await.as_ref() {
            let _ = channel.send(event);
        }
    }

    pub fn app_data_dir(&self) -> &Path {
        &self.inner.app_data_dir
    }
    pub fn resource_dir(&self) -> &Path {
        &self.inner.resource_dir
    }
    pub fn is_paused(&self) -> bool {
        self.inner.queue_paused.load(Ordering::SeqCst)
    }
    pub fn set_paused(&self, value: bool) {
        self.inner.queue_paused.store(value, Ordering::SeqCst);
    }
    pub async fn settings(&self) -> Settings {
        self.inner.settings.read().await.clone()
    }
    pub async fn save_settings(&self, mut settings: Settings) -> AppResult<Settings> {
        settings.max_concurrent = settings.max_concurrent.clamp(1, 4);
        atomic_json(
            &self.inner.app_data_dir.join("config/settings.json"),
            &settings,
        )?;
        *self.inner.settings.write().await = settings.clone();
        *self.inner.semaphore.write().await = Arc::new(Semaphore::new(settings.max_concurrent));
        Ok(settings)
    }
    pub async fn semaphore(&self) -> Arc<Semaphore> {
        self.inner.semaphore.read().await.clone()
    }
    pub async fn insert_task(&self, record: TaskRecord, channel: Channel<TaskEvent>) {
        let id = record.public.id;
        self.inner
            .task_channels
            .lock()
            .await
            .insert(id, channel);
        self.inner.tasks.lock().await.insert(id, record);
        self.inner.conflict_actions.lock().await.remove(&id);
        self.schedule_notify();
    }

    /// 批量加入任务：一次性落盘、一次性通知
    pub async fn insert_tasks(&self, records: Vec<TaskRecord>, channel: Channel<TaskEvent>) {
        if records.is_empty() {
            return;
        }
        {
            let mut channels = self.inner.task_channels.lock().await;
            for record in &records {
                channels.insert(record.public.id, channel.clone());
            }
        }
        {
            let mut tasks = self.inner.tasks.lock().await;
            for record in records {
                tasks.insert(record.public.id, record);
            }
        }
        self.persist_tasks().await;
    }
    pub async fn broadcast(&self, event: TaskEvent) {
        self.send_event(event).await;
    }
    pub async fn record(&self, id: Uuid) -> Option<TaskRecord> {
        self.inner.tasks.lock().await.get(&id).cloned()
    }
    pub async fn update_record(&self, record: TaskRecord) {
        let status_changed = {
            let mut tasks = self.inner.tasks.lock().await;
            let changed = tasks
                .get(&record.public.id)
                .map(|old| old.public.status != record.public.status)
                .unwrap_or(true);
            tasks.insert(record.public.id, record.clone());
            changed
        };
        let should_persist = status_changed
            || self.inner.last_persist.lock().await.elapsed() >= Duration::from_secs(2);
        if should_persist {
            self.persist_tasks().await;
        } else {
            self.schedule_notify();
        }
    }
    pub async fn list_tasks(&self) -> Vec<crate::models::DownloadTask> {
        self.inner
            .tasks
            .lock()
            .await
            .values()
            .map(|record| record.public.clone())
            .collect()
    }
    /// 清空所有任务，返回被终止的子进程 pid 列表
    pub async fn clear_tasks(&self) -> Vec<u32> {
        let pids: Vec<u32> = self
            .inner
            .child_pids
            .lock()
            .await
            .drain()
            .map(|(_, pid)| pid)
            .collect();
        self.inner.tasks.lock().await.clear();
        self.inner.conflict_actions.lock().await.clear();
        self.inner.skip_existing.store(false, Ordering::SeqCst);
        self.persist_tasks().await;
        pids
    }
    /// 把所有失败的任务重新标记为排队中，返回需要重新执行的 id（按加入先后排序）
    pub async fn requeue_failed(&self) -> Vec<Uuid> {
        let mut ids = Vec::new();
        {
            let mut tasks = self.inner.tasks.lock().await;
            let mut failed: Vec<Uuid> = tasks
                .values()
                .filter(|record| record.public.status == TaskStatus::Failed)
                .map(|record| record.public.id)
                .collect();
            failed.sort_by(|left, right| {
                tasks
                    .get(left)
                    .map(|record| record.public.created_at)
                    .cmp(&tasks.get(right).map(|record| record.public.created_at))
            });
            for id in failed {
                if let Some(record) = tasks.get_mut(&id) {
                    record.public.status = TaskStatus::Queued;
                    record.public.progress = 0.0;
                    record.public.error = None;
                    record.public.speed = None;
                    record.public.eta = None;
                    record.public.conflict_path = None;
                    ids.push(id);
                }
            }
        }
        if !ids.is_empty() {
            self.persist_tasks().await;
        }
        ids
    }
    pub async fn set_pid(&self, id: Uuid, pid: u32) {
        self.inner.child_pids.lock().await.insert(id, pid);
    }
    pub async fn remove_pid(&self, id: Uuid) {
        self.inner.child_pids.lock().await.remove(&id);
    }
    pub async fn pid(&self, id: Uuid) -> Option<u32> {
        self.inner.child_pids.lock().await.get(&id).copied()
    }
}

fn load_json<T: serde::de::DeserializeOwned>(path: &Path) -> Option<T> {
    fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
}

pub fn atomic_json_compact<T: serde::Serialize>(path: &Path, value: &T) -> AppResult<()> {
    let parent = path
        .parent()
        .ok_or_else(|| AppError::fatal("invalid_path", "配置路径无父目录"))?;
    fs::create_dir_all(parent)?;
    let temp = path.with_extension("tmp");
    fs::write(&temp, serde_json::to_vec(value)?)?;
    fs::rename(&temp, path)?;
    Ok(())
}

pub fn atomic_json<T: serde::Serialize>(path: &Path, value: &T) -> AppResult<()> {
    let parent = path
        .parent()
        .ok_or_else(|| AppError::fatal("invalid_path", "配置路径无父目录"))?;
    fs::create_dir_all(parent)?;
    let temp = path.with_extension("tmp");
    fs::write(&temp, serde_json::to_vec_pretty(value)?)?;
    if path.exists() {
        fs::remove_file(path)?;
    }
    fs::rename(temp, path)?;
    Ok(())
}
