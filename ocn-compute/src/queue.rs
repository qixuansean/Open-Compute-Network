//! Persistent priority queue for offloadable tasks.
//!
//! The queue only stores intent and state. It does not execute anything: a scheduler
//! leases the next ready task, runs it elsewhere, and reports completion or failure.
//! Leases expire so a crashed worker cannot strand a task forever.

use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};

/// Lifecycle of one queued task.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueState {
    Pending,
    Leased,
    Completed,
    Failed,
}

/// One task waiting to be scheduled.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuedTask {
    pub task_id: String,
    pub payload: Vec<u8>,
    pub workload_kind: u16,
    /// Higher runs first.
    pub priority: u8,
    pub timeout_ms: u64,
    pub attempts: u32,
    pub max_attempts: u32,
    pub created_unix_ms: u64,
    pub leased_until_unix_ms: Option<u64>,
    /// Earliest time the task may run again after a failed attempt (retry backoff).
    #[serde(default)]
    pub available_at_unix_ms: u64,
    /// Task ids that must be `Completed` before this task can run.
    #[serde(default)]
    pub depends_on: Vec<String>,
    /// Incremented on every lease; results from an older generation are rejected.
    #[serde(default)]
    pub lease_generation: u32,
    pub state: QueueState,
}

impl QueuedTask {
    /// Build a pending task with a default of three attempts.
    pub fn new(
        task_id: impl Into<String>,
        payload: Vec<u8>,
        workload_kind: u16,
        priority: u8,
        timeout_ms: u64,
        created_unix_ms: u64,
    ) -> Self {
        Self {
            task_id: task_id.into(),
            payload,
            workload_kind,
            priority,
            timeout_ms,
            attempts: 0,
            max_attempts: 3,
            created_unix_ms,
            leased_until_unix_ms: None,
            available_at_unix_ms: 0,
            depends_on: Vec::new(),
            lease_generation: 0,
            state: QueueState::Pending,
        }
    }

    /// Declare dependencies that must complete before this task may run.
    pub fn with_depends_on(mut self, depends_on: Vec<String>) -> Self {
        self.depends_on = depends_on;
        self
    }

    fn is_ready(&self, now_unix_ms: u64) -> bool {
        if now_unix_ms < self.available_at_unix_ms {
            return false;
        }
        match self.state {
            QueueState::Pending => true,
            QueueState::Leased => self
                .leased_until_unix_ms
                .map(|until| now_unix_ms >= until)
                .unwrap_or(true),
            QueueState::Completed | QueueState::Failed => false,
        }
    }

    fn order_key(&self) -> (std::cmp::Reverse<u8>, u64, &str) {
        (std::cmp::Reverse(self.priority), self.created_unix_ms, self.task_id.as_str())
    }
}

/// Persistent queue sorted by priority, creation time and task id.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct TaskQueue {
    #[serde(default)]
    tasks: Vec<QueuedTask>,
}

impl TaskQueue {
    pub fn new() -> Self {
        Self::default()
    }

    /// Load a queue file; missing or empty files yield an empty queue.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        if !path.exists() {
            return Ok(Self::new());
        }
        let bytes = fs::read(path)?;
        if bytes.is_empty() {
            return Ok(Self::new());
        }
        serde_json::from_slice(&bytes)
            .map_err(|error| anyhow::anyhow!("parse task queue {}: {error}", path.display()))
    }

    /// Persist the queue as pretty JSON.
    pub fn save(&self, path: &Path) -> anyhow::Result<()> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        fs::write(path, serde_json::to_vec_pretty(self)?)?;
        Ok(())
    }

    /// Add a pending task. Duplicate task ids are rejected.
    pub fn enqueue(&mut self, task: QueuedTask) -> bool {
        if self.tasks.iter().any(|existing| existing.task_id == task.task_id) {
            return false;
        }
        self.tasks.push(task);
        true
    }

    /// Next task that may run now: pending (or expired lease), dependencies completed.
    pub fn next_ready(&self, now_unix_ms: u64) -> Option<&QueuedTask> {
        self.tasks
            .iter()
            .filter(|task| task.is_ready(now_unix_ms) && self.dependencies_satisfied(task))
            .min_by(|left, right| left.order_key().cmp(&right.order_key()))
    }

    fn dependencies_satisfied(&self, task: &QueuedTask) -> bool {
        task.depends_on.iter().all(|dependency| {
            self.tasks
                .iter()
                .any(|candidate| candidate.task_id == *dependency && candidate.state == QueueState::Completed)
        })
    }

    /// Lease a ready task to one worker until `leased_until_unix_ms`.
    /// Returns the new lease generation, or `None` if the task cannot be leased.
    pub fn lease(&mut self, task_id: &str, leased_until_unix_ms: u64) -> Option<u32> {
        match self.tasks.iter_mut().find(|task| task.task_id == task_id) {
            Some(task) if task.state == QueueState::Pending || task.state == QueueState::Leased => {
                task.lease_generation = task.lease_generation.saturating_add(1);
                task.state = QueueState::Leased;
                task.leased_until_unix_ms = Some(leased_until_unix_ms);
                Some(task.lease_generation)
            }
            _ => None,
        }
    }

    /// Mark a task completed only when the caller still owns the current lease.
    pub fn complete_with_generation(&mut self, task_id: &str, generation: u32) -> bool {
        match self.tasks.iter_mut().find(|task| task.task_id == task_id) {
            Some(task) if task.lease_generation == generation => {
                task.state = QueueState::Completed;
                task.leased_until_unix_ms = None;
                true
            }
            _ => false,
        }
    }

    /// Record a failed attempt only when the caller still owns the current lease.
    pub fn fail_with_generation(
        &mut self,
        task_id: &str,
        generation: u32,
        now_unix_ms: u64,
    ) -> Option<QueueState> {
        let task = self.tasks.iter_mut().find(|task| task.task_id == task_id)?;
        if task.lease_generation != generation {
            return None;
        }
        task.attempts = task.attempts.saturating_add(1);
        task.leased_until_unix_ms = None;
        if task.attempts >= task.max_attempts {
            task.state = QueueState::Failed;
        } else {
            task.state = QueueState::Pending;
            task.available_at_unix_ms = now_unix_ms.saturating_add(backoff_ms(task.attempts));
        }
        Some(task.state)
    }

    /// Mark a task completed.
    pub fn complete(&mut self, task_id: &str) -> bool {
        match self.tasks.iter_mut().find(|task| task.task_id == task_id) {
            Some(task) => {
                task.state = QueueState::Completed;
                task.leased_until_unix_ms = None;
                true
            }
            None => false,
        }
    }

    /// Record a failed attempt. The task becomes pending again (with exponential backoff)
    /// until `max_attempts`.
    pub fn fail(&mut self, task_id: &str, now_unix_ms: u64) -> Option<QueueState> {
        let task = self.tasks.iter_mut().find(|task| task.task_id == task_id)?;
        task.attempts = task.attempts.saturating_add(1);
        task.leased_until_unix_ms = None;
        if task.attempts >= task.max_attempts {
            task.state = QueueState::Failed;
        } else {
            task.state = QueueState::Pending;
            task.available_at_unix_ms = now_unix_ms.saturating_add(backoff_ms(task.attempts));
        }
        Some(task.state)
    }

    pub fn get(&self, task_id: &str) -> Option<&QueuedTask> {
        self.tasks.iter().find(|task| task.task_id == task_id)
    }

    /// Full copy of all tasks, for status APIs and reports.
    pub fn snapshot(&self) -> Vec<QueuedTask> {
        self.tasks.clone()
    }

    pub fn pending_count(&self) -> usize {
        self.tasks
            .iter()
            .filter(|task| task.state == QueueState::Pending)
            .count()
    }

    pub fn len(&self) -> usize {
        self.tasks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }
}

/// Exponential retry backoff: 2 s, 4 s, 8 s, ... capped at 60 s.
fn backoff_ms(attempts: u32) -> u64 {
    let shift = attempts.min(6);
    1_000u64.saturating_mul(1u64 << shift).min(60_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(id: &str, priority: u8, created: u64) -> QueuedTask {
        QueuedTask::new(id, b"payload".to_vec(), 1, priority, 5_000, created)
    }

    #[test]
    fn higher_priority_then_older_wins() {
        let mut queue = TaskQueue::new();
        queue.enqueue(task("low", 1, 100));
        queue.enqueue(task("high", 9, 200));
        queue.enqueue(task("high-old", 9, 50));

        let next = queue.next_ready(1_000).expect("ready task");
        assert_eq!(next.task_id, "high-old");
    }

    #[test]
    fn lease_hides_task_until_it_expires() {
        let mut queue = TaskQueue::new();
        queue.enqueue(task("a", 5, 100));
        assert!(queue.lease("a", 1_000).is_some());
        assert!(queue.next_ready(900).is_none());
        assert_eq!(
            queue.next_ready(1_000).expect("lease expired").task_id,
            "a"
        );
    }

    #[test]
    fn retries_then_fails_after_max_attempts() {
        let mut queue = TaskQueue::new();
        let mut entry = task("retry", 5, 100);
        entry.max_attempts = 2;
        queue.enqueue(entry);

        assert_eq!(queue.fail("retry", 0), Some(QueueState::Pending));
        assert!(queue.next_ready(0).is_none(), "backoff must delay the retry");
        assert_eq!(queue.fail("retry", 10_000), Some(QueueState::Failed));
        assert!(queue.next_ready(10_000).is_none());
    }

    #[test]
    fn backoff_grows_and_is_capped() {
        assert_eq!(backoff_ms(1), 2_000);
        assert_eq!(backoff_ms(2), 4_000);
        assert_eq!(backoff_ms(3), 8_000);
        assert_eq!(backoff_ms(20), 60_000);
    }

    #[test]
    fn duplicate_ids_are_rejected() {
        let mut queue = TaskQueue::new();
        assert!(queue.enqueue(task("a", 1, 0)));
        assert!(!queue.enqueue(task("a", 9, 9)));
        assert_eq!(queue.len(), 1);
    }

    #[test]
    fn dependency_blocks_until_completed() {
        let mut queue = TaskQueue::new();
        queue.enqueue(task("parent", 5, 100));
        queue.enqueue(task("child", 1, 101).with_depends_on(vec!["parent".to_string()]));

        assert_eq!(queue.next_ready(0).expect("parent").task_id, "parent");
        queue.complete("parent");
        assert_eq!(queue.next_ready(0).expect("child").task_id, "child");
    }

    #[test]
    fn unknown_dependency_blocks_task() {
        let mut queue = TaskQueue::new();
        queue.enqueue(task("orphan", 1, 1).with_depends_on(vec!["missing".to_string()]));
        assert!(queue.next_ready(0).is_none());
    }

    #[test]
    fn stale_lease_cannot_complete() {
        let mut queue = TaskQueue::new();
        queue.enqueue(task("a", 5, 100));

        let first = queue.lease("a", 1_000).expect("first lease");
        assert!(queue.next_ready(1_000).is_some(), "expired lease is ready");
        let second = queue.lease("a", 2_000).expect("second lease");
        assert!(second > first);

        assert!(!queue.complete_with_generation("a", first));
        assert!(queue.complete_with_generation("a", second));
    }

    #[test]
    fn queue_roundtrips_through_json() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        // Write under the crate target directory: the shared OS temp directory can be
        // locked down by antivirus or endpoint policy on developer machines.
        let dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..").join("target")
            .join(format!("test-queue-{}-{unique}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("queue.json");

        let mut queue = TaskQueue::load(&path).expect("load missing");
        queue.enqueue(task("a", 3, 100));
        let lease = queue.lease("a", 500).expect("lease");
        assert_eq!(lease, 1);
        // Windows antivirus can briefly lock a freshly created file; retry before failing.
        for attempt in 0..10 {
            match queue.save(&path) {
                Ok(()) => break,
                Err(error) if attempt == 9 => {
                    panic!("save queue to {}: {error}", path.display())
                }
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(100)),
            }
        }

        let loaded = TaskQueue::load(&path).expect("reload");
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded.get("a").expect("a").state, QueueState::Leased);
        assert_eq!(loaded.get("a").expect("a").leased_until_unix_ms, Some(500));
    }
}
