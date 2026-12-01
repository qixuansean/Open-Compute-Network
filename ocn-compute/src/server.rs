//! QUIC task server: executes compute tasks received over authenticated QUIC streams.
//!
//! The server reuses the existing [`ComputeExecutor`] and [`TaskDeduplicationCache`].
//! Each inbound QUIC bidirectional stream carries exactly one task request and one task
//! result; no results are fabricated, every successful result is produced by the real
//! executor and re-hashed independently by the client.
//!
//! Admission is bounded by three independent layers (per-node, per-connection, global).
//! Every admitted stream owns one permit per layer through [`AdmissionGuard`], so permits
//! are released on every exit path: completion, decode error, timeout, cancellation and
//! connection shutdown.
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::{broadcast, OwnedSemaphorePermit, Semaphore};

use ocn_core::task_wire::error_code;

/// Default per-connection admission limit. Eight keeps the documented single-connection
/// eight-way concurrency (and its measurements) valid.
const DEFAULT_PER_CONNECTION_INFLIGHT: usize = 8;

/// One shared admission bucket for peers that reach the task layer without an
/// authenticated node id, so an empty identity can never bypass the node limit.
const UNAUTHENTICATED_NODE_KEY: &str = "<unauthenticated>";
use ocn_core::{QuicConnection, ResourceSnapshot, TaskRequestFrame, TaskResultFrame, TaskStream, TaskWireError};

use crate::deduplication::{CacheCheckResult, TaskDeduplicationCache, TaskExecutionState};
use crate::resource_manager::{ResourceManager, ResourceStrategy, SystemMetrics};
use crate::runtime::RuntimeError;
use crate::task::{
    ExecutionResult, ResourceRequirements, TaskDescriptor, TaskStatus, TaskType,
    MAX_DEADLINE_OFFSET_MS,
};
use crate::workload::WorkloadKind;

/// Server side handler for the OCN task wire protocol.
pub struct TaskServer {
    node_id: String,
    cache: TaskDeduplicationCache,
    idle_timeout: Duration,
    request_timeout: Duration,
    execution_count: AtomicU64,
    /// Global admission bound, across every connection served by this [`TaskServer`].
    inflight: Arc<Semaphore>,
    max_inflight: usize,
    max_inflight_per_connection: usize,
    /// `None` keeps the derived default: `max(global, per-connection)`.
    max_inflight_per_node: Option<usize>,
    /// Live per-node buckets, weakly held: the bucket dies with the last permit that
    /// uses it, so closed connections cannot leave entries behind.
    node_slots: Mutex<HashMap<String, Weak<Semaphore>>>,
    inflight_now: Arc<AtomicUsize>,
    peak_inflight: AtomicUsize,
    /// Optional resource-pressure policy applied before execution.
    resource_strategy: Option<ResourceStrategy>,
    resource_snapshot: Arc<dyn Fn() -> ResourceSnapshot + Send + Sync>,
}

impl TaskServer {
    /// Create a server that identifies itself as `node_id` in every result frame.
    ///
    /// Default limits:
    ///   - Global: `available_parallelism()`
    ///   - Per-connection: 8
    ///   - Per-node: `max(global, 8)`, shared by all connections of one authenticated node
    pub fn new(node_id: impl Into<String>) -> Self {
        let max_inflight = default_max_inflight();
        let max_inflight_per_connection = DEFAULT_PER_CONNECTION_INFLIGHT;
        Self {
            node_id: node_id.into(),
            cache: TaskDeduplicationCache::new(Duration::from_secs(300), 1024),
            idle_timeout: Duration::from_secs(1),
            request_timeout: Duration::from_secs(15),
            execution_count: AtomicU64::new(0),
            inflight: Arc::new(Semaphore::new(max_inflight)),
            max_inflight,
            max_inflight_per_connection,
            max_inflight_per_node: None,
            node_slots: Mutex::new(HashMap::new()),
            inflight_now: Arc::new(AtomicUsize::new(0)),
            peak_inflight: AtomicUsize::new(0),
            resource_strategy: None,
            resource_snapshot: Arc::new(ResourceSnapshot::collect),
        }
    }

    /// Enable resource admission: refuse tasks while the host exceeds these limits.
    pub fn with_resource_strategy(mut self, strategy: ResourceStrategy) -> Self {
        self.resource_strategy = Some(strategy);
        self
    }

    #[cfg(test)]
    fn with_resource_snapshot(
        mut self,
        snapshot: impl Fn() -> ResourceSnapshot + Send + Sync + 'static,
    ) -> Self {
        self.resource_snapshot = Arc::new(snapshot);
        self
    }

    fn resource_admission(&self) -> Result<(), String> {
        let Some(strategy) = &self.resource_strategy else {
            return Ok(());
        };
        let snapshot = (self.resource_snapshot)();
        let metrics = metrics_from_snapshot(&snapshot);
        let manager =
            ResourceManager::new(strategy.clone()).map_err(|error| error.to_string())?;
        manager
            .can_accept_task(&metrics)
            .map_err(|error| error.to_string())
    }

    /// Override the stream idle and per-request read timeouts.
    pub fn with_timeouts(mut self, idle_timeout: Duration, request_timeout: Duration) -> Self {
        self.idle_timeout = idle_timeout;
        self.request_timeout = request_timeout;
        self
    }

    /// Bound how many task streams are admitted concurrently (global limit).
    ///
    /// At capacity the accept loop stops reading new streams, which applies QUIC
    /// backpressure instead of buffering unbounded work. Values below 1 are clamped to 1.
    pub fn with_max_inflight(mut self, permits: usize) -> Self {
        let permits = permits.max(1);
        self.inflight = Arc::new(Semaphore::new(permits));
        self.max_inflight = permits;
        self
    }

    /// Bound how many task streams one connection may have admitted at once.
    pub fn with_max_inflight_per_connection(mut self, permits: usize) -> Self {
        self.max_inflight_per_connection = permits.max(1);
        self
    }

    /// Bound how many task streams one authenticated node may have admitted across all of
    /// its connections. Defaults to `max(global, per-connection)`.
    pub fn with_max_inflight_per_node(mut self, permits: usize) -> Self {
        self.max_inflight_per_node = Some(permits.max(1));
        self
    }

    /// Configured global concurrent-admission limit.
    pub fn max_inflight(&self) -> usize {
        self.max_inflight
    }

    /// Configured per-connection concurrent-admission limit.
    pub fn max_inflight_per_connection(&self) -> usize {
        self.max_inflight_per_connection
    }

    /// Effective per-node concurrent-admission limit.
    pub fn max_inflight_per_node(&self) -> usize {
        self.max_inflight_per_node
            .unwrap_or_else(|| self.max_inflight.max(self.max_inflight_per_connection))
    }

    /// Highest number of task streams admitted at the same time since startup.
    pub fn peak_inflight(&self) -> usize {
        self.peak_inflight.load(Ordering::SeqCst)
    }

    /// Number of tasks actually executed (deduplicated replays are not counted).
    pub fn execution_count(&self) -> u64 {
        self.execution_count.load(Ordering::SeqCst)
    }

    /// Number of live per-node buckets. Dead buckets of closed connections are pruned.
    pub fn active_node_slots(&self) -> usize {
        let mut slots = self.lock_node_slots();
        slots.retain(|_, slot| slot.strong_count() > 0);
        slots.len()
    }

    fn lock_node_slots(&self) -> MutexGuard<'_, HashMap<String, Weak<Semaphore>>> {
        self.node_slots
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Shared bucket for one node. The bucket is held weakly, so it disappears with the
    /// last connection or in-flight permit that uses it; dead entries are pruned on access.
    fn node_slot(&self, key: &str) -> Arc<Semaphore> {
        let mut slots = self.lock_node_slots();
        slots.retain(|_, slot| slot.strong_count() > 0);
        if let Some(existing) = slots.get(key).and_then(Weak::upgrade) {
            return existing;
        }
        let semaphore = Arc::new(Semaphore::new(self.max_inflight_per_node()));
        slots.insert(key.to_string(), Arc::downgrade(&semaphore));
        semaphore
    }

    /// Remove the bucket entry for `key` once no connection or permit holds it.
    fn release_node_slot(&self, key: &str) {
        let mut slots = self.lock_node_slots();
        if slots.get(key).is_some_and(|slot| slot.strong_count() == 0) {
            slots.remove(key);
        }
    }

    /// Serve task streams on one authenticated connection until it closes.
    ///
    /// Each accepted stream is handled in its own task, so a slow or stalled stream can
    /// never delay a sibling stream on the same connection. Admission is bounded by three
    /// layers — per-connection, per-node and global — and the effective limit is the most
    /// restrictive one. A stream that cannot be admitted waits for a permit instead of
    /// being failed or reset, and the loop always resumes, so a saturated peer can never
    /// stop its own connection (or another peer's connection) permanently.
    ///
    /// Permits are acquired from the narrowest scope outwards: connection, then node,
    /// then global. The global permit is taken last so a peer waiting for server-wide
    /// capacity never holds a global permit that unrelated peers need, and a single
    /// connection can never hoard node quota beyond its own connection limit.
    ///
    /// The per-connection bucket is local to this call and the per-node bucket is shared
    /// weakly, so closing the connection drops both without leaving map entries behind.
    pub async fn serve_connection(self: &Arc<Self>, connection: &QuicConnection) {
        let connection_limit = Arc::new(Semaphore::new(self.max_inflight_per_connection));
        let node_key = node_key(&connection.peer_node_id);
        let node_limit = self.node_slot(&node_key);

        loop {
            match connection.accept_task(self.idle_timeout).await {
                Ok(Some(stream)) => {
                    let connection_permit = match connection_limit.clone().acquire_owned().await {
                        Ok(permit) => permit,
                        Err(_) => break,
                    };
                    let node_permit = match node_limit.clone().acquire_owned().await {
                        Ok(permit) => permit,
                        Err(_) => break,
                    };
                    let global_permit = match self.inflight.clone().acquire_owned().await {
                        Ok(permit) => permit,
                        Err(_) => break,
                    };

                    let guard = AdmissionGuard::new(
                        global_permit,
                        connection_permit,
                        node_permit,
                        self.inflight_now.clone(),
                    );
                    self.peak_inflight.fetch_max(guard.observed(), Ordering::SeqCst);

                    let server = Arc::clone(self);
                    tokio::spawn(async move { server.handle_stream(stream, guard).await });
                }
                Ok(None) => continue,
                Err(_) => break,
            }
        }

        drop(node_limit);
        self.release_node_slot(&node_key);
    }

    /// Serve a single task stream on this connection.
    ///
    /// This reads the task request from the stream, executes it via the runtime,
    /// and sends back the result frame. The `guard` owns one permit per admission layer
    /// and is released on every exit path, including decode errors and cancellation.
    async fn handle_stream(&self, mut stream: TaskStream, guard: AdmissionGuard) {
        let request = match stream.recv_request(self.request_timeout).await {
            Ok(request) => request,
            Err(error) => {
                let code = error
                    .downcast_ref::<TaskWireError>()
                    .map(TaskWireError::code)
                    .unwrap_or(error_code::BAD_FRAME);
                let _ = stream
                    .send_result(&TaskResultFrame::failure(
                        unknown_task_id(),
                        &self.node_id,
                        code,
                        format!("invalid task frame: {error:#}"),
                    ))
                    .await;
                return;
            }
        };

        let result = match request.validate() {
            Ok(()) => self.execute_request(&request, guard).await,
            Err(error) => TaskResultFrame::failure(
                request.task_id.clone(),
                &self.node_id,
                error.code(),
                error.to_string(),
            ),
        };

        let _ = stream.send_result(&result).await;
    }

    /// Execute a task request with the given admission guard.
    async fn execute_request(
        &self,
        request: &TaskRequestFrame,
        guard: AdmissionGuard,
    ) -> TaskResultFrame {
        let descriptor = match descriptor_from_request(request) {
            Ok(descriptor) => descriptor,
            Err((code, error)) => {
                return TaskResultFrame::failure(request.task_id.clone(), &self.node_id, code, error);
            }
        };

        if let Err(error) = self.resource_admission() {
            return TaskResultFrame::failure(
                request.task_id.clone(),
                &self.node_id,
                error_code::RESOURCE_EXHAUSTED,
                format!("resource admission rejected: {error}"),
            );
        }

        // Subscribe before checking, so a completion that races with this call is still
        // observed. Only concurrent duplicates actually wait on this receiver.
        let completions = self.cache.subscribe_completions();

        match self.cache.check_or_register(&descriptor).await {
            Ok(CacheCheckResult::NewTask) => self.execute_new(descriptor, guard).await,
            Ok(CacheCheckResult::Completed(result)) => result_to_frame(result, &self.node_id, true),
            Ok(CacheCheckResult::AlreadyRunning) => {
                self.await_duplicate(&descriptor, completions, guard).await
            }
            Ok(CacheCheckResult::Failed(error)) => TaskResultFrame::failure(
                request.task_id.clone(),
                &self.node_id,
                error_code::INVALID_TASK,
                error,
            ),
            Err(error) => TaskResultFrame::failure(
                request.task_id.clone(),
                &self.node_id,
                error_code::INTERNAL,
                error.to_string(),
            ),
        }
    }

    /// Single-flight: wait for the in-flight original, then serve its stored result.
    ///
    /// This is the only place where a request future may return `Pending` while the
    /// actual work continues in the background. The guard is held for the whole wait, so
    /// a duplicate flood cannot bypass any admission layer.
    async fn await_duplicate(
        &self,
        descriptor: &TaskDescriptor,
        mut completions: broadcast::Receiver<String>,
        _guard: AdmissionGuard,
    ) -> TaskResultFrame {
        let key = descriptor.idempotency_key.clone();
        let deadline = Instant::now() + Duration::from_millis(descriptor.timeout_ms);

        loop {
            match self.cache.lookup(&key).await {
                Some(TaskExecutionState::Completed { result, .. }) => {
                    return result_to_frame(result, &self.node_id, true);
                }
                Some(TaskExecutionState::Failed { error, .. }) => {
                    return TaskResultFrame::failure(
                        descriptor.task_id.clone(),
                        &self.node_id,
                        error_code::INVALID_TASK,
                        error,
                    );
                }
                Some(TaskExecutionState::Running { .. }) => {}
                None => {
                    return TaskResultFrame::failure(
                        descriptor.task_id.clone(),
                        &self.node_id,
                        error_code::INVALID_TASK,
                        "the identical task is no longer tracked by the deduplication cache",
                    );
                }
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return TaskResultFrame::failure(
                    descriptor.task_id.clone(),
                    &self.node_id,
                    error_code::TIMEOUT,
                    "an identical task is still running and did not finish within the request timeout",
                );
            }

            let _ = tokio::time::timeout(remaining, async {
                loop {
                    match completions.recv().await {
                        Ok(completed_key) if completed_key == key => return,
                        // A different task finished; keep waiting for ours.
                        Ok(_) => continue,
                        // Buffered completions were dropped; re-read the cache instead.
                        Err(broadcast::error::RecvError::Lagged(_)) => return,
                        Err(broadcast::error::RecvError::Closed) => return,
                    }
                }
            })
            .await;
        }
    }

    /// Execute a new task, store its result, and return the result frame.
    ///
    /// This runs the task in a blocking thread via `spawn_blocking`, with a timeout.
    /// If the timeout expires, the task keeps running in the background and the whole
    /// admission guard (all three permits) is moved into a reaper task that waits for
    /// the actual completion, so a timed-out task cannot free capacity it still uses.
    async fn execute_new(
        &self,
        descriptor: TaskDescriptor,
        guard: AdmissionGuard,
    ) -> TaskResultFrame {
        let idempotency_key = descriptor.idempotency_key.clone();
        let task_id = descriptor.task_id.clone();
        let timeout = Duration::from_millis(descriptor.timeout_ms);

        let mut execution =
            tokio::task::spawn_blocking(move || crate::runtime::execute_task(&descriptor));

        match tokio::time::timeout(timeout, &mut execution).await {
            Err(_) => {
                // The blocking closure cannot be cancelled. Keep every admission permit
                // accounted for in a reaper until the real work actually ends.
                tokio::spawn(async move {
                    let _guard = guard;
                    let _ = execution.await;
                });
                self.cache
                    .store_failed(&idempotency_key, "task execution timed out".to_string())
                    .await;
                TaskResultFrame::failure(
                    task_id,
                    &self.node_id,
                    error_code::TIMEOUT,
                    "task execution timed out",
                )
            }
            Ok(Err(join_error)) => {
                let message = format!("executor task failed: {join_error}");
                self.cache
                    .store_failed(&idempotency_key, message.clone())
                    .await;
                TaskResultFrame::failure(task_id, &self.node_id, error_code::INTERNAL, message)
            }
            Ok(Ok(Err(runtime_error))) => {
                let code = runtime_error_code(&runtime_error);
                let message = runtime_error.to_string();
                self.cache
                    .store_failed(&idempotency_key, message.clone())
                    .await;
                TaskResultFrame::failure(task_id, &self.node_id, code, message)
            }
            Ok(Ok(Ok(result))) => {
                self.execution_count.fetch_add(1, Ordering::SeqCst);
                self.cache
                    .store_completed(&idempotency_key, result.clone())
                    .await;
                result_to_frame(result, &self.node_id, false)
            }
        }
    }
}

/// One admitted stream: one permit per admission layer plus the in-flight gauge.
///
/// All three permits are owned here, so every exit path releases them exactly once:
/// normal completion, decode/validation failure, duplicate wait, execution timeout
/// (moved into the reaper) and task cancellation when the connection closes.
struct AdmissionGuard {
    _global: OwnedSemaphorePermit,
    _connection: OwnedSemaphorePermit,
    _node: OwnedSemaphorePermit,
    current: Arc<AtomicUsize>,
    observed: usize,
}

impl AdmissionGuard {
    fn new(
        global: OwnedSemaphorePermit,
        connection: OwnedSemaphorePermit,
        node: OwnedSemaphorePermit,
        current: Arc<AtomicUsize>,
    ) -> Self {
        let observed = current.fetch_add(1, Ordering::SeqCst) + 1;
        Self {
            _global: global,
            _connection: connection,
            _node: node,
            current,
            observed,
        }
    }

    fn observed(&self) -> usize {
        self.observed
    }
}

impl Drop for AdmissionGuard {
    fn drop(&mut self) {
        self.current.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Admission key for a peer. Every peer without an authenticated node id shares one
/// bucket, so a missing `peer_node_id` can never bypass the per-node limit.
fn node_key(peer_node_id: &Option<String>) -> String {
    match peer_node_id {
        Some(id) if !id.is_empty() => id.clone(),
        _ => UNAUTHENTICATED_NODE_KEY.to_string(),
    }
}

fn default_max_inflight() -> usize {
    std::thread::available_parallelism()
        .map(|threads| threads.get())
        .unwrap_or(4)
        .max(1)
}

/// Client helper that issues a task over an authenticated QUIC connection and verifies
/// the returned result hash independently before handing it to the caller.
pub struct TaskClient<'a> {
    connection: &'a QuicConnection,
}

impl<'a> TaskClient<'a> {
    pub fn new(connection: &'a QuicConnection) -> Self {
        Self { connection }
    }

    /// Execute `request`, waiting at most `request.timeout_ms`.
    pub async fn execute(&self, request: &TaskRequestFrame) -> anyhow::Result<TaskResultFrame> {
        self.execute_with_timeout(request, Duration::from_millis(request.timeout_ms))
            .await
    }

    /// Execute `request` with an explicit client-side wait budget.
    pub async fn execute_with_timeout(
        &self,
        request: &TaskRequestFrame,
        timeout: Duration,
    ) -> anyhow::Result<TaskResultFrame> {
        let mut exchange = self.connection.open_task(request).await?;
        let result = exchange.recv_result_with_timeout(timeout).await?;
        result.verify_for_request(request)?;
        Ok(result)
    }
}

fn metrics_from_snapshot(snapshot: &ResourceSnapshot) -> SystemMetrics {
    let cpu_usage = snapshot
        .cpu_load_pct
        .map(|load| f32::from(load) / 100.0)
        .unwrap_or(0.0);
    let ram_usage = if snapshot.memory_total_mb > 0 {
        1.0 - (snapshot.memory_available_mb as f32 / snapshot.memory_total_mb as f32)
    } else {
        0.0
    };
    // Battery and temperature are not measured on desktop hosts; keep them permissive.
    SystemMetrics {
        cpu_usage,
        ram_usage,
        battery_percent: 100,
        is_charging: true,
        temperature_celsius: 25.0,
    }
}

fn descriptor_from_request(request: &TaskRequestFrame) -> Result<TaskDescriptor, (u32, String)> {
    let workload = WorkloadKind::from_wire(request.task_kind);
    let task_type = match workload {
        WorkloadKind::BatchHash => TaskType::BatchHash,
        WorkloadKind::NpcAi => TaskType::NpcAi,
        WorkloadKind::Unknown(kind) => {
            return Err((
                error_code::UNSUPPORTED_TASK,
                format!("unsupported workload kind {kind}"),
            ));
        }
    };
    if !request.verify_input_hash() {
        return Err((
            error_code::INVALID_TASK,
            "input hash does not match payload".to_string(),
        ));
    }

    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| {
            (
                error_code::INTERNAL,
                format!("system clock before unix epoch: {error}"),
            )
        })?
        .as_millis() as u64;

    Ok(TaskDescriptor {
        task_id: request.task_id.clone(),
        task_type,
        protocol_version: 1,
        input_hash: request.input_hash,
        payload: request.payload.clone(),
        resource_requirements: ResourceRequirements {
            cpu_cores: 1,
            memory_mb: 64,
            gpu_required: false,
        },
        priority: 50,
        deadline_unix_ms: now_ms.saturating_add(request.timeout_ms.min(MAX_DEADLINE_OFFSET_MS)),
        timeout_ms: request.timeout_ms,
        idempotency_key: request.task_id.clone(),
    })
}

fn result_to_frame(result: ExecutionResult, node_id: &str, duplicate: bool) -> TaskResultFrame {
    if result.status == TaskStatus::Success {
        TaskResultFrame::success(
            result.task_id,
            node_id,
            result.result,
            result.result_hash,
            result.execution_time_ms,
            duplicate,
        )
    } else {
        TaskResultFrame::failure(
            result.task_id,
            node_id,
            result.error_code.unwrap_or(error_code::INTERNAL),
            "task execution failed",
        )
    }
}

fn runtime_error_code(error: &RuntimeError) -> u32 {
    match error {
        RuntimeError::ValidationError(_) => error_code::INVALID_TASK,
        RuntimeError::UnsupportedTaskType => error_code::UNSUPPORTED_TASK,
        RuntimeError::ExecutionFailed(_) => error_code::INTERNAL,
    }
}

fn unknown_task_id() -> String {
    "unknown".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_limits_keep_eight_way_concurrency() {
        let server = TaskServer::new("limits-default");
        assert!(
            server.max_inflight_per_connection() >= 8,
            "default per-connection limit must keep the documented eight-way concurrency"
        );
        assert!(server.max_inflight_per_node() >= 8);
        assert!(server.max_inflight_per_node() >= server.max_inflight_per_connection());
    }

    #[test]
    fn explicit_limits_are_reported() {
        let server = TaskServer::new("limits-explicit")
            .with_max_inflight(16)
            .with_max_inflight_per_connection(3)
            .with_max_inflight_per_node(5);
        assert_eq!(server.max_inflight(), 16);
        assert_eq!(server.max_inflight_per_connection(), 3);
        assert_eq!(server.max_inflight_per_node(), 5);
    }

    #[test]
    fn resource_admission_rejects_under_pressure() {
        let server = TaskServer::new("resource-test")
            .with_resource_strategy(ResourceStrategy {
                min_battery_percent: 0,
                require_charging: false,
                max_temp_celsius: 120.0,
                cpu_usage_limit: 0.1,
                ram_usage_limit: 1.0,
            })
            .with_resource_snapshot(|| ResourceSnapshot {
                cpu_cores: 4,
                cpu_load_pct: Some(50),
                memory_total_mb: 1_024,
                memory_available_mb: 1_024,
                ..ResourceSnapshot::default()
            });

        let error = server.resource_admission().expect_err("must reject");
        assert!(error.contains("CPU"), "unexpected error: {error}");
    }

    #[test]
    fn resource_admission_is_disabled_by_default() {
        let server = TaskServer::new("resource-test-default");
        assert!(server.resource_admission().is_ok());
    }

    #[test]
    fn unauthenticated_peers_do_not_get_a_bypass_bucket() {
        assert_eq!(node_key(&None), UNAUTHENTICATED_NODE_KEY);
        assert_eq!(node_key(&Some(String::new())), UNAUTHENTICATED_NODE_KEY);
        assert_eq!(node_key(&Some("node-a".to_string())), "node-a");
    }
}