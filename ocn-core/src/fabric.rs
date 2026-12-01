//! Compute fabric: node records, resource snapshots and the local node registry.
//!
//! This is the data substrate for scheduling and negotiation. Transport (heartbeat
//! exchange) is wired separately; the registry only records what it is told and never
//! invents load numbers.

use std::collections::BTreeMap;
use std::fs;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tokio::net::UdpSocket;

/// Multicast group used for fabric heartbeats. Kept off 5353 so it never collides with
/// mDNS responders.
pub const FABRIC_GROUP: Ipv4Addr = Ipv4Addr::new(239, 255, 42, 99);

/// Default UDP port for fabric heartbeats.
pub const FABRIC_PORT: u16 = 53530;

/// One fabric heartbeat: identity, capability advertisement and a resource snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FabricHeartbeat {
    pub node_id: String,
    pub fingerprint: String,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub resources: ResourceSnapshot,
    /// UDP port the compute server listens on; the peer's IP comes from the datagram.
    #[serde(default = "default_listen_port")]
    pub listen_port: u16,
    /// Configured listen address. Unspecified hosts (`0.0.0.0`) fall back to the datagram
    /// source address on the client side.
    #[serde(default)]
    pub listen_addr: String,
    pub sent_unix_ms: u64,
}

fn default_listen_port() -> u16 {
    9100
}

/// Open the shared heartbeat socket and join the fabric multicast group.
///
/// `SO_REUSEADDR` lets several nodes run on one host, which is how the fabric is tested
/// before a second physical machine is available.
pub async fn open_fabric_socket(port: u16) -> anyhow::Result<UdpSocket> {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    socket.set_reuse_address(true)?;
    #[cfg(unix)]
    socket.set_reuse_port(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)).into())?;
    let std_socket: std::net::UdpSocket = socket.into();
    let socket = UdpSocket::from_std(std_socket)?;
    socket.join_multicast_v4(FABRIC_GROUP, Ipv4Addr::UNSPECIFIED)?;
    socket.set_multicast_loop_v4(true)?;
    Ok(socket)
}

/// Broadcast one heartbeat to the fabric group.
pub async fn send_heartbeat(socket: &UdpSocket, heartbeat: &FabricHeartbeat) -> anyhow::Result<()> {
    send_heartbeat_to(socket, heartbeat, (FABRIC_GROUP, FABRIC_PORT).into()).await
}

/// Send one heartbeat to an explicit peer. Used when multicast is one-way or blocked
/// (for example across a USB-tethered link).
pub async fn send_heartbeat_to(
    socket: &UdpSocket,
    heartbeat: &FabricHeartbeat,
    target: SocketAddr,
) -> anyhow::Result<()> {
    let payload = serde_json::to_vec(heartbeat)?;
    if payload.len() > 8192 {
        anyhow::bail!("fabric heartbeat is {} bytes, exceeding 8 KiB", payload.len());
    }
    socket.send_to(&payload, target).await?;
    Ok(())
}

/// Receive one heartbeat and the datagram source address.
pub async fn recv_heartbeat_from(
    socket: &UdpSocket,
) -> anyhow::Result<(FabricHeartbeat, SocketAddr)> {
    let mut buffer = [0u8; 8192];
    let (len, from) = socket.recv_from(&mut buffer).await?;
    let heartbeat = serde_json::from_slice(&buffer[..len])
        .map_err(|error| anyhow::anyhow!("decode fabric heartbeat: {error}"))?;
    Ok((heartbeat, from))
}

/// Receive one heartbeat from the fabric group.
pub async fn recv_heartbeat(socket: &UdpSocket) -> anyhow::Result<FabricHeartbeat> {
    Ok(recv_heartbeat_from(socket).await?.0)
}

/// Point-in-time resource view of one node. Missing values stay `None`; callers must not
/// treat an unknown GPU or CPU load as zero.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceSnapshot {
    pub cpu_cores: u16,
    pub cpu_load_pct: Option<u8>,
    pub memory_total_mb: u64,
    pub memory_available_mb: u64,
    pub gpu_present: Option<bool>,
    #[serde(default)]
    pub gpu_name: Option<String>,
    #[serde(default)]
    pub gpu_memory_mb: Option<u64>,
    pub captured_unix_ms: u64,
}

/// Best-effort GPU probe through the vendor CLI (no CUDA dependency in the core crate).
pub fn gpu_info() -> Option<(String, u64)> {
    let output = std::process::Command::new("nvidia-smi")
        .args(["--query-gpu=name,memory.total", "--format=csv,noheader"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let first = text.lines().next()?.trim();
    let mut parts = first.splitn(2, ',');
    let name = parts.next()?.trim().to_string();
    let memory = parts
        .next()
        .map(|value| {
            value
                .chars()
                .filter(|character| character.is_ascii_digit())
                .collect::<String>()
                .parse::<u64>()
                .unwrap_or(0)
        })
        .unwrap_or(0);
    if name.is_empty() {
        None
    } else {
        Some((name, memory))
    }
}

impl ResourceSnapshot {
    /// Best-effort snapshot of this process host. Fields that cannot be measured stay
    /// empty rather than being fabricated.
    pub fn collect() -> Self {
        let cpu_cores = std::thread::available_parallelism()
            .map(|threads| threads.get().min(u16::MAX as usize) as u16)
            .unwrap_or(1);
        let (memory_total_mb, memory_available_mb) = memory_mb().unwrap_or((0, 0));
        let gpu = gpu_info();
        Self {
            cpu_cores,
            cpu_load_pct: cpu_load_pct(),
            memory_total_mb,
            memory_available_mb,
            gpu_present: gpu.as_ref().map(|_| true),
            gpu_name: gpu.as_ref().map(|(name, _)| name.clone()),
            gpu_memory_mb: gpu.as_ref().map(|(_, memory)| *memory),
            captured_unix_ms: unix_ms(),
        }
    }
}

#[cfg(windows)]
fn cpu_load_pct() -> Option<u8> {
    use std::sync::Mutex;

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct FileTime {
        low: u32,
        high: u32,
    }

    impl FileTime {
        fn value(self) -> u64 {
            (u64::from(self.high) << 32) | u64::from(self.low)
        }
    }

    unsafe extern "system" {
        fn GetSystemTimes(idle: *mut FileTime, kernel: *mut FileTime, user: *mut FileTime) -> i32;
    }

    static LAST: Mutex<Option<(u64, u64)>> = Mutex::new(None);

    let mut idle = FileTime::default();
    let mut kernel = FileTime::default();
    let mut user = FileTime::default();
    let ok = unsafe { GetSystemTimes(&mut idle, &mut kernel, &mut user) };
    if ok == 0 {
        return None;
    }
    let idle = idle.value();
    let total = kernel.value().saturating_add(user.value());

    let mut last = LAST.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let load = match *last {
        Some((previous_idle, previous_total)) if total > previous_total => {
            let total_delta = total - previous_total;
            let idle_delta = idle.saturating_sub(previous_idle);
            let busy = total_delta.saturating_sub(idle_delta);
            Some(((busy.saturating_mul(100) / total_delta).min(100)) as u8)
        }
        _ => None,
    };
    *last = Some((idle, total));
    load
}

#[cfg(not(windows))]
fn cpu_load_pct() -> Option<u8> {
    use std::sync::Mutex;

    static LAST: Mutex<Option<(u64, u64)>> = Mutex::new(None);

    let stat = fs::read_to_string("/proc/stat").ok()?;
    let line = stat.lines().next()?;
    let values: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .filter_map(|value| value.parse::<u64>().ok())
        .collect();
    if values.len() < 4 {
        return None;
    }
    let idle = values[3].saturating_add(values.get(4).copied().unwrap_or(0));
    let total: u64 = values.iter().sum();

    let mut last = LAST.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let load = match *last {
        Some((previous_idle, previous_total)) if total > previous_total => {
            let total_delta = total - previous_total;
            let idle_delta = idle.saturating_sub(previous_idle);
            let busy = total_delta.saturating_sub(idle_delta);
            Some(((busy.saturating_mul(100) / total_delta).min(100)) as u8)
        }
        _ => None,
    };
    *last = Some((idle, total));
    load
}

#[cfg(windows)]
fn memory_mb() -> Option<(u64, u64)> {
    #[repr(C)]
    struct MemoryStatusEx {
        length: u32,
        memory_load: u32,
        total_phys: u64,
        avail_phys: u64,
        total_page_file: u64,
        avail_page_file: u64,
        total_virtual: u64,
        avail_virtual: u64,
        avail_extended_virtual: u64,
    }

    unsafe extern "system" {
        fn GlobalMemoryStatusEx(buffer: *mut MemoryStatusEx) -> i32;
    }

    let mut status = MemoryStatusEx {
        length: std::mem::size_of::<MemoryStatusEx>() as u32,
        memory_load: 0,
        total_phys: 0,
        avail_phys: 0,
        total_page_file: 0,
        avail_page_file: 0,
        total_virtual: 0,
        avail_virtual: 0,
        avail_extended_virtual: 0,
    };
    let ok = unsafe { GlobalMemoryStatusEx(&mut status) };
    if ok == 0 {
        return None;
    }
    Some((status.total_phys / 1024 / 1024, status.avail_phys / 1024 / 1024))
}

#[cfg(not(windows))]
fn memory_mb() -> Option<(u64, u64)> {
    let meminfo = fs::read_to_string("/proc/meminfo").ok()?;
    let mut total_kb = None;
    let mut available_kb = None;
    for line in meminfo.lines() {
        if let Some(value) = line.strip_prefix("MemTotal:") {
            total_kb = value.split_whitespace().next().and_then(|v| v.parse::<u64>().ok());
        } else if let Some(value) = line.strip_prefix("MemAvailable:") {
            available_kb = value.split_whitespace().next().and_then(|v| v.parse::<u64>().ok());
        }
    }
    Some((total_kb? / 1024, available_kb.unwrap_or(0) / 1024))
}

/// Reachability state of a node as last observed by the registry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeStatus {
    Online,
    Offline,
}

/// One known node and its last reported state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRecord {
    pub node_id: String,
    pub fingerprint: String,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub resources: ResourceSnapshot,
    pub last_seen_unix_ms: u64,
    pub status: NodeStatus,
    /// Exponentially weighted CPU load (alpha 0.3) across heartbeats.
    #[serde(default)]
    pub cpu_load_ewma_pct: Option<u8>,
}

/// Persistent registry of known nodes, keyed by node id.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct NodeRegistry {
    #[serde(default)]
    nodes: BTreeMap<String, NodeRecord>,
}

impl NodeRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Load a registry file; a missing or empty file yields an empty registry.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        if !path.exists() {
            return Ok(Self::new());
        }
        let bytes = fs::read(path)?;
        if bytes.is_empty() {
            return Ok(Self::new());
        }
        serde_json::from_slice(&bytes)
            .map_err(|error| anyhow::anyhow!("parse node registry {}: {error}", path.display()))
    }

    /// Persist the registry as sorted, pretty JSON.
    pub fn save(&self, path: &Path) -> anyhow::Result<()> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let encoded = serde_json::to_vec_pretty(self)?;
        fs::write(path, encoded)?;
        Ok(())
    }

    /// Record a heartbeat. Returns `true` when the node was unknown or came back online.
    pub fn heartbeat(&mut self, mut record: NodeRecord) -> bool {
        record.status = NodeStatus::Online;
        let previous_ewma = self
            .nodes
            .get(&record.node_id)
            .and_then(|existing| existing.cpu_load_ewma_pct);
        record.cpu_load_ewma_pct = match (previous_ewma, record.resources.cpu_load_pct) {
            (Some(previous), Some(load)) => Some(
                ((u32::from(previous) * 7 + u32::from(load) * 3) / 10).min(100) as u8,
            ),
            (None, Some(load)) => Some(load),
            (previous, None) => previous,
        };
        let was_offline = self
            .nodes
            .get(&record.node_id)
            .map(|existing| existing.status == NodeStatus::Offline)
            .unwrap_or(true);
        self.nodes.insert(record.node_id.clone(), record);
        was_offline
    }

    /// Predicted CPU load: the EWMA when available, otherwise the last snapshot.
    pub fn predicted_load(&self, node_id: &str) -> Option<u8> {
        let record = self.nodes.get(node_id)?;
        record
            .cpu_load_ewma_pct
            .or(record.resources.cpu_load_pct)
    }

    /// Mark every online node whose last heartbeat is older than `timeout` as offline.
    /// Returns the ids that transitioned in this call.
    pub fn mark_offline(&mut self, now_unix_ms: u64, timeout: Duration) -> Vec<String> {
        let timeout_ms = timeout.as_millis() as u64;
        let mut transitioned = Vec::new();
        for record in self.nodes.values_mut() {
            if record.status == NodeStatus::Online
                && now_unix_ms.saturating_sub(record.last_seen_unix_ms) > timeout_ms
            {
                record.status = NodeStatus::Offline;
                transitioned.push(record.node_id.clone());
            }
        }
        transitioned
    }

    /// Remove a node entirely; returns whether it existed.
    pub fn remove(&mut self, node_id: &str) -> bool {
        self.nodes.remove(node_id).is_some()
    }

    pub fn get(&self, node_id: &str) -> Option<&NodeRecord> {
        self.nodes.get(node_id)
    }

    pub fn nodes(&self) -> Vec<&NodeRecord> {
        self.nodes.values().collect()
    }

    pub fn online_count(&self) -> usize {
        self.nodes
            .values()
            .filter(|record| record.status == NodeStatus::Online)
            .count()
    }

    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Coarse ranking score used by the client when several paired nodes are online.
/// Available memory and cores dominate; an unknown load is treated as a mild 75 % factor
/// rather than as idle.
pub fn peer_score(resources: &ResourceSnapshot) -> u64 {
    peer_score_with(resources, resources.cpu_load_pct)
}

/// Like [`peer_score`] but with an explicit load estimate (for example an EWMA).
pub fn peer_score_with(resources: &ResourceSnapshot, load_pct: Option<u8>) -> u64 {
    let base = resources
        .memory_available_mb
        .saturating_add(u64::from(resources.cpu_cores) * 64);
    let factor = match load_pct {
        Some(load) => u64::from(100u8.saturating_sub(load.min(100))),
        None => 75,
    };
    base.saturating_mul(factor) / 100
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(node_id: &str, seen_ms: u64) -> NodeRecord {
        NodeRecord {
            node_id: node_id.to_string(),
            fingerprint: "a".repeat(64),
            capabilities: vec!["workload:batch_hash".to_string()],
            resources: ResourceSnapshot {
                cpu_cores: 8,
                cpu_load_pct: Some(25),
                memory_total_mb: 16_384,
                memory_available_mb: 8_192,
                gpu_present: Some(true),
                gpu_name: Some("test-gpu".into()),
                gpu_memory_mb: Some(8192),
                captured_unix_ms: seen_ms,
            },
            last_seen_unix_ms: seen_ms,
            status: NodeStatus::Online,
            cpu_load_ewma_pct: None,
        }
    }

    #[test]
    fn heartbeat_marks_unknown_and_returning_nodes() {
        let mut registry = NodeRegistry::new();
        assert!(registry.heartbeat(record("node-a", 1_000)));
        assert!(!registry.heartbeat(record("node-a", 2_000)));
        assert_eq!(registry.online_count(), 1);

        let offline = registry.mark_offline(20_000, Duration::from_secs(5));
        assert_eq!(offline, vec!["node-a".to_string()]);
        assert_eq!(registry.online_count(), 0);

        assert!(registry.heartbeat(record("node-a", 21_000)));
        assert_eq!(registry.online_count(), 1);
    }

    #[test]
    fn offline_timeout_does_not_fire_early() {
        let mut registry = NodeRegistry::new();
        registry.heartbeat(record("node-a", 10_000));
        assert!(registry
            .mark_offline(12_000, Duration::from_secs(5))
            .is_empty());
        assert_eq!(registry.online_count(), 1);
    }

    #[test]
    fn registry_roundtrips_through_json() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..").join("target")
            .join("test-tmp")
            .join(format!("fabric-{}-{unique}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("registry.json");

        let mut registry = NodeRegistry::load(&path).expect("load missing");
        assert!(registry.is_empty());
        registry.heartbeat(record("node-b", 1_000));
        registry.heartbeat(record("node-a", 1_000));
        registry.save(&path).expect("save");

        let loaded = NodeRegistry::load(&path).expect("reload");
        assert_eq!(loaded.len(), 2);
        let ids: Vec<&str> = loaded.nodes().iter().map(|n| n.node_id.as_str()).collect();
        assert_eq!(ids, vec!["node-a", "node-b"]);
        assert_eq!(loaded.get("node-a").expect("node-a").resources.cpu_cores, 8);
    }

    #[test]
    fn ewma_smooths_load_and_predicts() {
        let mut registry = NodeRegistry::new();

        let mut busy = record("node-a", 1_000);
        busy.resources.cpu_load_pct = Some(100);
        registry.heartbeat(busy);
        assert_eq!(registry.predicted_load("node-a"), Some(100));

        let mut idle = record("node-a", 2_000);
        idle.resources.cpu_load_pct = Some(0);
        registry.heartbeat(idle);
        assert_eq!(registry.predicted_load("node-a"), Some(70));
    }

    #[test]
    fn heartbeat_roundtrips_through_json() {
        let heartbeat = FabricHeartbeat {
            node_id: "node-a".to_string(),
            fingerprint: "a".repeat(64),
            capabilities: vec!["workload:batch_hash".to_string()],
            resources: ResourceSnapshot {
                cpu_cores: 4,
                cpu_load_pct: None,
                memory_total_mb: 8_192,
                memory_available_mb: 4_096,
                gpu_present: None,
                gpu_name: None,
                gpu_memory_mb: None,
                captured_unix_ms: 42,
            },
            sent_unix_ms: 43,
            listen_port: 9100,
            listen_addr: "0.0.0.0:9100".to_string(),
        };
        let encoded = serde_json::to_vec(&heartbeat).expect("encode");
        let decoded: FabricHeartbeat = serde_json::from_slice(&encoded).expect("decode");
        assert_eq!(decoded, heartbeat);
    }

    #[test]
    fn peer_score_prefers_memory_then_cores() {
        let small = ResourceSnapshot {
            cpu_cores: 32,
            memory_available_mb: 1_024,
            ..ResourceSnapshot::default()
        };
        let large = ResourceSnapshot {
            cpu_cores: 4,
            memory_available_mb: 8_192,
            ..ResourceSnapshot::default()
        };
        assert!(peer_score(&large) > peer_score(&small));
    }

    #[test]
    fn peer_score_penalises_cpu_load() {
        let idle = ResourceSnapshot {
            cpu_cores: 4,
            memory_available_mb: 4_096,
            cpu_load_pct: Some(10),
            ..ResourceSnapshot::default()
        };
        let busy = ResourceSnapshot {
            cpu_load_pct: Some(90),
            ..idle.clone()
        };
        assert!(peer_score(&idle) > peer_score(&busy));
    }

    #[test]
    fn collect_reports_cores_and_timestamp() {
        let snapshot = ResourceSnapshot::collect();
        assert!(snapshot.cpu_cores >= 1);
        assert!(snapshot.captured_unix_ms > 0);
    }
}
