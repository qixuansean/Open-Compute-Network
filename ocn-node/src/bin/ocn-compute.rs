//! Real-device OCN compute server and client.
//!
//! One binary, two roles:
//!
//! ```text
//! ocn-compute server --node-id compute-b-01 --listen 0.0.0.0:9100
//! ocn-compute client --server 192.168.68.x:9100 \
//!     --server-node-id compute-b-01 --server-fingerprint <sha256-hex>
//! ```
//!
//! The server wraps the existing `TaskServer` + `QuicTransport`; the client wraps the
//! existing `TaskClient` + `QuicTransport`. The B-2 handshake, TLS certificate pinning,
//! task wire protocol and `ComputeExecutor` are reused unchanged. Nothing here disables
//! TLS verification or bypasses B-2 identity checks.
//!
//! Secrets: the pairing token is read from an environment variable by default. It is
//! never printed. Identity private keys stay in the identity directory and are never
//! logged. Only the public certificate fingerprint is printed, for out-of-band pairing.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use clap::{Args, Parser, Subcommand, ValueEnum};
use ocn_compute::npc_ai;
use ocn_compute::checkpoint::TaskCheckpoint;
use ocn_compute::{GameSdk, RemoteNpcPlanner};
use ocn_compute::queue::{QueuedTask, TaskQueue};
use ocn_compute::server::{TaskClient, TaskServer};
use ocn_core::identity::{get_pairing_store, init_pairing_store, save_pairing_store, NodeIdentity};
use ocn_core::task_wire::{error_code, read_task_frame};
use ocn_core::{
    open_fabric_socket, peer_score, peer_score_with, platform_id,
    recv_heartbeat_from, send_heartbeat, send_heartbeat_to, ConnectionState, FabricHeartbeat,
    NodeRecord, NodeRegistry, NodeStatus, QuicConnection, QuicTransport, ResourceSnapshot,
    TaskRequestFrame, TaskResultFrame, Transport, FABRIC_GROUP, FABRIC_PORT,
};
use serde::Serialize;
use sha2::{Digest, Sha256};

const DEFAULT_ENV_TOKEN: &str = "OCN_PAIRING_TOKEN";
const DEFAULT_IDENTITY_DIR: &str = "ocn_identities";
const TASK_TIMEOUT_MS: u64 = 30_000;
const CONNECT_TIMEOUT_SECS: u64 = 15;

#[derive(Parser, Debug)]
#[command(
    name = "ocn-compute",
    version,
    about = "OCN real-device compute server/client over B-2 authenticated QUIC"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Run the OCN compute server that executes BatchHash tasks.
    Server(ServerArgs),
    /// Run the OCN compute client that submits tasks and verifies results.
    Client(ClientArgs),
    /// Add one task to a persistent queue.
    Enqueue(EnqueueArgs),
    /// Drain a persistent queue by scheduling its tasks to discovered nodes.
    Drain(DrainArgs),
    /// Long-running coordinator: keeps draining the queue as nodes appear and disappear.
    Coordinator(CoordinatorArgs),
    /// Split an npc_ai batch across discovered nodes and merge the verified results.
    Shard(ShardArgs),
    /// Compare local execution against one remote node.
    Bench(BenchArgs),
    /// Run the same task on several nodes and report whether their results agree.
    Audit(AuditArgs),
    /// Print this host's resource snapshot (CPU, memory, GPU).
    Probe,
    /// UDP relay: forwards QUIC datagrams to a node behind NAT.
    Relay(RelayArgs),
    /// Game SDK demo: offload NPC planning, fall back to local execution.
    Game(GameArgs),
}

#[derive(Args, Debug, Clone)]
struct GameArgs {
    /// npc_ai payload JSON.
    #[arg(long)]
    payload_file: PathBuf,

    /// Optional node as NODE_ID@ADDR@FINGERPRINT; without it the SDK runs locally.
    #[arg(long = "peer", value_name = "NODE@ADDR@FINGERPRINT")]
    peers: Vec<String>,

    /// Remote deadline in milliseconds before falling back to local execution.
    #[arg(long, default_value_t = 250)]
    timeout_ms: u64,

    #[arg(long)]
    identity_dir: Option<PathBuf>,

    #[arg(long, default_value = "game-client")]
    node_id: String,

    #[arg(long, default_value = "OCN-Game")]
    name: String,

    #[arg(long, default_value = DEFAULT_ENV_TOKEN)]
    token_env: String,

    #[arg(long)]
    token: Option<String>,

    #[arg(long, default_value_t = 5)]
    connect_timeout_secs: u64,
}

#[derive(Args, Debug, Clone)]
struct RelayArgs {
    /// Local address to listen on, for example 0.0.0.0:9500.
    #[arg(long)]
    listen: String,

    /// Node address to forward datagrams to, for example 10.0.0.5:9100.
    #[arg(long)]
    target: String,
}

#[derive(Args, Debug)]
struct ServerArgs {
    /// OCN node id advertised during the B-2 handshake.
    #[arg(long, default_value = "compute-b-01")]
    node_id: String,

    /// UDP address to bind. Defaults to loopback; use a LAN address only in a controlled network.
    #[arg(long, default_value = "127.0.0.1:9100")]
    listen: String,

    /// Directory holding the persistent certificate and key.
    #[arg(long)]
    identity_dir: Option<PathBuf>,

    /// Human readable node name sent in NodeInfo.
    #[arg(long, default_value = "OCN-Compute-Server")]
    name: String,

    /// Environment variable holding the pairing token (preferred).
    #[arg(long, default_value = DEFAULT_ENV_TOKEN)]
    token_env: String,

    /// Pairing token on the command line. Visible to other local processes; prefer --token-env.
    #[arg(long)]
    token: Option<String>,

    /// How often to print the executed-task counter.
    #[arg(long, default_value_t = 10)]
    stats_interval_secs: u64,

    /// Refuse tasks while host CPU load exceeds this percentage.
    #[arg(long, default_value_t = 98)]
    max_cpu_percent: u8,

    /// Refuse tasks while host RAM usage exceeds this percentage.
    #[arg(long, default_value_t = 95)]
    max_ram_percent: u8,

    /// Extra peer address (ip:53530) for heartbeats when multicast is blocked.
    #[arg(long = "fabric-peer")]
    fabric_peers: Vec<String>,

    /// Local UDP port for fabric heartbeats (default 53530).
    #[arg(long, default_value_t = 53530)]
    fabric_port: u16,
}

#[derive(Args, Debug)]
struct ClientArgs {
    /// Server address. Omit together with the node id and fingerprint to auto-select a
    /// paired node from fabric heartbeats.
    #[arg(long)]
    server: Option<String>,

    /// OCN node id of the server, obtained out-of-band.
    #[arg(long)]
    server_node_id: Option<String>,

    /// SHA-256 certificate fingerprint of the server, obtained out-of-band (64 hex chars).
    #[arg(long)]
    server_fingerprint: Option<String>,

    /// How long discovery may wait for a paired node advertisement.
    #[arg(long, default_value_t = 10)]
    discover_timeout_secs: u64,

    /// Local UDP port for fabric discovery (default 53530).
    #[arg(long, default_value_t = 53530)]
    fabric_port: u16,

    /// OCN node id of this client.
    #[arg(long, default_value = "compute-a-01")]
    node_id: String,

    /// Directory holding the persistent certificate and key.
    #[arg(long)]
    identity_dir: Option<PathBuf>,

    /// Human readable node name sent in NodeInfo.
    #[arg(long, default_value = "OCN-Compute-Client")]
    name: String,

    /// Environment variable holding the pairing token (preferred).
    #[arg(long, default_value = DEFAULT_ENV_TOKEN)]
    token_env: String,

    /// Pairing token on the command line. Visible to other local processes; prefer --token-env.
    #[arg(long)]
    token: Option<String>,

    /// Scenario to run.
    #[arg(long, value_enum, default_value = "all")]
    scenario: Scenario,

    /// Evidence label written to the report, for example dual-device or single-device-two-process.
    #[arg(long, default_value = "unlabeled")]
    label: String,

    /// Optional path for a JSON metrics report.
    #[arg(long)]
    report: Option<PathBuf>,

    /// Maximum time to wait for the authenticated connection.
    #[arg(long, default_value_t = CONNECT_TIMEOUT_SECS)]
    connect_timeout_secs: u64,
}

#[derive(Args, Debug)]
struct EnqueueArgs {
    /// Queue file to append to.
    #[arg(long)]
    queue: PathBuf,

    /// Unique task id.
    #[arg(long)]
    task_id: String,

    /// Task payload as UTF-8 text.
    #[arg(long, required_unless_present = "payload_file", conflicts_with = "payload_file")]
    payload: Option<String>,

    /// Task payload read from a file (binary safe).
    #[arg(long)]
    payload_file: Option<PathBuf>,

    /// Higher priorities run first.
    #[arg(long, default_value_t = 0)]
    priority: u8,

    #[arg(long, default_value_t = 30_000)]
    timeout_ms: u64,

    /// Workload id (1 = batch_hash).
    #[arg(long, default_value_t = 1)]
    workload_kind: u16,

    /// Task id that must complete before this task may run (repeatable).
    #[arg(long = "depends-on")]
    depends_on: Vec<String>,
}

#[derive(Args, Debug, Clone)]
struct DrainArgs {
    /// Queue file to drain.
    #[arg(long)]
    queue: PathBuf,

    /// Node id of this queue worker.
    #[arg(long, default_value = "queue-worker")]
    node_id: String,

    #[arg(long)]
    identity_dir: Option<PathBuf>,

    #[arg(long, default_value = "OCN-Queue-Worker")]
    name: String,

    #[arg(long, default_value = DEFAULT_ENV_TOKEN)]
    token_env: String,

    #[arg(long)]
    token: Option<String>,

    #[arg(long, default_value_t = 10)]
    discover_timeout_secs: u64,

    /// Local UDP port for fabric discovery (default 53530).
    #[arg(long, default_value_t = 53530)]
    fabric_port: u16,

    /// Lease duration before a task may be retried.
    #[arg(long, default_value_t = 60)]
    lease_secs: u64,

    #[arg(long, default_value_t = 20)]
    connect_timeout_secs: u64,

    /// Concurrent queue workers.
    #[arg(long, default_value_t = 1)]
    workers: usize,
}

#[derive(Args, Debug, Clone)]
struct CoordinatorArgs {
    #[arg(long)]
    queue: PathBuf,

    #[arg(long, default_value = "coordinator")]
    node_id: String,

    #[arg(long)]
    identity_dir: Option<PathBuf>,

    #[arg(long, default_value = "OCN-Coordinator")]
    name: String,

    #[arg(long, default_value = DEFAULT_ENV_TOKEN)]
    token_env: String,

    #[arg(long)]
    token: Option<String>,

    #[arg(long, default_value_t = 10)]
    discover_timeout_secs: u64,

    /// Local UDP port for fabric discovery (default 53530).
    #[arg(long, default_value_t = 53530)]
    fabric_port: u16,

    #[arg(long, default_value_t = 60)]
    lease_secs: u64,

    #[arg(long, default_value_t = 20)]
    connect_timeout_secs: u64,

    #[arg(long, default_value_t = 1)]
    workers: usize,

    /// Seconds between scheduling cycles.
    #[arg(long, default_value_t = 5)]
    interval_secs: u64,

    /// Optional HTTP API bind address, for example 127.0.0.1:9090.
    #[arg(long)]
    api_bind: Option<String>,

    /// Optional bearer token required by the HTTP API.
    #[arg(long)]
    api_token: Option<String>,
}

impl CoordinatorArgs {
    fn as_drain_args(&self) -> DrainArgs {
        DrainArgs {
            queue: self.queue.clone(),
            node_id: self.node_id.clone(),
            identity_dir: self.identity_dir.clone(),
            name: self.name.clone(),
            token_env: self.token_env.clone(),
            token: self.token.clone(),
            discover_timeout_secs: self.discover_timeout_secs,
            fabric_port: self.fabric_port,
            lease_secs: self.lease_secs,
            connect_timeout_secs: self.connect_timeout_secs,
            workers: self.workers,
        }
    }
}

#[derive(Args, Debug, Clone)]
struct AuditArgs {
    /// npc_ai payload JSON sent unchanged to every audited node.
    #[arg(long)]
    payload_file: PathBuf,

    /// Node to audit as NODE_ID@ADDR@FINGERPRINT (repeatable).
    #[arg(long = "peer", value_name = "NODE@ADDR@FINGERPRINT")]
    peers: Vec<String>,

    #[arg(long)]
    identity_dir: Option<PathBuf>,

    #[arg(long, default_value = "audit-client")]
    node_id: String,

    #[arg(long, default_value = "OCN-Audit")]
    name: String,

    #[arg(long, default_value = DEFAULT_ENV_TOKEN)]
    token_env: String,

    #[arg(long)]
    token: Option<String>,

    #[arg(long, default_value_t = 20)]
    connect_timeout_secs: u64,

    /// How many times each node executes the payload.
    #[arg(long, default_value_t = 1)]
    samples: usize,

    /// Fraction of samples the majority result must reach to satisfy quorum.
    #[arg(long, default_value_t = 0.66)]
    quorum: f64,
}

#[derive(Args, Debug, Clone)]
struct BenchArgs {
    /// npc_ai payload JSON; repeat for a size/payload matrix.
    #[arg(long = "payload-file", required = true)]
    payload_files: Vec<PathBuf>,

    /// Explicit node as NODE_ID@ADDR@FINGERPRINT; repeat to benchmark several nodes.
    #[arg(long = "peer", value_name = "NODE@ADDR@FINGERPRINT")]
    peers: Vec<String>,

    #[arg(long, default_value_t = 5)]
    iterations: usize,

    #[arg(long, default_value = "bench-client")]
    node_id: String,

    #[arg(long)]
    identity_dir: Option<PathBuf>,

    #[arg(long, default_value = "OCN-Bench")]
    name: String,

    #[arg(long, default_value = DEFAULT_ENV_TOKEN)]
    token_env: String,

    #[arg(long)]
    token: Option<String>,

    #[arg(long, default_value_t = 10)]
    discover_timeout_secs: u64,

    /// Local UDP port for fabric discovery (default 53530).
    #[arg(long, default_value_t = 53530)]
    fabric_port: u16,

    #[arg(long, default_value_t = 20)]
    connect_timeout_secs: u64,
}

#[derive(Args, Debug, Clone)]
struct ShardArgs {
    /// npc_ai payload JSON to split.
    #[arg(long)]
    payload_file: PathBuf,

    /// Number of sub-batches to distribute.
    #[arg(long, default_value_t = 2)]
    parts: usize,

    #[arg(long, default_value = "shard-client")]
    node_id: String,

    #[arg(long)]
    identity_dir: Option<PathBuf>,

    #[arg(long, default_value = "OCN-Shard-Client")]
    name: String,

    #[arg(long, default_value = DEFAULT_ENV_TOKEN)]
    token_env: String,

    #[arg(long)]
    token: Option<String>,

    #[arg(long, default_value_t = 10)]
    discover_timeout_secs: u64,

    /// Local UDP port for fabric discovery (default 53530).
    #[arg(long, default_value_t = 53530)]
    fabric_port: u16,

    #[arg(long, default_value_t = 20)]
    connect_timeout_secs: u64,

    /// Resume from / save completed shard results here.
    #[arg(long)]
    checkpoint: Option<PathBuf>,

    /// Explicit peer as NODE_ID@ADDR@FINGERPRINT (repeatable); skips discovery.
    #[arg(long = "peer", value_name = "NODE@ADDR@FINGERPRINT")]
    peers: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Scenario {
    All,
    Small,
    #[value(name = "256k")]
    Payload256k,
    #[value(name = "1m")]
    Payload1m,
    Concurrent,
    Duplicate,
    Invalid,
    Timeout,
}

impl Scenario {
    fn name(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Small => "small",
            Self::Payload256k => "256k",
            Self::Payload1m => "1m",
            Self::Concurrent => "concurrent",
            Self::Duplicate => "duplicate",
            Self::Invalid => "invalid",
            Self::Timeout => "timeout",
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    match Cli::parse().command {
        Command::Server(args) => run_server(args).await,
        Command::Client(args) => run_client(args).await,
        Command::Enqueue(args) => run_enqueue(args),
        Command::Drain(args) => run_drain(args).await,
        Command::Coordinator(args) => run_coordinator(args).await,
        Command::Shard(args) => run_shard(args).await,
        Command::Bench(args) => run_bench(args).await,
        Command::Audit(args) => run_audit(args).await,
        Command::Probe => {
            let resources = ResourceSnapshot::collect();
            println!("OCN_RESOURCES {}", serde_json::to_string(&resources)?);
            Ok(())
        }
        Command::Relay(args) => run_relay(args).await,
        Command::Game(args) => run_game(args).await,
    }
}

async fn run_fabric(
    node_id: String,
    fingerprint: String,
    identity_dir: PathBuf,
    listen_port: u16,
    listen_addr: String,
    peers: Vec<SocketAddr>,
    fabric_port: u16,
) -> anyhow::Result<()> {
    let socket = open_fabric_socket(fabric_port)
        .await
        .context("bind fabric heartbeat socket")?;
    let registry_path = identity_dir.join("registry.json");
    let mut registry = NodeRegistry::load(&registry_path).context("load node registry")?;

    println!(
        "OCN_FABRIC_READY node_id={} group={} port={} registry={}",
        node_id,
        FABRIC_GROUP,
        fabric_port,
        registry_path.display()
    );

    let mut ticker = tokio::time::interval(Duration::from_secs(5));
    let mut learned: std::collections::HashSet<SocketAddr> = std::collections::HashSet::new();
    let seed_path = identity_dir.join("fabric_seeds.json");
    let mut seeds: Vec<SocketAddr> = peers.clone();
    if let Ok(bytes) = std::fs::read(&seed_path) {
        if let Ok(saved) = serde_json::from_slice::<Vec<String>>(&bytes) {
            for entry in saved {
                if let Ok(addr) = entry.parse::<SocketAddr>() {
                    if !seeds.contains(&addr) {
                        seeds.push(addr);
                    }
                }
            }
        }
    }
    let _ = save_fabric_seeds(&seed_path, &seeds);
    loop {
        enum Event {
            Tick,
            Heartbeat(Option<(FabricHeartbeat, SocketAddr)>),
        }

        let event = tokio::select! {
            _ = ticker.tick() => Event::Tick,
            received = recv_heartbeat_from(&socket) => Event::Heartbeat(received.ok()),
        };

        match event {
            Event::Tick => {
                let resources = ResourceSnapshot::collect();
                let mut capabilities = vec![
                    "workload:batch_hash".to_string(),
                    "workload:npc_ai".to_string(),
                ];
                if resources.gpu_present == Some(true) {
                    capabilities.push("gpu".to_string());
                }
                let heartbeat = FabricHeartbeat {
                    node_id: node_id.clone(),
                    fingerprint: fingerprint.clone(),
                    capabilities,
                    resources,
                    listen_port,
                    listen_addr: listen_addr.clone(),
                    sent_unix_ms: now_ms(),
                };
                let _ = send_heartbeat_to(
                    &socket,
                    &heartbeat,
                    SocketAddr::from((FABRIC_GROUP, FABRIC_PORT)),
                )
                .await;
                if fabric_port != FABRIC_PORT {
                    let _ = send_heartbeat_to(
                        &socket,
                        &heartbeat,
                        SocketAddr::from((FABRIC_GROUP, fabric_port)),
                    )
                    .await;
                }
                for peer in &seeds {
                    let _ = send_heartbeat_to(&socket, &heartbeat, *peer).await;
                }
                for peer in &learned {
                    let _ = send_heartbeat_to(&socket, &heartbeat, *peer).await;
                }
                let offline =
                    registry.mark_offline(heartbeat.sent_unix_ms, Duration::from_secs(15));
                if !offline.is_empty() {
                    for peer in &offline {
                        println!("OCN_PEER_OFFLINE node_id={peer}");
                    }
                    let _ = registry.save(&registry_path);
                }
            }
            Event::Heartbeat(Some((heartbeat, from))) => {
                if learned.len() < 32 && learned.insert(from) && !seeds.contains(&from) {
                    seeds.push(from);
                    let _ = save_fabric_seeds(&seed_path, &seeds);
                    println!("OCN_FABRIC_SEED_LEARNED peer={from}");
                }
                if heartbeat.node_id != node_id {
                    let record = NodeRecord {
                        node_id: heartbeat.node_id.clone(),
                        fingerprint: heartbeat.fingerprint.clone(),
                        capabilities: heartbeat.capabilities.clone(),
                        resources: heartbeat.resources.clone(),
                        last_seen_unix_ms: heartbeat.sent_unix_ms,
                            status: NodeStatus::Online,
                            cpu_load_ewma_pct: None,
                        };
                    let newly_online = registry.heartbeat(record);
                    if newly_online {
                        println!(
                            "OCN_PEER_ONLINE node_id={} cpu_cores={} mem_total_mb={} mem_available_mb={} capabilities={:?}",
                            heartbeat.node_id,
                            heartbeat.resources.cpu_cores,
                            heartbeat.resources.memory_total_mb,
                            heartbeat.resources.memory_available_mb,
                            heartbeat.capabilities
                        );
                    }
                    let _ = registry.save(&registry_path);
                }
            }
            Event::Heartbeat(None) => {}
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn save_fabric_seeds(path: &std::path::Path, seeds: &[SocketAddr]) -> anyhow::Result<()> {
    let encoded: Vec<String> = seeds.iter().map(|addr| addr.to_string()).collect();
    std::fs::write(path, serde_json::to_vec_pretty(&encoded)?)?;
    Ok(())
}

async fn run_server(args: ServerArgs) -> anyhow::Result<()> {
    let token = resolve_token(&args.token_env, args.token.as_deref())?;
    let socket: SocketAddr = args
        .listen
        .parse()
        .with_context(|| format!("invalid --listen address '{}'", args.listen))?;

    let identity_dir = args
        .identity_dir
        .clone()
        .unwrap_or_else(default_identity_dir);
    let identity = NodeIdentity::load_or_generate(&args.node_id, &identity_dir)
        .context("load or generate server identity")?;
    let pairing_file = identity_dir.join("peers.json");
    init_pairing_store(&pairing_file).context("load pairing store")?;

    let transport = QuicTransport::new(
        identity.clone(),
        None,
        token,
        args.name,
        platform_id(),
        socket.port(),
        vec!["compute".to_string()],
    );

    let mut rx = transport
        .start_server(&args.listen)
        .await
        .with_context(|| format!("start QUIC server on {}", args.listen))?;

    let fabric_peers: Vec<SocketAddr> = args
        .fabric_peers
        .iter()
        .map(|peer| {
            peer.parse::<SocketAddr>()
                .with_context(|| format!("invalid --fabric-peer address '{peer}'"))
        })
        .collect::<anyhow::Result<_>>()?;

    let fabric_node_id = args.node_id.clone();
    let fabric_fingerprint = identity.fingerprint.clone();
    let fabric_dir = identity_dir.clone();
    let fabric_port = socket.port();
    let fabric_addr = socket.to_string();
    tokio::spawn(async move {
        if let Err(error) = run_fabric(
            fabric_node_id,
            fabric_fingerprint,
            fabric_dir,
            fabric_port,
            fabric_addr,
            fabric_peers,
            args.fabric_port,
        )
        .await
        {
            eprintln!("OCN_FABRIC_DISABLED {error:#}");
        }
    });

    println!(
        "OCN_COMPUTE_SERVER_READY node_id={} fingerprint={} listen={}",
        args.node_id, identity.fingerprint, socket
    );
    if !socket.ip().is_loopback() {
        println!(
            "OCN_COMPUTE_SERVER_NETWORK_WARNING bind={} is not loopback; allow this UDP port only on the private/controlled network",
            socket
        );
    }

    let resource_strategy = ocn_compute::ResourceStrategy {
        min_battery_percent: 0,
        require_charging: false,
        max_temp_celsius: 120.0,
        cpu_usage_limit: (args.max_cpu_percent.min(100) as f32) / 100.0,
        ram_usage_limit: (args.max_ram_percent.min(100) as f32) / 100.0,
    };
    let server = Arc::new(
        TaskServer::new(args.node_id.clone()).with_resource_strategy(resource_strategy),
    );
    let stats_server = server.clone();
    let stats_interval = Duration::from_secs(args.stats_interval_secs.max(1));
    let stats_task = tokio::spawn(async move {
        loop {
            tokio::time::sleep(stats_interval).await;
            println!(
                "OCN_SERVER_STATS executed_total={}",
                stats_server.execution_count()
            );
        }
    });

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!("OCN_COMPUTE_SERVER_STOPPING");
                break;
            }
            incoming = rx.recv() => {
                let Some((_packet, handle)) = incoming else { break };
                let peer = handle.remote_addr();
                let peer_node = handle.as_quic().and_then(|connection| connection.peer_node_id.clone());
                println!(
                    "OCN_CLIENT_AUTHENTICATED peer={} peer_node_id={}",
                    peer,
                    peer_node.unwrap_or_else(|| "unknown".to_string())
                );

                let server = server.clone();
                tokio::spawn(async move {
                    if let Some(connection) = handle.as_quic() {
                        server.serve_connection(connection).await;
                    }
                    println!("OCN_CLIENT_DISCONNECTED peer={}", peer);
                });
            }
        }
    }

    stats_task.abort();
    println!(
        "OCN_COMPUTE_SERVER_STOPPED executed_total={}",
        server.execution_count()
    );
    Ok(())
}

/// Resolve the server endpoint: explicit out-of-band arguments, or fabric discovery
/// restricted to nodes already present in the local pairing file.
#[derive(Clone, Debug)]
struct PeerCandidate {
    node_id: String,
    fingerprint: String,
    addr: SocketAddr,
    resources: ResourceSnapshot,
}

fn rank_candidates_with_history(
    mut candidates: Vec<PeerCandidate>,
    identity_dir: &std::path::Path,
) -> Vec<PeerCandidate> {
    let registry = NodeRegistry::load(&identity_dir.join("registry.json"))
        .unwrap_or_else(|_| NodeRegistry::new());
    candidates.sort_by(|left, right| {
        let left_score = peer_score_with(
            &left.resources,
            registry
                .predicted_load(&left.node_id)
                .or(left.resources.cpu_load_pct),
        );
        let right_score = peer_score_with(
            &right.resources,
            registry
                .predicted_load(&right.node_id)
                .or(right.resources.cpu_load_pct),
        );
        right_score
            .cmp(&left_score)
            .then_with(|| left.node_id.cmp(&right.node_id))
    });
    candidates
}

/// Resolve candidate endpoints: explicit out-of-band arguments, or fabric discovery
/// restricted to nodes already present in the local pairing file.
async fn resolve_candidates(
    args: &ClientArgs,
    identity_dir: &std::path::Path,
    node_id: &str,
    fingerprint: &str,
) -> anyhow::Result<Vec<PeerCandidate>> {
    match (
        &args.server,
        &args.server_node_id,
        &args.server_fingerprint,
    ) {
        (Some(server), Some(node_id), Some(fingerprint)) => Ok(vec![PeerCandidate {
            node_id: node_id.clone(),
            fingerprint: fingerprint.clone(),
            addr: server
                .parse::<SocketAddr>()
                .with_context(|| format!("invalid --server address '{server}'"))?,
            resources: ResourceSnapshot::default(),
        }]),
        (None, None, None) => {
            let timeout = Duration::from_secs(args.discover_timeout_secs.max(1));
            let candidates = rank_candidates_with_history(
                discover_paired_peers(timeout, node_id, fingerprint, args.fabric_port).await?,
                identity_dir,
            );
            if candidates.is_empty() {
                anyhow::bail!("no paired compute node advertised within the discovery timeout");
            }
            for candidate in &candidates {
                println!(
                    "OCN_PEER_CANDIDATE node_id={} server={} cpu_cores={} mem_available_mb={}",
                    candidate.node_id,
                    candidate.addr,
                    candidate.resources.cpu_cores,
                    candidate.resources.memory_available_mb
                );
            }
            Ok(candidates)
        }
        _ => anyhow::bail!(
            "--server, --server-node-id and --server-fingerprint must be supplied together, or all omitted for discovery"
        ),
    }
}

/// Collect heartbeats from paired nodes that advertise `workload:batch_hash`.
///
/// The fingerprint is taken from the pairing store, never from the unauthenticated
/// heartbeat, so discovery cannot silently pin an attacker's certificate. Once one
/// candidate is seen, discovery waits one more second for peers before ranking them.
async fn discover_paired_peers(
    timeout: Duration,
    node_id: &str,
    fingerprint: &str,
    fabric_port: u16,
) -> anyhow::Result<Vec<PeerCandidate>> {
    let socket = open_fabric_socket(fabric_port)
        .await
        .context("open fabric socket for discovery")?;

    // Announce ourselves once: a peer whose multicast does not reach us learns our source
    // address from this probe and can answer with unicast heartbeats.
    let probe = FabricHeartbeat {
        node_id: node_id.to_string(),
        fingerprint: fingerprint.to_string(),
        capabilities: Vec::new(),
        resources: ResourceSnapshot::default(),
        listen_port: 0,
        listen_addr: String::new(),
        sent_unix_ms: now_ms(),
    };
    let _ = send_heartbeat(&socket, &probe).await;

    let deadline = Instant::now() + timeout;
    let mut last_probe = Instant::now();
    let mut candidates: std::collections::BTreeMap<String, PeerCandidate> =
        std::collections::BTreeMap::new();
    let mut settle_deadline: Option<Instant> = None;

    loop {
        let now = Instant::now();
        let effective_deadline = settle_deadline.unwrap_or(deadline);
        if now >= effective_deadline {
            break;
        }
        if now.duration_since(last_probe) >= Duration::from_secs(2) {
            let _ = send_heartbeat(&socket, &probe).await;
            last_probe = now;
        }
        let remaining = effective_deadline.saturating_duration_since(now);
        let received = tokio::time::timeout(
            remaining.min(Duration::from_millis(500)),
            recv_heartbeat_from(&socket),
        )
        .await;
        let (heartbeat, from) = match received {
            Ok(Ok(value)) => value,
            Ok(Err(_)) => continue,
            Err(_) => continue,
        };
        if !heartbeat
            .capabilities
            .iter()
            .any(|capability| capability == "workload:batch_hash")
        {
            continue;
        }
        let pairing = {
            let store = get_pairing_store()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            store.check_pairing(&heartbeat.node_id, &heartbeat.fingerprint)
        };
        match pairing {
            Some(true) => {
                let addr = peer_address(&heartbeat, from);
                candidates.insert(
                    heartbeat.node_id.clone(),
                    PeerCandidate {
                        node_id: heartbeat.node_id,
                        fingerprint: heartbeat.fingerprint,
                        addr,
                        resources: heartbeat.resources,
                    },
                );
                if settle_deadline.is_none() {
                    settle_deadline = Some(Instant::now() + Duration::from_millis(1000));
                }
            }
            Some(false) => eprintln!(
                "OCN_DISCOVERY_SKIPPED node_id={} reason=fingerprint-mismatch",
                heartbeat.node_id
            ),
            None => eprintln!(
                "OCN_DISCOVERY_SKIPPED node_id={} reason=unpaired",
                heartbeat.node_id
            ),
        }
    }

    let mut ranked: Vec<PeerCandidate> = candidates.into_values().collect();
    ranked.sort_by(|left, right| {
        peer_score(&right.resources)
            .cmp(&peer_score(&left.resources))
            .then_with(|| left.node_id.cmp(&right.node_id))
    });
    Ok(ranked)
}

/// Prefer the advertised listen address unless it is unspecified; then use the datagram
/// source IP with the advertised port.
fn peer_address(heartbeat: &FabricHeartbeat, from: SocketAddr) -> SocketAddr {
    match heartbeat.listen_addr.parse::<SocketAddr>() {
        Ok(addr) if !addr.ip().is_unspecified() => addr,
        _ => SocketAddr::new(from.ip(), heartbeat.listen_port),
    }
}

async fn run_client(args: ClientArgs) -> anyhow::Result<()> {
    let token = resolve_token(&args.token_env, args.token.as_deref())?;
    let identity_dir = args
        .identity_dir
        .clone()
        .unwrap_or_else(default_identity_dir);
    let identity = NodeIdentity::load_or_generate(&args.node_id, &identity_dir)
        .context("load or generate client identity")?;
    let pairing_file = identity_dir.join("peers.json");
    init_pairing_store(&pairing_file).context("load pairing store")?;

    let candidates = resolve_candidates(&args, &identity_dir, &args.node_id, &identity.fingerprint).await?;
    for candidate in &candidates {
        validate_fingerprint(&candidate.fingerprint)?;
    }

    // Out-of-band trust anchor: only these exact (node_id, certificate fingerprint) pairs
    // are accepted for the servers. B-2 rejects anything else.
    {
        let mut store = get_pairing_store()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for candidate in &candidates {
            store.add(&candidate.node_id, &candidate.fingerprint);
        }
    }
    save_pairing_store(&pairing_file).context("save pairing store")?;

    let mut established: Option<(PeerCandidate, Box<dyn ocn_core::ConnectionHandle>, f64)> = None;
    for candidate in &candidates {
        let transport = QuicTransport::new(
            identity.clone(),
            Some(candidate.fingerprint.clone()),
            token.clone(),
            args.name.clone(),
            platform_id(),
            0,
            vec![],
        );
        let connect_start = Instant::now();
        match tokio::time::timeout(
            Duration::from_secs(args.connect_timeout_secs.max(1)),
            transport.connect(&candidate.addr.to_string()),
        )
        .await
        {
            Ok(Ok(handle)) => {
                established = Some((candidate.clone(), handle, elapsed_ms(connect_start)));
                break;
            }
            Ok(Err(error)) => eprintln!(
                "OCN_PEER_CONNECT_FAILED node_id={} error={error}",
                candidate.node_id
            ),
            Err(_) => eprintln!("OCN_PEER_CONNECT_TIMEOUT node_id={}", candidate.node_id),
        }
    }

    let Some((selected, handle, connect_ms)) = established else {
        anyhow::bail!(
            "all {} discovered compute nodes failed to authenticate",
            candidates.len()
        );
    };
    let connection = handle
        .as_quic()
        .ok_or_else(|| anyhow::anyhow!("transport did not return a QUIC connection"))?;
    let server = selected.addr.to_string();
    let server_node_id = selected.node_id.clone();

    println!("OCN_PEER_SELECTED node_id={} server={}", server_node_id, server);
    println!(
        "OCN_CLIENT_CONNECTED server={} server_node_id={} client_node_id={} connect_ms={:.3}",
        server, server_node_id, args.node_id, connect_ms
    );

    let run_id = format!(
        "{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
    );

    // One untimed warm-up task absorbs first-task cold-start effects (thread pool,
    // firewall/AV inspection, QUIC stream setup) so scenario numbers are comparable.
    // Its latency is still recorded separately in the report.
    let (warmup_ms, warmup_passed) = run_warmup(connection, &run_id).await;
    println!(
        "OCN_CLIENT_WARMUP latency_ms={:.3} passed={}",
        warmup_ms, warmup_passed
    );
    if !warmup_passed {
        anyhow::bail!("warm-up task failed; refusing to report benchmark numbers");
    }

    let scenarios: Vec<Scenario> = if args.scenario == Scenario::All {
        vec![
            Scenario::Small,
            Scenario::Payload256k,
            Scenario::Payload1m,
            Scenario::Concurrent,
            Scenario::Duplicate,
            Scenario::Invalid,
            Scenario::Timeout,
        ]
    } else {
        vec![args.scenario]
    };

    let mut recorder = Recorder::default();
    let total_start = Instant::now();

    for scenario in scenarios {
        let scenario_start = Instant::now();
        match scenario {
            Scenario::All => unreachable!("all is expanded before dispatch"),
            Scenario::Small => {
                run_payload_case(
                    connection,
                    scenario,
                    format!("{run_id}-small"),
                    b"OCN MS-Real-Device BatchHash: small UTF-8 text payload.".to_vec(),
                    &mut recorder,
                )
                .await;
            }
            Scenario::Payload256k => {
                run_payload_case(
                    connection,
                    scenario,
                    format!("{run_id}-256k"),
                    patterned_payload(256 * 1024, 0x256),
                    &mut recorder,
                )
                .await;
            }
            Scenario::Payload1m => {
                run_payload_case(
                    connection,
                    scenario,
                    format!("{run_id}-1m"),
                    patterned_payload(1024 * 1024, 0x1_000_000),
                    &mut recorder,
                )
                .await;
            }
            Scenario::Concurrent => {
                run_concurrent(connection, &run_id, &mut recorder).await;
            }
            Scenario::Duplicate => {
                run_duplicate(connection, &run_id, &mut recorder).await;
            }
            Scenario::Invalid => {
                run_invalid(connection, &run_id, &mut recorder).await;
            }
            Scenario::Timeout => {
                run_timeout(connection, &run_id, &mut recorder).await;
            }
        }
        let summary = recorder.summarize(scenario.name(), scenario_start.elapsed());
        println!(
            "SCENARIO {} tasks={} passed={} failed={} bytes={} wall_ms={:.3} min_ms={:.3} avg_ms={:.3} max_ms={:.3} throughput_mib_s={:.2}",
            summary.name,
            summary.tasks,
            summary.passed,
            summary.failed,
            summary.bytes,
            summary.wall_ms,
            summary.min_latency_ms,
            summary.avg_latency_ms,
            summary.max_latency_ms,
            summary.throughput_mib_s
        );
    }

    let total_wall_ms = elapsed_ms(total_start);
    let total_bytes: usize = recorder.tasks.iter().map(|record| record.bytes).sum();
    let failed = recorder.tasks.iter().filter(|record| !record.passed).count();
    let overall_mib_s = if total_wall_ms > 0.0 {
        mib_per_sec(total_bytes, total_wall_ms)
    } else {
        0.0
    };

    let report = Report {
        label: args.label.clone(),
        host: std::env::var("COMPUTERNAME").unwrap_or_else(|_| "unknown".to_string()),
        server: server.clone(),
        server_node_id: server_node_id.clone(),
        client_node_id: args.node_id.clone(),
        connect_ms,
        warmup_ms,
        warmup_passed,
        run_id: run_id.clone(),
        started_unix_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
        total_tasks: recorder.tasks.len(),
        passed_tasks: recorder.tasks.len() - failed,
        failed_tasks: failed,
        total_bytes,
        total_wall_ms,
        overall_mib_s,
        scenarios: recorder.summaries.clone(),
        tasks: recorder.tasks.clone(),
        failures: recorder.failures.clone(),
    };

    if args.label == "unlabeled" {
        println!("OCN_CLIENT_WARNING label=unlabeled; pass --label to identify the evidence type");
    }

    println!(
        "CLIENT_SUMMARY label={} tasks={} passed={} failed={} bytes={} wall_ms={:.3} overall_mib_s={:.2} connect_ms={:.3} warmup_ms={:.3}",
        report.label,
        report.total_tasks,
        report.passed_tasks,
        report.failed_tasks,
        report.total_bytes,
        report.total_wall_ms,
        report.overall_mib_s,
        report.connect_ms,
        report.warmup_ms
    );

    for failure in &recorder.failures {
        println!("FAILURE {}", sanitize(failure));
    }

    if let Some(path) = &args.report {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).ok();
            }
        }
        let json = serde_json::to_vec_pretty(&report)?;
        std::fs::write(path, json)
            .with_context(|| format!("write report to {}", path.display()))?;
        println!("REPORT_WRITTEN path={}", path.display());
    }

    if failed > 0 {
        std::process::exit(2);
    }
    Ok(())
}

async fn run_warmup(connection: &QuicConnection, run_id: &str) -> (f64, bool) {
    let payload = b"OCN warm-up task".to_vec();
    let request = TaskRequestFrame::new(
        format!("{run_id}-warmup"),
        payload.clone(),
        TASK_TIMEOUT_MS,
    );
    let expected_hash = sha256(&payload);
    let start = Instant::now();
    match TaskClient::new(connection).execute(&request).await {
        Ok(result) => (
            elapsed_ms(start),
            result.success && result.result == payload && result.result_hash == expected_hash,
        ),
        Err(_) => (elapsed_ms(start), false),
    }
}

async fn run_payload_case(
    connection: &QuicConnection,
    scenario: Scenario,
    task_id: String,
    payload: Vec<u8>,
    recorder: &mut Recorder,
) {
    let client = TaskClient::new(connection);
    let request = TaskRequestFrame::new(task_id.clone(), payload.clone(), TASK_TIMEOUT_MS);
    let expected_hash = sha256(&payload);

    let start = Instant::now();
    let outcome = client.execute(&request).await;
    let latency_ms = elapsed_ms(start);

    match outcome {
        Ok(result) => {
            let hash_matches = result.result_hash == expected_hash;
            let result_matches = result.result == payload;
            let passed = result.success && hash_matches && result_matches;
            recorder.record(TaskRecord {
                scenario: scenario.name().to_string(),
                task_id,
                bytes: payload.len(),
                passed,
                server_success: Some(result.success),
                duplicate: result.duplicate,
                latency_ms,
                server_execution_ms: result.execution_time_ms,
                throughput_mib_s: mib_per_sec(payload.len(), latency_ms),
                error_code: result.error_code,
                error: if passed {
                    None
                } else if !result.success {
                    result.error_msg
                } else if !hash_matches {
                    Some("client re-computed SHA-256 does not match result_hash".to_string())
                } else {
                    Some("result bytes do not match the submitted payload".to_string())
                },
            });
        }
        Err(error) => {
            recorder.record(TaskRecord {
                scenario: scenario.name().to_string(),
                task_id,
                bytes: payload.len(),
                passed: false,
                server_success: None,
                duplicate: false,
                latency_ms,
                server_execution_ms: 0,
                throughput_mib_s: mib_per_sec(payload.len(), latency_ms),
                error_code: None,
                error: Some(error.to_string()),
            });
        }
    }
}

async fn run_concurrent(connection: &QuicConnection, run_id: &str, recorder: &mut Recorder) {
    let mut handles = Vec::new();
    for index in 0..8u8 {
        let payload = patterned_payload(256 * 1024, 0xC0_0000 + index as u64);
        let request = TaskRequestFrame::new(
            format!("{run_id}-concurrent-{index}"),
            payload.clone(),
            30_000,
        );
        let owned = owned_connection(connection);
        handles.push(tokio::spawn(async move {
            let expected_hash = sha256(&payload);
            let start = Instant::now();
            let outcome = TaskClient::new(&owned).execute(&request).await;
            (payload, expected_hash, elapsed_ms(start), outcome)
        }));
    }

    for handle in handles {
        match handle.await {
            Ok((payload, expected_hash, latency_ms, Ok(result))) => {
                let passed = result.success
                    && result.result == payload
                    && result.result_hash == expected_hash;
                recorder.record(TaskRecord {
                    scenario: "concurrent".to_string(),
                    task_id: result.task_id,
                    bytes: payload.len(),
                    passed,
                    server_success: Some(result.success),
                    duplicate: result.duplicate,
                    latency_ms,
                    server_execution_ms: result.execution_time_ms,
                    throughput_mib_s: mib_per_sec(payload.len(), latency_ms),
                    error_code: result.error_code,
                    error: if passed {
                        None
                    } else {
                        Some(result.error_msg.unwrap_or_else(|| "result verification failed".to_string()))
                    },
                });
            }
            Ok((payload, _expected_hash, latency_ms, Err(error))) => {
                recorder.record(TaskRecord {
                    scenario: "concurrent".to_string(),
                    task_id: "concurrent-task".to_string(),
                    bytes: payload.len(),
                    passed: false,
                    server_success: None,
                    duplicate: false,
                    latency_ms,
                    server_execution_ms: 0,
                    throughput_mib_s: mib_per_sec(payload.len(), latency_ms),
                    error_code: None,
                    error: Some(error.to_string()),
                });
            }
            Err(join_error) => {
                recorder.record(TaskRecord {
                    scenario: "concurrent".to_string(),
                    task_id: "concurrent-task".to_string(),
                    bytes: 0,
                    passed: false,
                    server_success: None,
                    duplicate: false,
                    latency_ms: 0.0,
                    server_execution_ms: 0,
                    throughput_mib_s: 0.0,
                    error_code: None,
                    error: Some(format!("concurrent task join failed: {join_error}")),
                });
            }
        }
    }
}

async fn run_duplicate(connection: &QuicConnection, run_id: &str, recorder: &mut Recorder) {
    let client = TaskClient::new(connection);
    let payload = b"OCN duplicate task payload".to_vec();
    let task_id = format!("{run_id}-duplicate");
    let request = TaskRequestFrame::new(task_id.clone(), payload.clone(), TASK_TIMEOUT_MS);
    let expected_hash = sha256(&payload);

    let start = Instant::now();
    let first = client.execute(&request).await;
    let first_latency = elapsed_ms(start);

    let start = Instant::now();
    let second = client.execute(&request).await;
    let second_latency = elapsed_ms(start);

    let (first_passed, first_duplicate, first_code, first_error) = match &first {
        Ok(result) => (
            result.success && result.result_hash == expected_hash && !result.duplicate,
            result.duplicate,
            result.error_code,
            result.error_msg.clone(),
        ),
        Err(error) => (false, false, None, Some(error.to_string())),
    };
    recorder.record(TaskRecord {
        scenario: "duplicate".to_string(),
        task_id: format!("{task_id}#first"),
        bytes: payload.len(),
        passed: first_passed,
        server_success: first.as_ref().ok().map(|result| result.success),
        duplicate: first_duplicate,
        latency_ms: first_latency,
        server_execution_ms: first
            .as_ref()
            .map(|result| result.execution_time_ms)
            .unwrap_or(0),
        throughput_mib_s: mib_per_sec(payload.len(), first_latency),
        error_code: first_code,
        error: if first_passed {
            None
        } else {
            first_error.or_else(|| Some("first execution was not a fresh success".to_string()))
        },
    });

    let second_passed = match (&first, &second) {
        (Ok(first), Ok(second)) => {
            second.success
                && second.duplicate
                && second.result_hash == expected_hash
                && second.result_hash == first.result_hash
        }
        _ => false,
    };
    recorder.record(TaskRecord {
        scenario: "duplicate".to_string(),
        task_id: format!("{task_id}#second"),
        bytes: payload.len(),
        passed: second_passed,
        server_success: second.as_ref().ok().map(|result| result.success),
        duplicate: second.as_ref().ok().map(|result| result.duplicate).unwrap_or(false),
        latency_ms: second_latency,
        server_execution_ms: second
            .as_ref()
            .map(|result| result.execution_time_ms)
            .unwrap_or(0),
        throughput_mib_s: mib_per_sec(payload.len(), second_latency),
        error_code: second.as_ref().ok().and_then(|result| result.error_code),
        error: if second_passed {
            None
        } else {
            second
                .as_ref()
                .err()
                .map(|error| error.to_string())
                .or_else(|| Some("second execution was not a deduplicated replay".to_string()))
        },
    });
}

async fn run_invalid(connection: &QuicConnection, run_id: &str, recorder: &mut Recorder) {
    let client = TaskClient::new(connection);
    let mut request = TaskRequestFrame::new(
        format!("{run_id}-invalid"),
        b"invalid input hash payload".to_vec(),
        10_000,
    );
    request.input_hash = [0u8; 32];

    let start = Instant::now();
    let outcome = client.execute(&request).await;
    let latency_ms = elapsed_ms(start);

    let (passed, success, code, message) = match outcome {
        Ok(result) => (
            !result.success && result.error_code == Some(error_code::INVALID_TASK),
            Some(result.success),
            result.error_code,
            result.error_msg,
        ),
        Err(error) => (false, None, None, Some(error.to_string())),
    };

    recorder.record(TaskRecord {
        scenario: "invalid".to_string(),
        task_id: request.task_id.clone(),
        bytes: request.payload.len(),
        passed,
        server_success: success,
        duplicate: false,
        latency_ms,
        server_execution_ms: 0,
        throughput_mib_s: mib_per_sec(request.payload.len(), latency_ms),
        error_code: code,
        error: if passed {
            None
        } else {
            message.or_else(|| Some("expected INVALID_TASK rejection".to_string()))
        },
    });
}

async fn run_timeout(connection: &QuicConnection, run_id: &str, recorder: &mut Recorder) {
    // Deterministic timeout probe: open a task stream and send an incomplete frame
    // (length prefix announces 1024 bytes, only 7 are written). The server waits for
    // the rest of the body, so a bounded read cannot complete and must time out.
    let announced_len = 1024usize;
    let partial_body = b"partial";
    let start = Instant::now();
    let outcome: anyhow::Result<()> = async {
        let (mut send, mut recv) = connection.connection.open_bi().await?;
        send.write_all(&(announced_len as u32).to_be_bytes()).await?;
        send.write_all(partial_body).await?;
        let _: TaskResultFrame = read_task_frame(&mut recv, Duration::from_millis(300)).await?;
        Ok(())
    }
    .await;
    let latency_ms = elapsed_ms(start);

    // Dropping the incomplete stream halves implicitly resets them.
    let (passed, error) = match outcome {
        Err(error) if error.to_string().contains("timed out") => (true, None),
        Err(error) => (false, Some(format!("unexpected timeout error: {error}"))),
        Ok(()) => (
            false,
            Some("expected a bounded read timeout but a result arrived".to_string()),
        ),
    };

    recorder.record(TaskRecord {
        scenario: "timeout".to_string(),
        task_id: format!("{run_id}-timeout"),
        bytes: 4 + partial_body.len(),
        passed,
        server_success: None,
        duplicate: false,
        latency_ms,
        server_execution_ms: 0,
        throughput_mib_s: 0.0,
        error_code: None,
        error,
    });

    // The timed-out stream must not poison the connection: a follow-up task must succeed.
    let recovery_payload = b"timeout recovery payload".to_vec();
    run_payload_case(
        connection,
        Scenario::Timeout,
        format!("{run_id}-timeout-recovery"),
        recovery_payload,
        recorder,
    )
    .await;
}

#[derive(Clone, Debug, Serialize)]
struct TaskRecord {
    scenario: String,
    task_id: String,
    bytes: usize,
    passed: bool,
    server_success: Option<bool>,
    duplicate: bool,
    latency_ms: f64,
    server_execution_ms: u64,
    throughput_mib_s: f64,
    error_code: Option<u32>,
    error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
struct ScenarioSummary {
    name: String,
    tasks: usize,
    passed: usize,
    failed: usize,
    bytes: usize,
    wall_ms: f64,
    min_latency_ms: f64,
    avg_latency_ms: f64,
    max_latency_ms: f64,
    throughput_mib_s: f64,
}

#[derive(Serialize)]
struct Report {
    label: String,
    host: String,
    server: String,
    server_node_id: String,
    client_node_id: String,
    connect_ms: f64,
    warmup_ms: f64,
    warmup_passed: bool,
    run_id: String,
    started_unix_ms: u128,
    total_tasks: usize,
    passed_tasks: usize,
    failed_tasks: usize,
    total_bytes: usize,
    total_wall_ms: f64,
    overall_mib_s: f64,
    scenarios: Vec<ScenarioSummary>,
    tasks: Vec<TaskRecord>,
    failures: Vec<String>,
}

#[derive(Default)]
struct Recorder {
    tasks: Vec<TaskRecord>,
    summaries: Vec<ScenarioSummary>,
    failures: Vec<String>,
}

impl Recorder {
    fn record(&mut self, record: TaskRecord) {
        println!(
            "TASK scenario={} task_id={} bytes={} passed={} server_success={} duplicate={} latency_ms={:.3} server_execution_ms={} throughput_mib_s={:.2} error_code={} error={}",
            record.scenario,
            record.task_id,
            record.bytes,
            record.passed,
            record
                .server_success
                .map(|value| value.to_string())
                .unwrap_or_else(|| "none".to_string()),
            record.duplicate,
            record.latency_ms,
            record.server_execution_ms,
            record.throughput_mib_s,
            record
                .error_code
                .map(|value| value.to_string())
                .unwrap_or_else(|| "none".to_string()),
            sanitize(record.error.as_deref().unwrap_or(""))
        );
        if !record.passed {
            self.failures.push(format!(
                "{} [{}]: {}",
                record.task_id,
                record.scenario,
                record.error.clone().unwrap_or_else(|| "unknown failure".to_string())
            ));
        }
        self.tasks.push(record);
    }

    fn summarize(&mut self, name: &str, wall: Duration) -> ScenarioSummary {
        let records: Vec<&TaskRecord> = self
            .tasks
            .iter()
            .filter(|record| record.scenario == name)
            .collect();
        let tasks = records.len();
        let passed = records.iter().filter(|record| record.passed).count();
        let failed = tasks - passed;
        let bytes: usize = records.iter().map(|record| record.bytes).sum();
        let wall_ms = wall.as_secs_f64() * 1000.0;
        let mut latencies: Vec<f64> = records.iter().map(|record| record.latency_ms).collect();
        latencies.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

        let min_latency_ms = latencies.first().copied().unwrap_or(0.0);
        let max_latency_ms = latencies.last().copied().unwrap_or(0.0);
        let avg_latency_ms = if latencies.is_empty() {
            0.0
        } else {
            latencies.iter().sum::<f64>() / latencies.len() as f64
        };
        let throughput_mib_s = if wall_ms > 0.0 {
            mib_per_sec(bytes, wall_ms)
        } else {
            0.0
        };

        let summary = ScenarioSummary {
            name: name.to_string(),
            tasks,
            passed,
            failed,
            bytes,
            wall_ms,
            min_latency_ms,
            avg_latency_ms,
            max_latency_ms,
            throughput_mib_s,
        };
        self.summaries.push(summary.clone());
        summary
    }
}

fn run_enqueue(args: EnqueueArgs) -> anyhow::Result<()> {
    let payload = match (&args.payload, &args.payload_file) {
        (Some(text), None) => text.clone().into_bytes(),
        (None, Some(path)) => std::fs::read(path)
            .with_context(|| format!("read payload file {}", path.display()))?,
        _ => anyhow::bail!("provide exactly one of --payload or --payload-file"),
    };

    let mut queue = TaskQueue::load(&args.queue).context("load task queue")?;
    let task = QueuedTask::new(
        args.task_id.clone(),
        payload,
        args.workload_kind,
        args.priority,
        args.timeout_ms,
        now_ms(),
    )
    .with_depends_on(args.depends_on.clone());
    if !queue.enqueue(task) {
        anyhow::bail!("duplicate task id '{}'", args.task_id);
    }
    queue.save(&args.queue).context("save task queue")?;
    println!(
        "OCN_QUEUE_ENQUEUED task_id={} priority={} pending={}",
        args.task_id,
        args.priority,
        queue.pending_count()
    );
    Ok(())
}

async fn run_drain(args: DrainArgs) -> anyhow::Result<()> {
    let token = resolve_token(&args.token_env, args.token.as_deref())?;
    let identity_dir = args
        .identity_dir
        .clone()
        .unwrap_or_else(default_identity_dir);
    let identity = NodeIdentity::load_or_generate(&args.node_id, &identity_dir)
        .context("load or generate queue worker identity")?;
    let pairing_file = identity_dir.join("peers.json");
    init_pairing_store(&pairing_file).context("load pairing store")?;

    let candidates = std::sync::Arc::new(rank_candidates_with_history(
        discover_paired_peers(
            Duration::from_secs(args.discover_timeout_secs.max(1)),
            &args.node_id,
            &identity.fingerprint,
            args.fabric_port,
        )
        .await?,
        &identity_dir,
    ));
    if candidates.is_empty() {
        anyhow::bail!("no paired compute node advertised within the discovery timeout");
    }

    let queue = std::sync::Arc::new(tokio::sync::Mutex::new(
        TaskQueue::load(&args.queue).context("load task queue")?,
    ));

    let workers = args.workers.max(1);
    let mut handles = Vec::with_capacity(workers);
    for index in 0..workers {
        let worker_args = args.clone();
        let worker_identity = identity.clone();
        let worker_token = token.clone();
        let worker_queue = queue.clone();
        let worker_candidates = candidates.clone();
        handles.push(tokio::spawn(async move {
            drain_worker(
                index,
                worker_args,
                worker_identity,
                worker_token,
                worker_queue,
                worker_candidates,
            )
            .await
        }));
    }

    let mut completed = 0u32;
    let mut failed_attempts = 0u32;
    for handle in handles {
        let (worker_completed, worker_failed) = handle.await.context("queue worker panicked")??;
        completed += worker_completed;
        failed_attempts += worker_failed;
    }

    let queue = queue.lock().await;
    println!(
        "OCN_QUEUE_DRAINED completed={} failed_attempts={} pending={}",
        completed,
        failed_attempts,
        queue.pending_count()
    );
    Ok(())
}

async fn drain_worker(
    worker: usize,
    args: DrainArgs,
    identity: NodeIdentity,
    token: String,
    queue: std::sync::Arc<tokio::sync::Mutex<TaskQueue>>,
    candidates: std::sync::Arc<Vec<PeerCandidate>>,
) -> anyhow::Result<(u32, u32)> {
    let mut completed = 0u32;
    let mut failed_attempts = 0u32;

    loop {
        let (task, generation) = {
            let mut guard = queue.lock().await;
            let now = now_ms();
            let Some(task) = guard.next_ready(now).cloned() else {
                break;
            };
            let Some(generation) = guard.lease(
                &task.task_id,
                now.saturating_add(args.lease_secs.saturating_mul(1000)),
            ) else {
                break;
            };
            guard.save(&args.queue).context("save task queue")?;
            (task, generation)
        };

        println!(
            "OCN_QUEUE_LEASED worker={} task_id={} priority={} attempts={}",
            worker, task.task_id, task.priority, task.attempts
        );

        let request = TaskRequestFrame::new_with_kind(
            task.task_id.clone(),
            task.payload.clone(),
            task.timeout_ms,
            task.workload_kind,
        );

        let mut succeeded = false;
        for candidate in candidates.iter() {
            let transport = QuicTransport::new(
                identity.clone(),
                Some(candidate.fingerprint.clone()),
                token.clone(),
                args.name.clone(),
                platform_id(),
                0,
                vec![],
            );
            let connect = tokio::time::timeout(
                Duration::from_secs(args.connect_timeout_secs.max(1)),
                transport.connect(&candidate.addr.to_string()),
            )
            .await;
            let Ok(Ok(handle)) = connect else {
                eprintln!("OCN_QUEUE_NODE_FAILED node_id={}", candidate.node_id);
                continue;
            };
            let Some(connection) = handle.as_quic() else {
                continue;
            };
            match TaskClient::new(connection).execute(&request).await {
                Ok(result) if result.success => {
                    if task.workload_kind == 16 {
                        if let Err(error) = npc_ai::verify(&task.payload, &result.result) {
                            eprintln!(
                                "OCN_QUEUE_VERIFICATION_FAILED task_id={} node_id={} error={error}",
                                task.task_id, candidate.node_id
                            );
                            continue;
                        }
                    }
                    println!(
                        "OCN_QUEUE_COMPLETED worker={} task_id={} node_id={} execution_ms={}",
                        worker, task.task_id, candidate.node_id, result.execution_time_ms
                    );
                    succeeded = true;
                    break;
                }
                Ok(result) => eprintln!(
                    "OCN_QUEUE_TASK_REJECTED task_id={} error_code={:?} error={}",
                    task.task_id,
                    result.error_code,
                    result.error_msg.unwrap_or_default()
                ),
                Err(error) => eprintln!(
                    "OCN_QUEUE_TASK_FAILED task_id={} node_id={} error={error}",
                    task.task_id, candidate.node_id
                ),
            }
        }

        let mut guard = queue.lock().await;
        if succeeded {
            if guard.complete_with_generation(&task.task_id, generation) {
                completed += 1;
            } else {
                eprintln!(
                    "OCN_QUEUE_FENCED task_id={} generation={} (stale lease ignored)",
                    task.task_id, generation
                );
            }
        } else {
            match guard.fail_with_generation(&task.task_id, generation, now_ms()) {
                Some(state) => {
                    failed_attempts += 1;
                    println!(
                        "OCN_QUEUE_RETRY worker={} task_id={} state={:?} attempts={}",
                        worker,
                        task.task_id,
                        state,
                        guard
                            .get(&task.task_id)
                            .map(|entry| entry.attempts)
                            .unwrap_or(0)
                    );
                }
                None => eprintln!(
                    "OCN_QUEUE_FENCED task_id={} generation={} (stale failure ignored)",
                    task.task_id, generation
                ),
            }
        }
        guard.save(&args.queue).context("save task queue")?;
    }

    Ok((completed, failed_attempts))
}
async fn run_coordinator(args: CoordinatorArgs) -> anyhow::Result<()> {
    let token = resolve_token(&args.token_env, args.token.as_deref())?;
    let identity_dir = args
        .identity_dir
        .clone()
        .unwrap_or_else(default_identity_dir);
    let identity = NodeIdentity::load_or_generate(&args.node_id, &identity_dir)
        .context("load or generate coordinator identity")?;
    let pairing_file = identity_dir.join("peers.json");
    init_pairing_store(&pairing_file).context("load pairing store")?;

    let queue_state = std::sync::Arc::new(tokio::sync::Mutex::new(
        TaskQueue::load(&args.queue).context("load task queue")?,
    ));

    if let Some(bind) = &args.api_bind {
        let bind: SocketAddr = bind
            .parse()
            .with_context(|| format!("invalid --api-bind address '{bind}'"))?;
        let listener = tokio::net::TcpListener::bind(bind)
            .await
            .with_context(|| format!("bind coordinator API on {bind}"))?;
        println!("OCN_COORDINATOR_API bind={}", bind);
        let api_queue = queue_state.clone();
        let api_path = args.queue.clone();
        let api_registry = identity_dir.join("coordinator_nodes.json");
        let api_token = args.api_token.clone();
        tokio::spawn(async move {
            if let Err(error) =
                serve_api(listener, api_queue, api_path, api_registry, api_token).await
            {
                eprintln!("OCN_COORDINATOR_API_ERROR {error:#}");
            }
        });
    }

    println!(
        "OCN_COORDINATOR_READY queue={} node_id={} interval_secs={}",
        args.queue.display(),
        args.node_id,
        args.interval_secs.max(1)
    );

    let mut ticker = tokio::time::interval(Duration::from_secs(args.interval_secs.max(1)));
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!("OCN_COORDINATOR_STOPPING");
                break;
            }
            _ = ticker.tick() => {
                let candidates = discover_paired_peers(
                    Duration::from_secs(args.discover_timeout_secs.max(1)),
                    &args.node_id,
                    &identity.fingerprint,
                    args.fabric_port,
                )
                .await?;
                if candidates.is_empty() {
                    eprintln!("OCN_COORDINATOR_NO_NODES");
                    continue;
                }

                let ranked = std::sync::Arc::new(rank_candidates_with_history(
                    candidates,
                    &identity_dir,
                ));

                let api_nodes: Vec<serde_json::Value> = ranked
                    .iter()
                    .map(|candidate| {
                        serde_json::json!({
                            "node_id": candidate.node_id,
                            "status": "Online",
                            "gpu": candidate.resources.gpu_name,
                        })
                    })
                    .collect();
                let _ = std::fs::write(
                    identity_dir.join("coordinator_nodes.json"),
                    serde_json::to_vec(&api_nodes).unwrap_or_default(),
                );
                let queue = queue_state.clone();

                let mut handles = Vec::new();
                for index in 0..args.workers.max(1) {
                    handles.push(tokio::spawn(drain_worker(
                        index,
                        args.as_drain_args(),
                        identity.clone(),
                        token.clone(),
                        queue.clone(),
                        ranked.clone(),
                    )));
                }

                let mut completed = 0u32;
                let mut failed_attempts = 0u32;
                for handle in handles {
                    let (worker_completed, worker_failed) =
                        handle.await.context("coordinator worker panicked")??;
                    completed += worker_completed;
                    failed_attempts += worker_failed;
                }

                let queue = queue.lock().await;
                println!(
                    "OCN_COORDINATOR_CYCLE completed={} failed_attempts={} pending={}",
                    completed,
                    failed_attempts,
                    queue.pending_count()
                );
            }
        }
    }

    Ok(())
}

#[derive(serde::Deserialize)]
struct ApiTaskRequest {
    task_id: String,
    payload: String,
    #[serde(default = "default_workload_kind")]
    workload_kind: u16,
    #[serde(default)]
    priority: u8,
    #[serde(default = "default_task_timeout_ms")]
    timeout_ms: u64,
    #[serde(default)]
    depends_on: Vec<String>,
}

fn default_workload_kind() -> u16 {
    1
}

fn default_task_timeout_ms() -> u64 {
    30_000
}

async fn serve_api(
    listener: tokio::net::TcpListener,
    queue: std::sync::Arc<tokio::sync::Mutex<TaskQueue>>,
    path: PathBuf,
    registry_path: PathBuf,
    token: Option<String>,
) -> anyhow::Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let queue = queue.clone();
        let path = path.clone();
        let registry = registry_path.clone();
        let token = token.clone();
        tokio::spawn(async move {
            if let Err(error) = handle_api(stream, queue, path, registry, token).await {
                eprintln!("OCN_COORDINATOR_API_REQUEST_ERROR {error:#}");
            }
        });
    }
}

const DASHBOARD: &str = include_str!("../dashboard.html");

async fn handle_api(
    mut stream: tokio::net::TcpStream,
    queue: std::sync::Arc<tokio::sync::Mutex<TaskQueue>>,
    path: PathBuf,
    registry_path: PathBuf,
    token: Option<String>,
) -> anyhow::Result<()> {
    let (method, target, headers, body) = read_http_request(&mut stream).await?;

    if let Some(expected) = &token {
        let wanted = format!("Bearer {expected}");
        let authorized = headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("authorization") && value == &wanted
        });
        if !authorized {
            return respond(&mut stream, 401, "{\"ok\":false,\"error\":\"unauthorized\"}").await;
        }
    }

    let path_only = target.split('?').next().unwrap_or(&target).to_string();
    match (method.as_str(), path_only.as_str()) {
        ("GET", "/") => respond_html(&mut stream, 200, DASHBOARD).await,
        ("GET", "/nodes") => {
            let text = std::fs::read_to_string(&registry_path).unwrap_or_default();
            let value: serde_json::Value = serde_json::from_str(&text)
                .unwrap_or_else(|_| serde_json::json!({"nodes": {}}));
            let mut nodes = Vec::new();
            if let Some(array) = value.as_array() {
                nodes = array.clone();
            } else if let Some(map) = value.get("nodes").and_then(|nodes| nodes.as_object()) {
                for (node_id, record) in map {
                    let status = record
                        .get("status")
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!("Offline"));
                    let gpu = record
                        .get("resources")
                        .and_then(|resources| resources.get("gpu_name"))
                        .cloned()
                        .unwrap_or(serde_json::Value::Null);
                    nodes.push(serde_json::json!({
                        "node_id": node_id,
                        "status": status,
                        "gpu": gpu,
                    }));
                }
            }
            respond(&mut stream, 200, &serde_json::to_string(&nodes)?).await
        }
        ("GET", "/health") => {
            let queue = queue.lock().await;
            respond(
                &mut stream,
                200,
                &format!("{{\"ok\":true,\"pending\":{}}}", queue.pending_count()),
            )
            .await
        }
        ("GET", "/tasks") => {
            let queue = queue.lock().await;
            respond(&mut stream, 200, &serde_json::to_string(&queue.snapshot())?).await
        }
        ("POST", "/tasks") => {
            let request: ApiTaskRequest = match serde_json::from_slice(&body) {
                Ok(request) => request,
                Err(error) => {
                    return respond(
                        &mut stream,
                        400,
                        &format!(
                            "{{\"ok\":false,\"error\":{}}}",
                            serde_json::to_string(&format!("bad json: {error}"))?
                        ),
                    )
                    .await;
                }
            };
            let mut queue = queue.lock().await;
            let task = QueuedTask::new(
                request.task_id.clone(),
                request.payload.into_bytes(),
                request.workload_kind,
                request.priority,
                request.timeout_ms,
                now_ms(),
            )
            .with_depends_on(request.depends_on);
            if !queue.enqueue(task) {
                drop(queue);
                return respond(
                    &mut stream,
                    409,
                    "{\"ok\":false,\"error\":\"duplicate task id\"}",
                )
                .await;
            }
            queue.save(&path)?;
            respond(
                &mut stream,
                201,
                &format!(
                    "{{\"ok\":true,\"task_id\":{}}}",
                    serde_json::to_string(&request.task_id)?
                ),
            )
            .await
        }
        _ => {
            if let Some(task_id) = path_only.strip_prefix("/tasks/") {
                let queue = queue.lock().await;
                match queue.get(task_id) {
                    Some(task) => {
                        respond(&mut stream, 200, &serde_json::to_string(task)?).await
                    }
                    None => {
                        respond(&mut stream, 404, "{\"ok\":false,\"error\":\"not found\"}").await
                    }
                }
            } else {
                respond(&mut stream, 404, "{\"ok\":false,\"error\":\"not found\"}").await
            }
        }
    }
}

async fn read_http_request(
    stream: &mut tokio::net::TcpStream,
) -> anyhow::Result<(String, String, Vec<(String, String)>, Vec<u8>)> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            anyhow::bail!("connection closed before the request head");
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = find_bytes(&buffer, b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buffer[..position]).to_string();
            let mut body = buffer[position + 4..].to_vec();

            let mut lines = head.lines();
            let request_line = lines.next().unwrap_or_default();
            let mut parts = request_line.split_whitespace();
            let method = parts.next().unwrap_or_default().to_string();
            let target = parts.next().unwrap_or_default().to_string();

            let mut headers = Vec::new();
            let mut content_length = 0usize;
            for line in lines {
                if let Some((name, value)) = line.split_once(':') {
                    let value = value.trim().to_string();
                    if name.eq_ignore_ascii_case("content-length") {
                        content_length = value.parse().unwrap_or(0);
                    }
                    headers.push((name.to_string(), value));
                }
            }

            while body.len() < content_length {
                let read = stream.read(&mut chunk).await?;
                if read == 0 {
                    break;
                }
                body.extend_from_slice(&chunk[..read]);
            }
            body.truncate(content_length);
            return Ok((method, target, headers, body));
        }
        if buffer.len() > 16 * 1024 {
            anyhow::bail!("request head exceeds 16 KiB");
        }
    }
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

async fn respond(
    stream: &mut tokio::net::TcpStream,
    status: u16,
    body: &str,
) -> anyhow::Result<()> {    let reason = match status {
        200 => "OK",
        201 => "Created",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        409 => "Conflict",
        _ => "OK",
    };
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    stream.flush().await?;
    Ok(())
}

async fn respond_html(
    stream: &mut tokio::net::TcpStream,
    status: u16,
    body: &str,
) -> anyhow::Result<()> {
    let head = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    stream.flush().await?;
    Ok(())
}

async fn run_shard(args: ShardArgs) -> anyhow::Result<()> {
    let payload = std::fs::read(&args.payload_file)
        .with_context(|| format!("read payload file {}", args.payload_file.display()))?;
    let parts = npc_ai::split_request(&payload, args.parts).map_err(anyhow::Error::msg)?;
    let token = resolve_token(&args.token_env, args.token.as_deref())?;
    let identity_dir = args
        .identity_dir
        .clone()
        .unwrap_or_else(default_identity_dir);
    let identity = NodeIdentity::load_or_generate(&args.node_id, &identity_dir)
        .context("load or generate shard client identity")?;
    let pairing_file = identity_dir.join("peers.json");
    init_pairing_store(&pairing_file).context("load pairing store")?;

    let candidates = if args.peers.is_empty() {
        rank_candidates_with_history(
            discover_paired_peers(
                Duration::from_secs(args.discover_timeout_secs.max(1)),
                &args.node_id,
                &identity.fingerprint,
                args.fabric_port,
            )
            .await?,
            &identity_dir,
        )
    } else {
        let mut explicit = Vec::with_capacity(args.peers.len());
        {
            let mut store = get_pairing_store()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for peer in &args.peers {
                let mut parts = peer.split('@');
                let (Some(node_id), Some(addr), Some(fingerprint)) =
                    (parts.next(), parts.next(), parts.next())
                else {
                    anyhow::bail!("invalid --peer '{peer}', expected NODE_ID@ADDR@FINGERPRINT");
                };
                validate_fingerprint(fingerprint)?;
                store.add(node_id, fingerprint);
                explicit.push(PeerCandidate {
                    node_id: node_id.to_string(),
                    fingerprint: fingerprint.to_string(),
                    addr: addr
                        .parse::<SocketAddr>()
                        .with_context(|| format!("invalid --peer address '{addr}'"))?,
                    resources: ResourceSnapshot::default(),
                });
            }
        }
        save_pairing_store(&pairing_file).context("save pairing store")?;
        explicit
    };
    if candidates.is_empty() {
        anyhow::bail!("no paired compute node advertised within the discovery timeout");
    }

    let mut results = Vec::with_capacity(parts.len());
    let mut nodes = std::collections::BTreeSet::new();
    let mut verified = 0usize;
    let mut skipped = 0usize;
    let mut checkpoint = match &args.checkpoint {
        Some(path) => TaskCheckpoint::load(path)?,
        None => TaskCheckpoint::default(),
    };

    for (index, part) in parts.iter().enumerate() {
        if let Some(cached) = checkpoint.get(index).map(|cached| cached.to_vec()) {
            npc_ai::verify(part, &cached)
                .map_err(|error| anyhow::anyhow!("cached shard {index}: {error}"))?;
            results.push(cached);
            skipped += 1;
            continue;
        }

        let request_id = format!("shard-{index}-{}", now_ms());
        let mut outcome: Option<(PeerCandidate, Vec<u8>)> = None;
        let mut last_error: Option<anyhow::Error> = None;

        for offset in 0..candidates.len() {
            let candidate = &candidates[(index + offset) % candidates.len()];
            let transport = QuicTransport::new(
                identity.clone(),
                Some(candidate.fingerprint.clone()),
                token.clone(),
                args.name.clone(),
                platform_id(),
                0,
                vec![],
            );
            let attempt: anyhow::Result<Vec<u8>> = async {
                let handle = tokio::time::timeout(
                    Duration::from_secs(args.connect_timeout_secs.max(1)),
                    transport.connect(&candidate.addr.to_string()),
                )
                .await
                .context("timed out connecting to shard node")?
                .with_context(|| format!("connect to shard node {}", candidate.node_id))?;
                let connection = handle
                    .as_quic()
                    .ok_or_else(|| anyhow::anyhow!("transport did not return a QUIC connection"))?;
                let request = TaskRequestFrame::new_with_kind(
                    request_id.clone(),
                    part.clone(),
                    15_000,
                    16,
                );
                let result = TaskClient::new(connection)
                    .execute(&request)
                    .await
                    .with_context(|| format!("execute shard {index} on {}", candidate.node_id))?;
                if !result.success {
                    anyhow::bail!(
                        "shard {index} failed on {}: {:?}",
                        candidate.node_id,
                        result.error_msg
                    );
                }
                npc_ai::verify(part, &result.result)
                    .map_err(|error| anyhow::anyhow!("shard {index}: {error}"))?;
                Ok(result.result)
            }
            .await;

            match attempt {
                Ok(result) => {
                    outcome = Some((candidate.clone(), result));
                    break;
                }
                Err(error) => {
                    println!(
                        "OCN_SHARD_RETRY part={index} node={} error={error:#}",
                        candidate.node_id
                    );
                    last_error = Some(error);
                }
            }
        }

        let Some((candidate, result)) = outcome else {
            return Err(last_error.unwrap_or_else(|| anyhow::anyhow!("no shard candidate")));
        };

        verified += 1;
        nodes.insert(candidate.node_id.clone());
        checkpoint.insert(index, result.clone());
        if let Some(path) = &args.checkpoint {
            checkpoint.save(path)?;
        }
        results.push(result);
    }

    let merged = npc_ai::merge_results(&results).map_err(anyhow::Error::msg)?;
    npc_ai::verify(&payload, &merged)
        .map_err(|error| anyhow::anyhow!("merged result: {error}"))?;

    println!(
        "OCN_SHARD_COMPLETE parts={} nodes={} verified_parts={} skipped_parts={} merged_verified=true",
        parts.len(),
        nodes.len(),
        verified,
        skipped
    );
    println!("OCN_SHARD_RESULT {}", String::from_utf8_lossy(&merged));
    Ok(())
}

async fn run_audit(args: AuditArgs) -> anyhow::Result<()> {
    let payload = std::fs::read(&args.payload_file)
        .with_context(|| format!("read payload file {}", args.payload_file.display()))?;
    npc_ai::execute(&payload).map_err(anyhow::Error::msg)?;

    if args.peers.is_empty() {
        anyhow::bail!("audit needs at least one --peer NODE@ADDR@FINGERPRINT");
    }

    let token = resolve_token(&args.token_env, args.token.as_deref())?;
    let identity_dir = args
        .identity_dir
        .clone()
        .unwrap_or_else(default_identity_dir);
    let identity = NodeIdentity::load_or_generate(&args.node_id, &identity_dir)
        .context("load or generate audit identity")?;
    let pairing_file = identity_dir.join("peers.json");
    init_pairing_store(&pairing_file).context("load pairing store")?;

    let mut candidates = Vec::new();
    {
        let mut store = get_pairing_store()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for peer in &args.peers {
            let mut parts = peer.split('@');
            let (Some(node_id), Some(addr), Some(fingerprint)) =
                (parts.next(), parts.next(), parts.next())
            else {
                anyhow::bail!("invalid --peer '{peer}', expected NODE_ID@ADDR@FINGERPRINT");
            };
            validate_fingerprint(fingerprint)?;
            store.add(node_id, fingerprint);
            candidates.push(PeerCandidate {
                node_id: node_id.to_string(),
                fingerprint: fingerprint.to_string(),
                addr: addr
                    .parse::<SocketAddr>()
                    .with_context(|| format!("invalid --peer address '{addr}'"))?,
                resources: ResourceSnapshot::default(),
            });
        }
    }
    save_pairing_store(&pairing_file).context("save pairing store")?;

    let samples = args.samples.max(1);
    let mut all: Vec<(String, Vec<u8>)> = Vec::new();
    for candidate in &candidates {
        let mut node_results: Vec<Vec<u8>> = Vec::with_capacity(samples);
        for sample in 0..samples {
            let transport = QuicTransport::new(
                identity.clone(),
                Some(candidate.fingerprint.clone()),
                token.clone(),
                args.name.clone(),
                platform_id(),
                0,
                vec![],
            );
            let handle = tokio::time::timeout(
                Duration::from_secs(args.connect_timeout_secs.max(1)),
                transport.connect(&candidate.addr.to_string()),
            )
            .await
            .with_context(|| format!("timed out connecting to {}", candidate.node_id))?
            .with_context(|| format!("connect to {}", candidate.node_id))?;
            let connection = handle
                .as_quic()
                .ok_or_else(|| anyhow::anyhow!("transport did not return a QUIC connection"))?;
            let request = TaskRequestFrame::new_with_kind(
                format!("audit-{}-{}-{sample}", candidate.node_id, now_ms()),
                payload.clone(),
                60_000,
                16,
            );
            let result = TaskClient::new(connection)
                .execute(&request)
                .await
                .with_context(|| format!("audit task on {}", candidate.node_id))?;
            if !result.success {
                anyhow::bail!(
                    "node {} rejected the audit task: {:?}",
                    candidate.node_id,
                    result.error_msg
                );
            }
            node_results.push(result.result);
        }

        let mut distinct = std::collections::BTreeSet::new();
        for result in &node_results {
            distinct.insert(result.clone());
        }
        let verified = node_results
            .iter()
            .filter(|result| npc_ai::verify(&payload, result).is_ok())
            .count();
        println!(
            "OCN_AUDIT_NODE node_id={} samples={} distinct={} verified={}/{}",
            candidate.node_id,
            node_results.len(),
            distinct.len(),
            verified,
            node_results.len()
        );
        for result in node_results {
            all.push((candidate.node_id.clone(), result));
        }
    }

    let mut counts: std::collections::BTreeMap<Vec<u8>, usize> =
        std::collections::BTreeMap::new();
    for (_, result) in &all {
        *counts.entry(result.clone()).or_insert(0) += 1;
    }
    let total = all.len();
    let (majority_bytes, majority_votes) = counts
        .iter()
        .max_by_key(|(_, count)| **count)
        .map(|(result, count)| (result.len(), *count))
        .unwrap_or((0, 0));
    let quorum = majority_votes as f64 / total.max(1) as f64;
    println!(
        "OCN_AUDIT_SUMMARY nodes={} samples_per_node={} total_samples={} distinct={} majority_votes={} quorum={:.2} quorum_met={} consensus={} majority_bytes={}",
        candidates.len(),
        samples,
        total,
        counts.len(),
        majority_votes,
        quorum,
        quorum >= args.quorum,
        if counts.len() == 1 { "equal" } else { "diverged" },
        majority_bytes
    );
    Ok(())
}

async fn run_bench(args: BenchArgs) -> anyhow::Result<()> {
    let token = resolve_token(&args.token_env, args.token.as_deref())?;
    let identity_dir = args
        .identity_dir
        .clone()
        .unwrap_or_else(default_identity_dir);
    let identity = NodeIdentity::load_or_generate(&args.node_id, &identity_dir)
        .context("load or generate bench identity")?;
    let pairing_file = identity_dir.join("peers.json");
    init_pairing_store(&pairing_file).context("load pairing store")?;

    let candidates = if args.peers.is_empty() {
        rank_candidates_with_history(
            discover_paired_peers(
                Duration::from_secs(args.discover_timeout_secs.max(1)),
                &args.node_id,
                &identity.fingerprint,
                args.fabric_port,
            )
            .await?,
            &identity_dir,
        )
    } else {
        let mut explicit = Vec::with_capacity(args.peers.len());
        {
            let mut store = get_pairing_store()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for peer in &args.peers {
                let mut parts = peer.split('@');
                let (Some(node_id), Some(addr), Some(fingerprint)) =
                    (parts.next(), parts.next(), parts.next())
                else {
                    anyhow::bail!("invalid --peer '{peer}', expected NODE_ID@ADDR@FINGERPRINT");
                };
                validate_fingerprint(fingerprint)?;
                store.add(node_id, fingerprint);
                explicit.push(PeerCandidate {
                    node_id: node_id.to_string(),
                    fingerprint: fingerprint.to_string(),
                    addr: addr
                        .parse::<SocketAddr>()
                        .with_context(|| format!("invalid --peer address '{addr}'"))?,
                    resources: ResourceSnapshot::default(),
                });
            }
        }
        save_pairing_store(&pairing_file).context("save pairing store")?;
        explicit
    };
    if candidates.is_empty() {
        anyhow::bail!("no paired compute node advertised within the discovery timeout");
    }

    let iterations = args.iterations.max(1);
    let mut rows = 0usize;
    for candidate in &candidates {
        let transport = QuicTransport::new(
            identity.clone(),
            Some(candidate.fingerprint.clone()),
            token.clone(),
            args.name.clone(),
            platform_id(),
            0,
            vec![],
        );
        let handle = tokio::time::timeout(
            Duration::from_secs(args.connect_timeout_secs.max(1)),
            transport.connect(&candidate.addr.to_string()),
        )
        .await
        .with_context(|| format!("timed out connecting to {}", candidate.node_id))?
        .with_context(|| format!("connect to {}", candidate.node_id))?;
        let connection = handle
            .as_quic()
            .ok_or_else(|| anyhow::anyhow!("transport did not return a QUIC connection"))?;

        for payload_path in &args.payload_files {
            let payload = std::fs::read(payload_path)
                .with_context(|| format!("read payload file {}", payload_path.display()))?;
            npc_ai::execute(&payload).map_err(anyhow::Error::msg)?;

            let mut local = Vec::with_capacity(iterations);
            for _ in 0..iterations {
                let start = Instant::now();
                npc_ai::execute(&payload).map_err(anyhow::Error::msg)?;
                local.push(elapsed_ms(start));
            }

            let run_id = now_ms();
            let mut remote = Vec::with_capacity(iterations);
            for index in 0..iterations {
                let request = TaskRequestFrame::new_with_kind(
                    format!("bench-{run_id}-{index}"),
                    payload.clone(),
                    30_000,
                    16,
                );
                let start = Instant::now();
                let result = TaskClient::new(connection)
                    .execute(&request)
                    .await
                    .with_context(|| format!("bench task on {}", candidate.node_id))?;
                if !result.success {
                    anyhow::bail!("bench task rejected: {:?}", result.error_msg);
                }
                npc_ai::verify(&payload, &result.result).map_err(anyhow::Error::msg)?;
                remote.push(elapsed_ms(start));
            }

            let local_median = median(&mut local);
            let remote_median = median(&mut remote);
            println!(
                "OCN_BENCH_ROW payload_bytes={} iterations={} node_id={} local_ms={:.3} remote_ms={:.3} speedup={:.2}",
                payload.len(),
                iterations,
                candidate.node_id,
                local_median,
                remote_median,
                if remote_median > 0.0 {
                    local_median / remote_median
                } else {
                    0.0
                }
            );
            rows += 1;
        }
    }

    println!(
        "OCN_BENCH_MATRIX rows={} payloads={} nodes={} iterations={}",
        rows,
        args.payload_files.len(),
        candidates.len(),
        iterations
    );
    Ok(())
}

struct QuicNpcPlanner {
    connection: QuicConnection,
}

#[async_trait::async_trait]
impl RemoteNpcPlanner for QuicNpcPlanner {
    async fn plan(&self, payload: &[u8]) -> Result<Vec<u8>, String> {
        let request = TaskRequestFrame::new_with_kind(
            format!("game-{}", now_ms()),
            payload.to_vec(),
            10_000,
            16,
        );
        let result = TaskClient::new(&self.connection)
            .execute(&request)
            .await
            .map_err(|error| error.to_string())?;
        if !result.success {
            return Err(format!("node rejected task: {:?}", result.error_msg));
        }
        Ok(result.result)
    }
}

async fn run_game(args: GameArgs) -> anyhow::Result<()> {
    let payload = std::fs::read(&args.payload_file)
        .with_context(|| format!("read payload file {}", args.payload_file.display()))?;
    npc_ai::execute(&payload).map_err(anyhow::Error::msg)?;

    let sdk = GameSdk::new(Duration::from_millis(args.timeout_ms.max(1)));
    let plan = if args.peers.is_empty() {
        sdk.plan(&payload, None).await
    } else {
        let token = resolve_token(&args.token_env, args.token.as_deref())?;
        let identity_dir = args
            .identity_dir
            .clone()
            .unwrap_or_else(default_identity_dir);
        let identity = NodeIdentity::load_or_generate(&args.node_id, &identity_dir)
            .context("load or generate game identity")?;
        let pairing_file = identity_dir.join("peers.json");
        init_pairing_store(&pairing_file).context("load pairing store")?;

        let peer = &args.peers[0];
        let mut parts = peer.split('@');
        let (Some(node_id), Some(addr), Some(fingerprint)) =
            (parts.next(), parts.next(), parts.next())
        else {
            anyhow::bail!("invalid --peer '{peer}', expected NODE_ID@ADDR@FINGERPRINT");
        };
        validate_fingerprint(fingerprint)?;
        {
            let mut store = get_pairing_store()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            store.add(node_id, fingerprint);
        }
        save_pairing_store(&pairing_file).context("save pairing store")?;

        let transport = QuicTransport::new(
            identity.clone(),
            Some(fingerprint.to_string()),
            token,
            args.name.clone(),
            platform_id(),
            0,
            vec![],
        );
        let remote = tokio::time::timeout(
            sdk.timeout,
            transport.connect(addr),
        )
        .await;
        let remote = match remote {
            Ok(Ok(remote)) => remote,
            Ok(Err(error)) => {
                let plan = sdk.local_only(&payload, &format!("connect failed: {error}"));
                println!(
                    "OCN_GAME_PLAN source={:?} elapsed_ms={} result_bytes={} fallback={}",
                    plan.source,
                    plan.elapsed_ms,
                    plan.result.len(),
                    plan.fallback_reason.as_deref().unwrap_or("-")
                );
                return Ok(());
            }
            Err(_) => {
                let plan = sdk.local_only(&payload, "connect deadline exceeded");
                println!(
                    "OCN_GAME_PLAN source={:?} elapsed_ms={} result_bytes={} fallback={}",
                    plan.source,
                    plan.elapsed_ms,
                    plan.result.len(),
                    plan.fallback_reason.as_deref().unwrap_or("-")
                );
                return Ok(());
            }
        };
        let connection = remote
            .as_quic()
            .ok_or_else(|| anyhow::anyhow!("transport did not return a QUIC connection"))?;
        let planner = QuicNpcPlanner {
            connection: owned_connection(connection),
        };
        sdk.plan(&payload, Some(&planner)).await
    };

    println!(
        "OCN_GAME_PLAN source={:?} elapsed_ms={} result_bytes={} fallback={}",
        plan.source,
        plan.elapsed_ms,
        plan.result.len(),
        plan.fallback_reason.as_deref().unwrap_or("-")
    );
    Ok(())
}

async fn run_relay(args: RelayArgs) -> anyhow::Result<()> {
    let listen: SocketAddr = args
        .listen
        .parse()
        .with_context(|| format!("invalid --listen address '{}'", args.listen))?;
    let target: SocketAddr = args
        .target
        .parse()
        .with_context(|| format!("invalid --target address '{}'", args.target))?;

    let socket = std::sync::Arc::new(
        tokio::net::UdpSocket::bind(listen)
            .await
            .with_context(|| format!("bind relay on {listen}"))?,
    );
    println!("OCN_RELAY_READY listen={listen} target={target}");

    let mut upstreams: std::collections::HashMap<SocketAddr, std::sync::Arc<tokio::net::UdpSocket>> =
        std::collections::HashMap::new();
    let mut buffer = vec![0u8; 65_535];

    loop {
        let (length, client) = match socket.recv_from(&mut buffer).await {
            Ok(value) => value,
            Err(error) => {
                eprintln!("OCN_RELAY_RECV_ERROR {error}");
                continue;
            }
        };
        if length == 0 {
            continue;
        }
        let upstream = if let Some(upstream) = upstreams.get(&client) {
            upstream.clone()
        } else {
            let upstream = match tokio::net::UdpSocket::bind("0.0.0.0:0").await {
                Ok(socket) => std::sync::Arc::new(socket),
                Err(error) => {
                    eprintln!("OCN_RELAY_BIND_ERROR {error}");
                    continue;
                }
            };
            if let Err(error) = upstream.connect(target).await {
                eprintln!("OCN_RELAY_CONNECT_ERROR {error}");
                continue;
            }
            upstreams.insert(client, upstream.clone());

            let reply_socket = socket.clone();
            let reply_upstream = upstream.clone();
            tokio::spawn(async move {
                let mut reply = vec![0u8; 65_535];
                loop {
                    match reply_upstream.recv(&mut reply).await {
                        Ok(size) => {
                            let _ = reply_socket.send_to(&reply[..size], client).await;
                        }
                        Err(_) => break,
                    }
                }
            });
            upstream
        };
        if let Err(error) = upstream.send(&buffer[..length]).await {
            eprintln!("OCN_RELAY_SEND_ERROR {error}");
        }
    }
}

fn median(samples: &mut [f64]) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    samples.sort_by(|left, right| left.partial_cmp(right).unwrap_or(std::cmp::Ordering::Equal));
    samples[samples.len() / 2]
}

fn owned_connection(connection: &QuicConnection) -> QuicConnection {
    QuicConnection {
        connection: connection.connection.clone(),
        state: ConnectionState::Active,
        peer_node_id: connection.peer_node_id.clone(),
    }
}

fn resolve_token(env_name: &str, cli_token: Option<&str>) -> anyhow::Result<String> {
    if let Ok(value) = std::env::var(env_name) {
        let value = value.trim().to_string();
        if !value.is_empty() {
            return Ok(value);
        }
    }
    if let Some(value) = cli_token {
        let value = value.trim().to_string();
        if !value.is_empty() {
            eprintln!(
                "WARNING: --token exposes the pairing token in process arguments; prefer the {} environment variable",
                env_name
            );
            return Ok(value);
        }
    }
    anyhow::bail!(
        "pairing token is missing: set the {} environment variable (preferred) or pass --token",
        env_name
    )
}

fn validate_fingerprint(fingerprint: &str) -> anyhow::Result<()> {
    if fingerprint.len() != 64 || !fingerprint.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        anyhow::bail!(
            "--server-fingerprint must be the 64-character hex SHA-256 fingerprint of the server certificate"
        );
    }
    Ok(())
}

fn default_identity_dir() -> PathBuf {
    std::env::temp_dir().join(DEFAULT_IDENTITY_DIR)
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn patterned_payload(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed | 1;
    let mut payload = Vec::with_capacity(len);
    for _ in 0..len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        payload.push((state & 0xff) as u8);
    }
    payload
}

fn elapsed_ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

fn mib_per_sec(bytes: usize, latency_ms: f64) -> f64 {
    if latency_ms <= 0.0 {
        return 0.0;
    }
    (bytes as f64 / (1024.0 * 1024.0)) / (latency_ms / 1000.0)
}

fn sanitize(value: &str) -> String {
    value.replace(['\r', '\n'], " ")
}
