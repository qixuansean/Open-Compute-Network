# OCN — OpenCompute Network

OCN is a distributed compute prototype. This repository contains the Rust workspace for
the node, core QUIC transport, compute runtime, and the real-device compute CLI.

Canonical project state lives in [PROJECT_STATUS.md](PROJECT_STATUS.md). Do not create
additional status reports; update that file instead.

## Current milestone status

| Item | State |
|---|---|
| B-2 identity authentication | **CLOSED** (implemented, unchanged) |
| B-3 auth error codes / exit codes | **CLOSED** — AuthResult carries a non-zero error code; the CLI exits non-zero on auth failure |
| MS-Compute-Loopback | **COMPLETE** — 7/7 real-QUIC loopback tests pass |
| MS-Resource-Isolation | **COMPLETE** — three admission layers, shared per-node buckets |
| MS-Resource-Admission | **COMPLETE** — host CPU/RAM gate with `RESOURCE_EXHAUSTED (11)` |
| MS-Compute-Fabric | **COMPLETE (LAN)** — heartbeat, registry, offline detection, discovery, EWMA ranking |
| MS-Task-Queue | **PARTIAL** — priority, leases, backoff, DAG, concurrent `drain`; server-side queue missing |
| MS-Distributed-Shards | **IMPLEMENTED (`npc_ai`)** — split, verify, merge |
| MS-Real-Device | **IN PROGRESS** — Windows ↔ Android both directions verified, including simultaneous submissions and restart reconnect; two-Windows acceptance pending |
| MS-Android-Node | **PARTIAL** — arm64 binary verified as both server and client; APK install blocked on the test device |
| Game Compute SDK | **NOT STARTED** — planned; `npc_ai` is a building block, not a game integration |

## Security posture

- TLS certificate pinning is enforced with `--server-fingerprint`; verification is never disabled.
- B-2 identity verification runs before any task stream is accepted. A mismatch between
  `server_node_id` and the pinned certificate fingerprint aborts the connection.
- The pairing token is read from `OCN_PAIRING_TOKEN` by default. It is never logged.
  `--token` exists only as a fallback and prints a warning because command-line arguments
  are visible to other local processes.
- Identity private keys stay in the identity directory (`%TEMP%\ocn_identities` by default
  or `--identity-dir`). Only the public certificate fingerprint is printed.
- Trusted pairing records (node id + certificate fingerprint) persist in
  `<identity-dir>/peers.json`. The pairing token and private keys never enter that file.
- The server binds `127.0.0.1` by default. Binding a LAN address is explicit and intended
  only for a controlled private network. Do not expose the UDP port to the public internet.

## Build

```powershell
cargo build --release -p ocn-node --bin ocn-compute
```

The binary exposes two roles:

```powershell
.\target\release\ocn-compute.exe server --help
.\target\release\ocn-compute.exe client --help
```

## Real-device runbook

Both machines must share the same pairing token and be on the same controlled network.
Use a firewall rule only on the private profile and only for the chosen UDP port.

### Windows B — compute server

```powershell
# Generate a strong token once and enter the same value on both machines.
# Never commit it and never paste it into logs.
$env:OCN_PAIRING_TOKEN = "<strong-random-token>"

.\target\release\ocn-compute.exe server `
  --node-id compute-b-01 `
  --listen 0.0.0.0:9100 `
  --identity-dir "$env:TEMP\ocn_identities"
```

Wait for the startup line and copy the public fingerprint:

```text
OCN_COMPUTE_SERVER_READY node_id=compute-b-01 fingerprint=<64-hex> listen=0.0.0.0:9100
```

The server prints `OCN_CLIENT_AUTHENTICATED` only after a successful B-2 handshake.
Keep the identity directory stable so the fingerprint does not change between runs.

### Windows A — compute client

Copy the server node id and fingerprint out-of-band (not over the same untrusted channel).

```powershell
$env:OCN_PAIRING_TOKEN = "<same-strong-random-token>"

.\target\release\ocn-compute.exe client `
  --server 192.168.68.114:9100 `
  --server-node-id compute-b-01 `
  --server-fingerprint <64-hex-from-B> `
  --node-id compute-a-01 `
  --identity-dir "$env:TEMP\ocn_identities" `
  --label dual-device `
  --report .\artifacts\ms-real-device\dual-device-report.json
```

The client runs all scenarios by default and exits non-zero if any expectation fails.
Use `--scenario small|256k|1m|concurrent|duplicate|invalid|timeout` to run one scenario.

### Firewall (optional, administrator, private profile only)

```powershell
New-NetFirewallRule -DisplayName "OCN Compute QUIC" `
  -Direction Inbound -Protocol UDP -LocalPort 9100 -Profile Private -Action Allow
```

Remove the rule after testing if the port is not needed permanently.

When the Windows machine is the **client**, a rule for local port 9100 is not enough: the
client uses an ephemeral UDP port for replies. Add an all-UDP inbound rule temporarily
(`New-NetFirewallRule -DisplayName "OCN QUIC" -Direction Inbound -Protocol UDP -Action Allow -Profile Any`),
run the test, then remove it.

## Android compute node (arm64, verified 2026-11-30)

The compute server also builds for Android, both as an arm64 executable and as a JNI
library (`--features android-jni` on `ocn-compute`). The device runs the real `TaskServer`
with the normal B-2 handshake; the Windows client verifies every result hash.

Build and push the arm64 executable:

```powershell
$ndk = "$env:LOCALAPPDATA\Android\Sdk\ndk\26.1.10909125\toolchains\llvm\prebuilt\windows-x86_64\bin"
$env:CC_aarch64_linux_android = "$ndk\aarch64-linux-android34-clang.cmd"
$env:CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER = "$ndk\aarch64-linux-android34-clang.cmd"
cargo build --target aarch64-linux-android --release -p ocn-node --bin ocn-compute
adb push target\aarch64-linux-android\release\ocn-compute /data/local/tmp/ocn-compute
adb shell chmod 755 /data/local/tmp/ocn-compute
```

Start the node on the device (keep the session alive, e.g. a second terminal):

```powershell
adb shell "OCN_PAIRING_TOKEN=<same-token> /data/local/tmp/ocn-compute server `
  --node-id android-node-01 --listen 0.0.0.0:9100 `
  --identity-dir /data/local/tmp/ocn_identities"
```

Then run the Windows client against the device address, using the node id and fingerprint
printed by `OCN_COMPUTE_SERVER_READY`.

Verified result (Windows client → Android server, USB tether): **16/16 tasks passed**,
connect 24.6 ms, 3,408,040 B in 1000.5 ms (3.25 MiB/s). Evidence:
`artifacts/ms-real-device/android-dual-device-report.json`.

### Android / network limitations

- **Router client isolation**: on the current Deco mesh the PC and the phone resolve each
  other by ARP, but unicast IP traffic between Wi-Fi clients is dropped in both directions.
  Device-to-device testing over Wi-Fi is impossible until client isolation is disabled on
  the Deco. The verified run used USB tethering instead (phone `rndis0` `10.65.183.20/24`,
  PC `10.65.183.36`).
- **Installation**: the APK builds, but the test device (vivo, Android 16) rejects adb
  installs with `INSTALL_FAILED_USER_RESTRICTED` until "Install via USB" is allowed
  manually on the phone; `adb shell input` cannot accept the prompt. The verified run
  executed the arm64 binary from `/data/local/tmp`, not the APK.
- **Direction coverage**: only Windows client → Android server has been verified.
  Android client → Windows server is still untested.
- Never expose port 9100 to the public internet; keep the token out of logs and history.

## Workload protocol (wire v2)

Task requests now carry `task_kind: u16` (1 = `batch_hash`). A server rejects a kind it
does not implement with `UNSUPPORTED_TASK`; it never guesses what a payload means. Version 1
request frames are still decoded as `batch_hash`, but a v1-only peer cannot talk to a v2
node.

This is the extension point for offloadable workloads: a new workload must define its own
input validation and result-verification policy. Hash comparison is only valid for
deterministic outputs; AI or physics workloads need explicit acceptance rules instead.

Implemented kinds:

| Kind | Name | Payload → result |
|---|---|---|
| 1 | `batch_hash` | arbitrary bytes → same bytes + SHA-256 |
| 16 | `npc_ai` | `{"width":w,"height":h,"grid":"..#..","agents":[{"start":[x,y],"goal":[x,y]}]}` → `{"distances":[n,...]}` (`-1` = unreachable) |

`npc_ai` is deterministic (BFS), so the client can re-run the same algorithm to verify the
result instead of trusting the server.

## Compute fabric (local network)

`ocn-compute server` advertises a heartbeat on UDP multicast `239.255.42.99:53530` every
5 s and records peers in `<identity-dir>/registry.json`. A peer silent for 15 s is marked
offline. Each heartbeat carries the node id, certificate fingerprint, capabilities
(`workload:batch_hash`) and a best-effort resource snapshot (CPU cores, CPU load,
total/available memory; GPU presence stays `null` until a probe exists).

Heartbeats are **unauthenticated LAN advertisements**. They are discovery and scheduling
hints, not a trust store: the fingerprint in a heartbeat is not proof of identity. Trust
still comes from the B-2 handshake and the persisted pairing file.

Verified locally with two instances on one host (multicast loopback): mutual discovery,
offline after the timeout, and rejoin after restart; registry state persists.

The client can omit all three endpoint arguments to auto-select a paired node:

```powershell
.\target\release\ocn-compute.exe client --identity-dir "$env:TEMP\ocn_identities" --label auto
```

Discovery only considers nodes already recorded in `peers.json`; pair a node once with the
explicit `--server`, `--server-node-id` and `--server-fingerprint` arguments first. The
heartbeat supplies the address and the capability check only — the pinned fingerprint
always comes from the pairing file. Unpaired or mismatched advertisements print
`OCN_DISCOVERY_SKIPPED`.

With several paired nodes online, discovery waits one more second, prints
`OCN_PEER_CANDIDATE` for each, and ranks candidates by available memory, then CPU cores,
with the node id as a deterministic tie-break. If a candidate fails to authenticate the
client tries the next one (`OCN_PEER_CONNECT_FAILED` / `OCN_PEER_CONNECT_TIMEOUT`).

The persisted registry also keeps an EWMA of each peer's CPU load (alpha 0.3). When
`registry.json` exists next to the identity, ranking uses that estimate instead of a single
heartbeat snapshot; without history it falls back to the latest sample.

When multicast is blocked or one-way (for example across a USB-tethered link), name extra
targets explicitly; the server sends every heartbeat to them as well:

```powershell
.\target\release\ocn-compute.exe server --fabric-peer 10.130.231.66:53530 ...
```

Discovery probes also let a peer learn the prober's source address and answer with unicast
heartbeats. This is best-effort: it depends on both ends joining the same multicast
interface, so keep `--fabric-peer` for mixed transports.

## Task queue

`ocn-compute enqueue` appends a task to a persistent JSON queue; `ocn-compute drain` leases
the next ready task, discovers a paired node, executes it and records the outcome.

```powershell
.\target\release\ocn-compute.exe enqueue --queue .\queue.json --task-id job-1 --payload "hello" --priority 5
.\target\release\ocn-compute.exe enqueue --queue .\queue.json --task-id npc-1 --workload-kind 16 --payload-file .\npc.json
.\target\release\ocn-compute.exe drain --queue .\queue.json --identity-dir "$env:TEMP\ocn_identities" --discover-timeout-secs 10 --workers 3
```

Ordering is higher priority first, then older `created_unix_ms`, then task id. `--depends-on`
(repeatable) blocks a task until every named task has completed; a dependency that never
completes keeps the dependent pending. A lease hides a task until it expires
(`--lease-secs`, default 60), so a crashed worker cannot strand it.
Failures increment `attempts` and retry until `max_attempts` (3) with exponential backoff
(2 s, 4 s, 8 s, ... capped at 60 s); a task waiting for its backoff is left pending for a
later `drain`. Drain discovers nodes once, then runs `--workers` concurrent workers against
them. The worker identity directory must already contain `peers.json`; use `--payload-file`
for binary or quote-sensitive payloads.

For a long-running scheduler use the coordinator, which repeats discovery and scheduling
cycles until stopped:

```powershell
.\target\release\ocn-compute.exe coordinator --queue .\queue.json `
  --identity-dir "$env:TEMP\ocn_identities" --interval-secs 5 --workers 2
```

Add `--api-bind 127.0.0.1:9090` (optionally `--api-token <token>`) to expose a small
HTTP/JSON control API:

| Request | Effect |
|---|---|
| `GET /health` | `{"ok":true,"pending":N}` |
| `GET /tasks` | full task list |
| `GET /tasks/<id>` | one task or 404 |
| `POST /tasks` | enqueue `{"task_id","payload","workload_kind","priority","timeout_ms","depends_on"}` |

With `--api-token`, requests must send `Authorization: Bearer <token>`. Duplicate task ids
return 409.

## Resource admission

Before executing a task the server samples the host (CPU load, RAM) and applies the
`ResourceManager` policy. Over-limit tasks are rejected with
`RESOURCE_EXHAUSTED (11)` and are never executed:

```powershell
.\target\release\ocn-compute.exe server --max-cpu-percent 90 --max-ram-percent 90
```

Defaults are 98 % CPU and 95 % RAM so normal use is not throttled. Battery and temperature
are not measured on desktop hosts and stay permissive.

## Distributed shards (`npc_ai`)

`ocn-compute shard` splits one `npc_ai` batch into sub-batches, distributes them across the
ranked paired nodes (round-robin), verifies every sub-result by re-running the local BFS,
merges the distances in order, and verifies the merged result against a full local run:

```powershell
.\target\release\ocn-compute.exe shard --payload-file .\npc.json --parts 2 --identity-dir "$env:TEMP\ocn_identities"
# OCN_SHARD_COMPLETE parts=2 nodes=2 verified_parts=2 merged_verified=true
```

`--checkpoint .\shard-cp.json` saves every completed part; a later run with the same file
skips those parts and reports `skipped_parts`. If a part fails on one node, the runner
retries the next candidate (`OCN_SHARD_RETRY`) before giving up.

## Benchmark (local vs remote)

```powershell
.\target\release\ocn-compute.exe bench `
  --payload-file .\npc-small.json --payload-file .\npc-large.json `
  --iterations 5 --identity-dir "$env:TEMP\ocn_identities" `
  --peer "win-a@10.0.0.10:9300@<fp>" --peer "wsl-a@10.0.0.11:9310@<fp>"
# OCN_BENCH_ROW payload_bytes=168 iterations=5 node_id=win-a local_ms=0.022 remote_ms=1.124 speedup=0.02
# OCN_BENCH_MATRIX rows=4 payloads=2 nodes=2 iterations=5
```

The command reports a row per payload × node with local/remote medians. Small payloads are
dominated by network and handshake cost; do not claim a speedup without a payload and
topology where the measurement shows one.

## Result audit (multi-node agreement)

```powershell
ocn-compute.exe audit --payload-file .\npc.json `
  --peer "win-a@10.0.0.10:9300@<fp>" --peer "wsl-a@10.0.0.11:9310@<fp>"
# OCN_AUDIT_SUMMARY nodes=2 agree=2 consensus=equal ...
```

`audit` sends the identical payload to every named node and reports how many results are
byte-identical, plus the majority size. `--samples N` executes the payload N times per node,
and `--quorum 0.66` marks whether the majority reaches the requested fraction. Today
`npc_ai` and `batch_hash` are deterministic and must agree.

Fabric seeds (`fabric_seeds.json`) persist explicit `--fabric-peer` entries and learned
peers, so a restarted node re-announces itself without repeating the seed flags.

## Host capabilities (GPU)

```powershell
.\target\release\ocn-compute.exe probe
# OCN_RESOURCES {"cpu_cores":12,...,"gpu_present":true,"gpu_name":"NVIDIA GeForce RTX 4050 Laptop GPU","gpu_memory_mb":6141}
```

`probe` is advisory: it calls `nvidia-smi` when present. Nodes with a GPU advertise a
`gpu` capability in fabric heartbeats. There is no CUDA compute backend yet; the TTM
runtime uses `cuda` only when the installed PyTorch build supports it.

## Relay (NAT)

```powershell
ocn-compute.exe relay --listen 0.0.0.0:9500 --target 10.0.0.5:9100
```

The relay forwards QUIC datagrams per client endpoint, so a node behind NAT can be reached
through a public host. It is a forwarding aid, not auto-discovery or a full P2P stack.

## Game SDK

`ocn-compute` exposes `GameSdk` (in `ocn-compute/src/game.rs`): try a `RemoteNpcPlanner`
inside a deadline, verify the result, and fall back to local execution on timeout, error or
failed verification.

```powershell
ocn-compute.exe game --payload-file .\npc.json --peer "node@10.0.0.5:9100@<fp>" --timeout-ms 250
# OCN_GAME_PLAN source=Remote elapsed_ms=49 result_bytes=23 fallback=-
# OCN_GAME_PLAN source=Local  elapsed_ms=0  result_bytes=23 fallback=connect deadline exceeded
```

## Installer and signing

`scripts/package.ps1` produces:

- `dist\ocn-compute-<stamp>-win-x64.zip` — portable;
- `dist\ocn-compute-<stamp>-win-x64-setup.zip` — `install.ps1` / `uninstall.ps1` / `sign.ps1`
  plus the binary.

```powershell
.\install.ps1            # copies to %LOCALAPPDATA%\OCN\bin, adds user PATH, writes uninstall entry
.\uninstall.ps1
.\sign.ps1 -Path .\ocn-compute.exe -Thumbprint <sha1>   # or -Pfx cert.pfx -Password ...
```

No MSI is produced: WiX/Inno are not installed in this environment. Signing is wired to
`signtool` but no code-signing certificate is available, so released binaries are unsigned.

## Frontends

### Browser console (Windows / Linux)

The coordinator serves a dashboard at `/` on its API bind:

```powershell
.\scripts\ocn-ui.ps1 -Token $env:OCN_PAIRING_TOKEN -Bind 127.0.0.1:9090
# opens http://127.0.0.1:9090/
```

```bash
OCN_PAIRING_TOKEN=... ./scripts/ocn-ui.sh
```

The console shows pending/completed counts, the task table, the discovered nodes with GPU
names, and an enqueue form. With `--api-token` set, paste the token in the header field.

### Android app

The APK is a dark, card-based node console: node status and fingerprint, pairing token with
a copy button, and Start/Stop controls. The foreground service keeps serving when the app is
backgrounded.

![Android node console](docs/android-ui.png)

## Release artifacts

| File | Platform | Contents |
|---|---|---|
| `ocn-compute-<stamp>-win-x64.zip` | Windows | portable CLI, README, LICENSE, QUICKSTART |
| `ocn-compute-<stamp>-win-x64-setup.zip` | Windows | CLI + `install.ps1` / `uninstall.ps1` / `sign.ps1` |
| `ocn-compute-android-arm64.apk` | Android | foreground-service node (server role) |
| `ocn-compute-linux-x86_64.tar.gz` | Linux x86_64 | CLI + `install.sh` |
| `SHA256SUMS.txt` | all | SHA-256 of every artifact |

## Game integration status

`GameSdk` is a library contract (deadline, verification, mandatory local fallback) and the
`game` command demonstrates it with a game-scale NPC payload (200 agents: local 4 ms,
remote 77 ms over loopback). It is **not** injected into Genshin Impact or HoYoPlay; that
requires an engine-side adapter/mod, which this repository does not ship. In-game
validation is therefore not claimed.

## Scenarios and recorded metrics

| Scenario | Meaning |
|---|---|
| `small` | Small UTF-8 text payload |
| `256k` | 256 KiB pattern payload |
| `1m` | 1 MiB pattern payload |
| `concurrent` | 8 tasks × 256 KiB submitted concurrently, one QUIC stream each |
| `duplicate` | Same task id twice; second must be a deduplicated replay |
| `invalid` | Wrong input hash; server must reject with `INVALID_TASK` |
| `timeout` | Incomplete frame plus bounded read; follow-up task proves recovery |

> Note: each task stream now runs in its own server task, bounded by three admission
> layers: a global limit (default: available CPUs), a per-connection limit (default: 8)
> and a per-node limit (default: `max(global, 8)`) shared by every connection of the same
> authenticated node. A stream at capacity waits for a permit instead of being failed or
> reset, so the eight-way `concurrent` scenario and its latency evidence stay valid.
> Before the 2026-11-27 fix the accept loop awaited each stream, so the 8 `concurrent`
> tasks queued and a stalled stream could delay its siblings by up to the 15 s request
> timeout. Measurements and remaining limits are in §7 of
> [PROJECT_STATUS.md](PROJECT_STATUS.md).

The client records:

- `connect_ms` — time from `connect()` start to completed B-2 authentication
- `warmup_ms` — one explicit warm-up task, recorded separately and excluded from scenario stats
- per-task end-to-end latency and server-reported execution time
- per-task and per-scenario throughput in MiB/s
- duplicate flag, error code, and failure reason
- a JSON report via `--report`

Always set `--label` so evidence can never be mistaken for a different test type
(for example `single-device-two-process` versus `dual-device`).

## Tests

```powershell
# Real-QUIC loopback integration suite (success, invalid input, duplicates,
# timeout, interrupted stream, concurrent tasks)
cargo test -p ocn-compute --test quic_loopback

# Entire workspace, including the B-3 auth error code and CLI exit code tests.
cargo test --workspace
```

## Repository layout

| Path | Purpose |
|---|---|
| `ocn-core/` | QUIC transport, B-2 auth, task wire protocol, identity, fabric |
| `ocn-compute/` | Task DTOs, workloads, executor, queue, deduplication, server/client |
| `ocn-node/` | Node binary and the `ocn-compute` CLI (`server`, `client`, `enqueue`, `drain`, `shard`) |
| `ocn-mind/` | Local inference runtime (not yet wired into the scheduler) |
| `android/` | Android app shell, JNI bindings and arm64 libraries |
| `docs/` | Compatibility matrix and design notes |
| `scripts/` | Packaging helpers |
| `artifacts/ms-real-device/` | Captured validation logs and JSON reports |
| `PROJECT_STATUS.md` | Single source of truth for milestone and evidence status |

Android participates through MS-Android-Node. Do not change the wire protocol, B-2
authentication, or TLS pinning from the Android side without updating the desktop nodes.

## Packaging

```powershell
.\scripts\package.ps1            # -> dist\ocn-compute-<stamp>-win-x64.zip
```

The zip contains the release binary, README, LICENSE and a quickstart. It is deliberately
a portable package, not an installer: identity, pairing and directory layout are still
changing while the queue/migration milestones are in progress.

## CI

`.github/workflows/ci.yml` runs `cargo test --workspace` and a release build on
`windows-latest` for every push and pull request.

## License

MIT — see [LICENSE](LICENSE).
