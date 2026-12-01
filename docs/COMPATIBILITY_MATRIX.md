# OCN Compatibility Matrix

Measured 2026-12-01 on one physical host with three platform instances:

| Instance | Platform | Address | Port | Notes |
|---|---|---|---|---|
| Windows A/B | Windows 11 (10.0.26300) | `10.130.231.66` (USB tether) | 9300 / 9301 | two independent processes, separate identities |
| WSL A/B | Ubuntu (WSL2, kernel 6.18) | `10.130.231.66` (mirrored) | 9310 / 9311 | two independent processes, separate identities |
| Android A/B | Android 16, arm64 | `10.130.231.139` (USB tether) | 9320 / 9321 | two independent processes, separate identities |

Networking:

- WSL2 was switched to `networkingMode=mirrored` (`.wslconfig`), so WSL shares the Windows
  tether interface `10.130.231.66`.
- Windows ↔ WSL uses `127.0.0.1`; the shared IP path did not work for host-local UDP.
- Android reaches both Windows and WSL through `10.130.231.66`; Windows and WSL reach
  Android through `10.130.231.139`.
- Windows-to-Windows and same-platform pairs are **independent processes on one machine**,
  not separate physical devices.

## 1. Directed communication (9/9)

Each run: real QUIC + B-2 authentication + `small` task + client-side result re-hash.

| # | Direction | Endpoint used | Connect | Task | Result |
|---|---|---|---|---|---|
| 1 | Windows → Windows | `10.130.231.66:9301` | 37.5 ms | 1.4 ms | pass |
| 2 | Windows → WSL | `127.0.0.1:9311` | 14.8 ms | 1.2 ms | pass |
| 3 | Windows → Android | `10.130.231.139:9321` | 15.6 ms | 2.8 ms | pass |
| 4 | WSL → Windows | `127.0.0.1:9301` | 33.6 ms | 1.0 ms | pass |
| 5 | WSL → WSL | `127.0.0.1:9311` | 35.4 ms | 1.7 ms | pass |
| 6 | WSL → Android | `10.130.231.139:9321` | 35.4 ms | 3.2 ms | pass |
| 7 | Android → Windows | `10.130.231.66:9301` | 13.0 ms | 2.3 ms | pass |
| 8 | Android → WSL | `10.130.231.66:9311` | 10.8 ms | 1.5 ms | pass |
| 9 | Android → Android | `127.0.0.1:9321` | 11.2 ms | 2.9 ms | pass |

## 2. Three-node collaboration

- Nodes: Windows `win-a:9300`, WSL `wsl-a:9310`, Android `android-a:9320`.
- One `npc_ai` batch with 6 agents was split into 3 parts (`shard --parts 3`), one part per
  node over explicit peers.
- Result: `OCN_SHARD_COMPLETE parts=3 nodes=3 verified_parts=3 skipped_parts=0
  merged_verified=true`, merged distances `[4,0,4,2,4,2]`.
- Each part was re-computed locally by the client and compared before merging.

## 3. Node exit and recovery (3/3)

| Node | Stopped → client | Restarted → client |
|---|---|---|
| win-a | rejected (all nodes failed to authenticate) | pass, connect 43.6 ms |
| wsl-a | rejected | pass, connect 16.7 ms |
| android-a | rejected | pass, connect 19.7 ms |

Identities and fingerprints were unchanged across restarts.

## 4. Concurrent load

Three clients submitted at the same time to three different nodes:

| Client → Node | Result |
|---|---|
| Windows → Windows (`9301`) | pass, 1.0 ms |
| WSL → Android (`9321`) | pass, 4.7 ms |
| Android → WSL (`9311`) | pass, 2.8 ms |

## 5. Discovery coverage (partial)

- Windows ↔ Windows fabric heartbeats: verified (`OCN_PEER_ONLINE` both ways).
- Android fabric socket: starts and advertises (two instances share port 53530).
- WSL fabric: **disabled** under mirrored networking — binding UDP `53530` returns
  `EADDRINUSE` because the Windows and WSL stacks share the port and cannot both hold it.
- Cross-platform automatic discovery was therefore not used for this matrix; explicit
  endpoints and `--fabric-peer` remain the supported path.
- `shard --peer NODE@ADDR@FINGERPRINT` was added so multi-node runs do not depend on
  discovery.

## 6. Repeatability (2026-12-01, second run)

| Pair | Iterations | Passed | Notes |
|---|---|---|---|
| Windows ↔ Windows | 20 alternating | 20/20 | two independent processes, separate identity dirs |
| Linux ↔ Linux (WSL) | 20 alternating | 20/20 | two independent processes |
| Windows → Linux | 10 | 10/10 | `127.0.0.1` path |
| Linux → Windows | 10 | 10/10 | `127.0.0.1` path |
| Multi-node audit | 3 nodes | 3/3 equal | Windows ×2 + WSL, identical 23-byte result |

Discovery: after a first manual seed, `fabric_seeds.json` persists peers; restarted WSL and
Windows nodes rediscovered each other with no seed flags (registry shows the cross entries).

## 7. Android APK (installed build)

The installed APK (`org.opencompute.network`, foreground service) was validated on the same
device that previously ran the CLI binary:

| Check | Result |
|---|---|
| `adb install -r app-debug.apk` | Success |
| Node status | `{"ok":true,"node_id":"android-node-01","fingerprint":"69a8…b592","port":9100}` |
| Windows → APK | pass, connect 15.3 ms, task 1.4 ms |
| WSL → APK | pass, connect 34.0 ms, task 1.2 ms |
| Background (HOME intent, service alive) | pass |
| `am force-stop` → submit | rejected |
| Relaunch → submit | pass, connect 14.4 ms |
| 10 repeated Windows → APK submissions | 10/10 |
| 3-node audit (Windows + WSL + APK) | 3/3 equal, 23-byte result |
| 3-node shard (6 agents, 3 parts) | `verified_parts=3 merged_verified=true` |

Note: the APK exposes the server role only; Android-as-client runs from the CLI binary.
The APK uses its own random pairing token (read from `files/pairing_token.txt` under
`run-as`) and does not join the OCN fabric, so endpoints/tokens are explicit.

## 8. Reproduce

Start one server per instance, then run a client with the target's endpoint, node id and
fingerprint from `OCN_COMPUTE_SERVER_READY`. For the three-node shard:

```powershell
ocn-compute.exe shard --payload-file npc.json --parts 3 `
  --identity-dir .\compat\shard_client `
  --peer "win-a@10.130.231.66:9300@<fp>" `
  --peer "wsl-a@127.0.0.1:9310@<fp>" `
  --peer "android-a@10.130.231.139:9320@<fp>"
```

Keep the token in `OCN_PAIRING_TOKEN`; never pass it on the command line in real runs.
