# OCN Project Status

Single source of truth for milestone status, evidence, and open items.
Update this file instead of creating additional reports.

Last updated: 2026-12-01
Repository: `C:\Users\qixua\Desktop\OCN`

## 1. Milestone status

| Milestone | Status | Notes |
|---|---|---|
| B-2 — identity authentication (AuthChallenge v2, pairing store, TLS exporter binding) | **CLOSED** | Implemented; authentication code was not modified in MS-Real-Device |
| B-3 — machine-readable auth error codes / node exit code | **CLOSED** | `AuthResult` = success + error code + message; CLI exits non-zero on auth failure |
| MS-Compute-Loopback | **COMPLETE** | 7/7 real-QUIC loopback tests pass |
| Same-connection concurrency | **IMPLEMENTED** | Bounded spawn-per-stream + single-flight dedup; 7/7 new regression tests pass, see §7 |
| MS-Resource-Isolation | **IMPLEMENTED** | Three admission layers (connection/node/global), shared per-node buckets, RAII permits; see §7.10 |
| MS-Real-Device | **IN PROGRESS** | Windows ↔ Android both directions verified (including simultaneous and restart reconnect); two-Windows acceptance pending |
| MS-Android-Node | **PARTIAL** | arm64 node executes real tasks over QUIC; APK install blocked on the test device; Android→Windows direction unverified |
| MS-Node-Management | **IN PROGRESS** | Pairing persistence (`peers.json`) implemented; registry, heartbeat, resource monitor and reputation pending |
| MS-Offloadable-Workload | **IMPLEMENTED (batch_hash, npc_ai)** | Wire v2 `task_kind`; server dispatch by workload; `npc_ai` deterministic BFS workload verified over QUIC and through the queue |
| MS-Compute-Fabric | **IMPLEMENTED (registry/heartbeat/discovery/ranking/EWMA)** | Heartbeat, registry, offline detection, discovery, load-aware ranking, EWMA and unicast seed peers verified; preemption pending |
| MS-Task-Queue | **IMPLEMENTED (coordinator + HTTP API)** | Priority, fencing leases, backoff, DAG, concurrent workers, long-running `coordinator` and a localhost HTTP/JSON submit/status API |
| MS-Resource-Admission | **IMPLEMENTED** | `ResourceManager` wired into `TaskServer`; over-limit tasks rejected with `RESOURCE_EXHAUSTED (11)` |
| MS-Distributed-Shards | **IMPLEMENTED (`npc_ai`)** | Split, per-part verification, merge and checkpoint resume verified |
| MS-Benchmarks | **IMPLEMENTED (basic)** | `bench` reports local vs remote medians; only tiny `npc_ai` payloads measured |
| MS-Linux-Node | **PARTIAL** | WSL Ubuntu build and Linux↔Android/Windows/Linux matrix verified; native Linux packaging pending |

## 2. MS-Real-Device deliverables

| Deliverable | State |
|---|---|
| Reuse `TaskServer`, `TaskClient`, `QuicConnection` without rewriting | Done |
| Runnable compute server entry point | `ocn-node/src/bin/ocn-compute.rs` (`server` subcommand) |
| Runnable compute client entry point | `ocn-node/src/bin/ocn-compute.rs` (`client` subcommand) |
| B-2 authenticated connection before tasks | Done; `OCN_CLIENT_AUTHENTICATED` appears only after auth |
| Real `ComputeExecutor` on the server | Done; no simulated result path |
| Client-side independent result-hash verification | Done with `sha2` in the client, separate from the server executor |
| Small text / 256 KiB / 1 MiB / 8 concurrent / duplicate / invalid / timeout scenarios | Done |
| Connection time, task time, throughput, failure reasons | Printed as `TASK`, `SCENARIO`, `CLIENT_SUMMARY`, and JSON report |
| README updated | `README.md` created (no README existed before this milestone) |
| Project status document | This file |

## 3. Environment available for this run

| Item | Value |
|---|---|
| Hosts accessible to the agent | **One**: `DESKTOP` |
| OS | Windows |
| Network interface used | Wi-Fi `192.168.68.114` |
| Server binary | `target\release\ocn-compute.exe` |
| Identity storage | `%TEMP%\ocn_realdevice_identities` (outside the repository) |
| Evidence directory | `artifacts\ms-real-device\` |

Only one Windows machine was reachable. No remote shell, second physical host, or
second Windows VM was available. Therefore **no dual-device result was produced**.

## 4. Single-device, two-process validation (not dual-device evidence)

Two independent OS processes were used: a real server process and a real client process.
They communicate over a real QUIC socket with real TLS and the real B-2 handshake.
This validates the startup flow and the full scenario suite, but both processes run on
`DESKTOP`. It is **not** evidence of cross-device execution.

Run label: `single-device-two-process`

| Metric | Value |
|---|---|
| Server node / client node | `compute-b-local` / `compute-a-local` |
| Transport | QUIC, loopback `127.0.0.1:47807` |
| B-2 connect time | 4.902 ms |
| Warm-up (recorded separately) | 432.176 ms, passed |
| Small UTF-8 text (55 B) | 0.341 ms |
| 256 KiB payload | 7.041 ms, 30.28 MiB/s scenario throughput |
| 1 MiB payload | 21.677 ms, 39.68 MiB/s scenario throughput |
| 8 concurrent Ã— 256 KiB | wall 30.114 ms; min/avg/max 8.469 / 17.038 / 24.352 ms; 66.41 MiB/s |
| Duplicate task | first 0.179 ms; replay 0.113 ms, `duplicate=true` |
| Invalid input hash | rejected in 0.137 ms with `error_code=5` (`INVALID_TASK`) |
| Timeout probe | 309.423 ms bounded read; follow-up recovery task 0.567 ms |
| Total | 16/16 passed, 3,408,040 B, 374.583 ms measured, 8.68 MiB/s overall |
| Client exit code | 0 |

Evidence:

- `artifacts/ms-real-device/single-device-server.log`
- `artifacts/ms-real-device/single-device-client.log`
- `artifacts/ms-real-device/single-device-report.json`

Notes:

- The timeout scenario writes an incomplete task frame, so the server waits for the body
  and the client's bounded read times out deterministically. A follow-up valid task on the
  same connection proves the timeout did not poison the session.
- Duplicate detection is server-side and keyed by task id; the second response has
  `duplicate=true` and the same verified hash.
- The first task after a fresh connection/server can take roughly 400 ms on this Windows
  host (cold start). A single warm-up task is therefore run and recorded as `warmup_ms`,
  but excluded from scenario statistics. Without the warm-up, the same `small` scenario
  measured 0.6–3 ms on already-warm processes.

### LAN-interface startup check (still single host)

The server was also bound to the machine's LAN address instead of loopback:

- Bind: `192.168.68.114:47802`
- Client target: `192.168.68.114:47802`
- B-2 connect: 6.062 ms
- `small`: 2.753 ms, passed
- Client exit code: 0

Evidence: `artifacts/ms-real-device/lan-interface-*.log` and `lan-interface-report.json`.

Both the server and client ran on `DESKTOP`; the peer observed by the server was the same
host. This checks the non-loopback bind path and the Windows firewall path, not remote
reachability.

### Secret-handling check

A scan of all files under `artifacts/ms-real-device/` for pairing tokens, private-key
markers, and token log lines returned no matches. Logs contain only the public certificate
fingerprint, peer addresses, node ids, and metrics.

### Security regression checks

Negative checks were run against a live server to confirm the protections are enforced:

| Case | Result | Exit code |
|---|---|---|
| Wrong server certificate fingerprint | TLS pinning mismatch; connection aborted | 1 |
| Correct fingerprint, wrong `server_node_id` | B-2 pairing-store mismatch; connection aborted | 1 |
| Correct fingerprint/node id, wrong pairing token | Authentication rejected; peer closed the connection before any task was served | 1 |

The server log contains no `OCN_CLIENT_AUTHENTICATED` line for these cases, so no task
stream was accepted. The coarse connection-level rejection for a wrong token is expected
while B-3 (machine-readable auth error codes) remains paused; it is still a rejection, not
a bypass. Evidence: `artifacts/ms-real-device/security-*.log`.

## 5. Dual-device status

**BLOCKED — second Windows PC not available.**

To finish MS-Real-Device, run the server on Windows B and the client on Windows A, then
capture the checklist below. Do not reuse the single-device report as dual-device evidence.

Required evidence:

1. Windows B hostname and LAN IP; server node id and public fingerprint from
   `OCN_COMPUTE_SERVER_READY`.
2. Windows A hostname and LAN IP; client node id.
3. Server log line `OCN_CLIENT_AUTHENTICATED peer=<A-LAN-IP>` where the peer is the second
   machine, not `127.0.0.1` or the server's own address.
4. Client report created with `--label dual-device`.
5. All 16 scenario tasks pass (`--scenario all`) over the LAN.
6. Connection time, per-task latency, throughput, and any failure reason preserved in the
   JSON report.
7. Confirmation that no token or private key appears in either log.

Runbook: see the real-device section of [README.md](README.md).

### 5.1 Windows → Android cross-device validation (2026-11-30)

- Device: vivo 2404APC5FG, Android 16, arm64-v8a.
- Server: `android-node-01`, identity in `/data/local/tmp/ocn_identities`, fingerprint
  `2845100593a1cacfa0ed79b0d244c5e0c7f813be9c16f1d7014af1e8802fa4ea`.
- Client: `windows-a-01` on the PC; server log confirms
  `OCN_CLIENT_AUTHENTICATED peer=10.65.183.36:56209 peer_node_id=windows-a-01`, which is
  the PC, not loopback.
- Network: USB tethering (phone `rndis0` `10.65.183.20/24`, PC `10.65.183.36`). The Deco
  mesh drops unicast IP traffic between Wi-Fi clients while ARP still resolves, so plain
  Wi-Fi could not be used. Windows inbound UDP was temporarily allowed for the test.
- Result: 16/16 tasks passed, connect 24.6 ms, 3,408,040 B in 1000.5 ms, 3.25 MiB/s;
  duplicate replay, `INVALID_TASK` (5), and timeout plus recovery behaved as expected.
- Evidence: `artifacts/ms-real-device/android-dual-device-report.json`.
- Bidirectional run (2026-12-01, wire v2, USB tether `10.130.231.66` ↔ `10.130.231.139`):
  - Windows → Android: connect 12.9 ms, small task 3.1 ms.
  - Android → Windows: connect 23.1 ms, small task 4.3 ms.
  - Simultaneous submissions in both directions succeeded.
  - Both servers restarted with the same identity and both clients reconnected (explicit
    endpoints).
  - Limitation: discovery over USB tether is one-way — the Android node sees Windows
    advertisements, but Windows did not receive the Android multicast, so the restart
    check used explicit endpoints. On Wi-Fi this is also gated by client isolation.
- Scope: this is Windows + Android, not the two-Windows MS-Real-Device acceptance.

## 6. Known behavior and risks

- `TaskServer` runs each accepted stream in its own task. Admission is bounded by three
  layers (per-connection, per-node, global); defaults are 8 per connection and
  `max(global, 8)` per node, all overridable. At capacity a stream waits for a permit
  instead of failing, and the accept loop always resumes.
- The first task on a fresh Windows process can show a ~400 ms cold-start outlier; it is
  captured as `warmup_ms`.
- The server's deduplication cache has a 300 s TTL and is keyed by task id. The client uses
  a per-run timestamp prefix so separate runs do not accidentally hit old cache entries.
- B-3 is closed: `AuthResult` is `success:bool + error_code:u8 + message:string`
  (0 = none, 1 = invalid/expired/replayed challenge, 4 = proof mismatch). The server keeps
  a rejected connection alive for at most 5 s so the peer can read the result. The CLI
  exits non-zero when the B-2 connection or the peer authentication fails.
- The Android app builds, but the test device rejects adb installs
  (`INSTALL_FAILED_USER_RESTRICTED`) until "Install via USB" is enabled manually. The
  verified Android run used the arm64 executable from `/data/local/tmp`.
- The Deco mesh isolates Wi-Fi clients: ARP resolves but unicast UDP is dropped between
  them. Cross-device tests must use USB tethering or a network without client isolation.
- Windows firewall must allow inbound UDP for the chosen port; when Windows is the client,
  replies arrive on an ephemeral port, so a port-9100 rule is not sufficient.
- Trusted pairing records persist in `<identity-dir>/peers.json`. The client records the
  server pair on every run; the pairing token and private keys are never written there.
- Task wire version is now 2: requests carry `task_kind: u16`. v1 requests are decoded as
  `batch_hash`; unknown kinds are rejected with `UNSUPPORTED_TASK`. v1-only peers cannot
  connect to v2 nodes.
- Fabric heartbeats are unauthenticated multicast JSON (`239.255.42.99:53530`). They are
  advisory discovery/scheduling hints, not a trust store; a LAN peer can spoof a record.
  Identity still comes from B-2 and `peers.json`.
- Task error codes now include `RESOURCE_EXHAUSTED (11)`: the server refuses a task while
  host CPU/RAM exceed `--max-cpu-percent` / `--max-ram-percent`.

## 7. Same-connection concurrency: root cause, fix, and measurement

Reviewed read-only on 2026-11-27, then implemented on the same day. This section keeps the
original root-cause analysis, records the implemented change, and separates measured facts
from remaining assumptions. B-2 and B-3 were not touched, Android was not touched, and no
Git operations were run.

### 7.1 Verdict

Confirmed by code trace and by a live probe against the unmodified server:

- The serialization point was the accept loop in
  `ocn-compute/src/server.rs`. It `await`ed `handle_stream` inline, so the next
  `accept_task` call could not happen until the current task was fully written back.
- No lock and no shared mutable state caused the serialization. `ComputeExecutor` is
  stateless (`ocn-compute/src/runtime.rs:17-55`) and `TaskDeduplicationCache` only holds
  its mutex for short bookkeeping operations.
- Consequence beyond throughput: one stream that never completes its frame blocked every
  other stream **on that connection** for up to `request_timeout` (15 s). Measured
  14,797 ms. Any authenticated peer could do this to its own connection, and it was a
  correctness issue, not only a performance one.

Fixed in §7.5; measured after the fix in §7.9.

### 7.2 Pre-fix call path

| Step | Location | Notes |
|---|---|---|
| Client opens one bidi stream per task | `ocn-core/src/quic.rs:157-163` | `open_task` writes the frame, finishes the send half, keeps the recv half |
| Client awaits its own result | `quic.rs:109-119` | `TaskExchange` owns the matching `RecvStream`; results cannot cross streams |
| Server accepts one stream | `ocn-core/src/quic.rs:169-175` | `accept_task` = `timeout(idle_timeout, accept_bi())`, `idle_timeout` = 1 s |
| **Server handled it inline** | **`server.rs` accept loop (pre-fix)** | **`Ok(Some(stream)) => self.handle_stream(&mut stream).await`** |
| Decode request | `server.rs:69-87` | bounded by `request_timeout` = 15 s |
| Validate + execute | `server.rs:89-139` | `check_or_register` → `execute_new` |
| Execute | `server.rs:141-183` | `spawn_blocking(ComputeExecutor::execute)`, then `timeout` |
| Write result | `server.rs:99` | `stream.send_result`, then `finish()` |

Only after `send_result` returns does the loop call `accept_task` again. Every other
already-accepted-by-QUIC stream waits in quinn's queue, unread.

### 7.3 Measured evidence

Probe run on `DESKTOP` (12 logical cores) against the unmodified `TaskServer`, over real
QUIC with the real B-2 handshake. Log: `artifacts/ms-real-device/concurrency-probe.log`.

Probe 1 — head-of-line blocking:

| Step | Result |
|---|---|
| Open stream A, announce 4096 B, write 5 B, keep the stream open | stream stalls as designed |
| Submit a valid task on a sibling stream of the same connection | completed only after **14,797.1 ms** |
| After resetting stream A, next task | 0.4 ms |

14.8 s matches `request_timeout` = 15 s. The valid task was not slow; it was never read.

Probe 3 — 8 Ã— 4 MiB submitted concurrently on one connection:

| Order | Latency (ms) |
|---|---|
| 1 | 159.7 |
| 2 | 236.7 |
| 3 | 306.2 |
| 4 | 372.5 |
| 5 | 445.3 |
| 6 | 509.1 |
| 7 | 575.4 |
| 8 | 638.8 |

Wall 666.4 ms, all successful, `execution_count` = 10 (8 + 2 earlier probes). Each task adds
a near-constant ~65–73 ms step. That is the signature of strictly additive per-task work,
not of CPU contention: 8 SHA-256 tasks over 4 MiB on 12 cores should finish together. The
observed max/min latency ratio is 4.0; true parallel execution would be close to 1.

Cross-check with the accepted single-device evidence
(`artifacts/ms-real-device/single-device-report.json`): 8 Ã— 256 KiB, every task reported
`server_execution_ms = 1`, yet latencies were 8.5 / 15.5 / 10.9 / 16.7 / 17.1 / 21.6 /
21.6 / 24.4 ms, wall 30.1 ms. Execution is 1 ms per task; the remaining 20+ ms is queueing.

### 7.4 Secondary bottlenecks

1. **Deduplication mutex clones payload bytes while held** —
   `deduplication.rs:33-53`. On a cache hit, `result.clone()` (line 47) copies the whole
   `ExecutionResult`, including the result payload (up to `TASK_MAX_PAYLOAD_SIZE` = 10 MiB,
   `task_wire.rs:42`), inside the global `Mutex`. Every other task's `check_or_register`
   and `store_completed` waits for that memcpy. Also `purge_expired_locked`
   (`deduplication.rs:95-110`) is O(cache) and runs under the same lock on every check
   (capacity 1024, `server.rs:35`). Not the main serialization point, but it is the most
   likely next contention point now that requests run in parallel.
   *Classification: code-verified; magnitude not measured.*
2. **`request_timeout` was per stream but blocked the connection** — the 15 s read budget
   for one stream stalled every sibling. Fixed in §7.5.
3. **No admission bound** — pre-fix, `TaskServer` had no semaphore and the accept loop was
   an accidental limit of 1. Parallelizing without a bound would let a peer keep up to
   quinn's default `max_concurrent_bidi_streams` = 100 streams in flight (quinn-proto
   0.11.19 `config/transport.rs:373`; no custom `TransportConfig` is set —
   `ocn-core/src/identity.rs:134,214`). At the 10 MiB wire limit that is a large memory
   exposure, so the semaphore in §7.5 is mandatory, not optional. `serve_connection` is
   still spawned per connection without a cap, so many stalled connections multiply the
   same exposure; that remains open.
4. **Timeout does not stop work** — `spawn_blocking` cannot be cancelled, so the hashing
   continues detached while the cache is marked `Failed`. Parallelism turns this from a
   rare oddity into accumulated background CPU load. The permit is now held until the
   blocking closure really ends (§7.5), which fixes accounting but not the wasted CPU.
5. **`ResourceManager` is not wired into the server** — `resource_manager.rs` is only used
   by its own tests and `tests/integration_tests.rs`. `TaskDescriptor::resource_requirements`
   (`server.rs:232-236`) is ignored at runtime. Out of scope here, but it means the
   semaphore is currently the only resource control.

### 7.5 Implemented change

Applied to `ocn-compute/src/server.rs` and `ocn-compute/src/deduplication.rs`. No wire,
auth, or client change. The snippet below records the 2026-11-27 change; §7.10 records the
2026-11-30 resource-isolation extension that supersedes its admission path.

```rust
// Accept loop: admit with a bound, then run the handler in its own task.
pub async fn serve_connection(self: &Arc<Self>, connection: &QuicConnection) {
    loop {
        match connection.accept_task(self.idle_timeout).await {
            Ok(Some(stream)) => {
                let permit = match self.inflight.clone().acquire_owned().await {
                    Ok(p) => p,            // backpressure: stop accepting at capacity
                    Err(_) => break,
                };
                let guard = InflightGuard::new(permit, self.inflight_now.clone());
                self.peak_inflight.fetch_max(guard.observed(), Ordering::SeqCst);
                let server = Arc::clone(self);
                tokio::spawn(async move { server.handle_stream(stream, guard).await });
            }
            Ok(None) => continue,
            Err(_) => break,
        }
    }
}
```

Details that matter:

- `max_inflight` defaults to `available_parallelism()` and is overridable with
  `with_max_inflight(n)`. It bounds all connections served by one `TaskServer`.
- `InflightGuard` owns the `OwnedSemaphorePermit` and keeps the `inflight_now` gauge
  accurate. On execution timeout the guard is **moved into a reaper task** that awaits the
  still-running `spawn_blocking` closure, so a timed-out task keeps its capacity until the
  CPU work really ends.
- `handle_stream` now takes `TaskStream` by value plus the guard; the rest of the request
  path is unchanged.
- `serve_connection` keeps `&Arc<Self>`, so the existing call sites in
  `ocn-node/src/bin/ocn-compute.rs` and `tests/quic_loopback.rs` needed no edits.
- `peak_inflight()` exposes the high-water mark so the limit can be tested directly.

**Updated 2026-11-30 (MS-Resource-Isolation).** The admission guard now owns one permit
per layer (connection, node, global) and is moved into the timeout reaper as a whole. The
per-connection bucket is local to `serve_connection`, and the per-node bucket is shared
weakly across connections. Details in §7.10.

**Single-flight deduplication (implemented).** Parallelizing would otherwise turn a
concurrent duplicate into `ALREADY_RUNNING` (error 10) instead of a replay. The cache now
carries a `broadcast::Sender<String>` of completed idempotency keys:

- `TaskServer::execute_request` subscribes **before** calling `check_or_register`, so a
  completion that races with the check is observed either as a terminal cache state or as
  a delivered notification. There is no lost-wakeup window.
- `store_completed` / `store_failed` publish the key after inserting the terminal state.
- On `AlreadyRunning` the waiter blocks on the receiver, filtering for its own key, for at
  most its own `request.timeout_ms`; it then reads the cache once through the new
  read-only `lookup()` and replays the stored result with `duplicate = true`.
- The waiter holds its admission permit while waiting, so a duplicate flood cannot bypass
  the limit.
- If the original is still running when the waiter's budget expires, the waiter returns
  `TIMEOUT` (6) with an explicit message instead of `ALREADY_RUNNING`, because the wait
  budget is what was exhausted.

### 7.6 Effect on existing guarantees

| Area | Effect (implemented) |
|---|---|
| Deduplication | Concurrent identical ids are coalesced: one execution, the waiter replays the stored result with `duplicate = true`, verified in `duplicate_id_concurrent_is_coalesced`. Sequential retries behave exactly as before. Cache key, TTL (300 s), capacity (1024) unchanged. |
| Timeout | Per-stream client timeout unchanged. The server's `request_timeout` now delays only its own stream. A timed-out execution keeps its admission permit through the reaper until the blocking closure ends. |
| Resource limits | Strengthened: three bounded layers (per-connection, per-node, global) replace the implicit limit of 1 and the global-only semaphore. `ResourceRequirements` is still not wired. |
| Connection interruption | Spawned handlers die with the connection; `send_result` errors were already ignored. Only an in-progress `spawn_blocking` outlives its stream, which is pre-existing and now accounted for by the reaper. Covered by `connection_interruption_isolation`. |
| Result verification | Unaffected. One result per stream, `TaskExchange` holds the matching `RecvStream`, and `verify_for_request` (`task_wire.rs:302-311`) runs per request. No shared result state was introduced. |
| Memory | Bounded by the admission limit instead of unbounded: at most `max_inflight` Ã— (request + result), each up to 10 MiB on the wire. Default limit is the CPU count. A `TransportConfig` cap on `max_concurrent_bidi_streams` is still not set. |

### 7.7 Regression tests (implemented in `ocn-compute/tests/quic_concurrency.rs`)

Pre-fix RED was verified by temporarily restoring the inline `await` in the accept loop,
running the four discriminating tests, then restoring the fix (file hash confirmed
identical afterwards).

| Test | Asserts | Pre-fix | Post-fix |
|---|---|---|---|
| `stalled_stream_does_not_block_sibling` | stalled 4096 B stream + sibling task; sibling completes in < 2 s | **FAILED** — timed out after 3 s | PASSED |
| `eight_concurrent_tasks_scale` | 8 Ã— 4 MiB; `max/min` latency < 2.0, `peak_inflight >= 2`, `execution_count == 8` | **FAILED** — spread 4.58, peak 1 | PASSED — spread ≈ 1.1 |
| `duplicate_id_concurrent_is_coalesced` | same id on two streams at once: both succeed, equal hash, exactly one `duplicate == false`, `execution_count == 1` | PASSED (serial replay) | PASSED (coalesced) |
| `stalled_stream_does_not_consume_sibling_timeout` | 4 sibling tasks with a 1 s budget while a stream stalls | **FAILED** — timed out after 1 s | PASSED |
| `connection_interruption_isolation` | 4 tasks in flight, connection closed, new connection verified | PASSED | PASSED |
| `semaphore_permits_released_after_cancelled_streams` | 4 reset streams, then 6 tasks with only 2 permits | PASSED | PASSED |
| `inflight_limit_is_enforced` | limit 3, 8 Ã— 4 MiB: `peak <= 3` and `>= 2` | **FAILED** — peak 1 | PASSED — peak 3 |

Assertions are ratios and ceilings (`max/min`, "under 2 s"), not host-specific
milliseconds, so they stay valid on smaller machines.

### 7.8 Measured result after the fix

Same probe, same host (`DESKTOP`, 12 logical cores), same real QUIC + B-2 path, loopback.
Log: `artifacts/ms-real-device/concurrency-probe.log` (both the before and after sections).

| Measurement | Before | After |
|---|---|---|
| Stalled stream vs. sibling task | 14,797.1 ms | **0.8 ms** |
| 8 Ã— 4 MiB latency spread (`max/min`) | 4.00 (160 → 639 ms) | **1.09** (298 → 326 ms) |
| 8 Ã— 4 MiB wall time | 666.4 ms | **351.0 ms** |
| All results verified, `execution_count` | 10 / 10 ok | 10 / 10 ok |

End-to-end through the shipped `ocn-compute` binary, two processes, `--scenario all`
(`artifacts/ms-real-device/concurrency-after-fix-report.json`): 16/16 tasks passed, exit
code 0, connect 6.1 ms. The 8 Ã— 256 KiB `concurrent` scenario is now **bandwidth-bound**
(2 MiB of results over one congestion-controlled connection): wall 30.1 → 24.8 ms and
spread 8.5–24.4 → 7.8–20.3 ms. That scenario is a poor discriminator after the fix, which
is why the 4 MiB probe and `peak_inflight` are the primary evidence.

### 7.9 Remaining risks and unverified assumptions

- The deduplication cache still clones a cached result while holding its mutex
  (`deduplication.rs`). Code-verified, not benchmarked; it is now the most likely next
  contention point for large cached results.
- `ResourceManager` is still not wired into the server; the semaphore is the only admission
  control, and `TaskDescriptor::resource_requirements` is still ignored.
- Peak memory is bounded but not small: `max_inflight` Ã— up to 10 MiB request + 10 MiB
  result. No `TransportConfig` cap on `max_concurrent_bidi_streams` is set.
- `spawn_blocking` work cannot be cancelled. The reaper fixes accounting only; a timed-out
  task still consumes CPU until its hash finishes.
- A stalled stream still holds its admission permits until it resets or `request_timeout`
  (15 s) expires. The per-node and per-connection caps bound the blast radius, but the
  read budget itself was not shortened in this milestone.
- Per-node buckets are keyed by `peer_node_id`; peers without an authenticated id share a
  single `<unauthenticated>` bucket, so a missing id cannot bypass the node limit.
- `ALREADY_RUNNING` (10) is no longer produced by the duplicate path: the waiter re-reads
  the cache until it reaches a terminal state or its budget expires, then returns
  `TIMEOUT`. The constant stays in the wire protocol for compatibility.
- All measurements here are single-host loopback. Higher-RTT dual-device behaviour is
  unmeasured, and no dual-device claim is made.

### 7.10 MS-Resource-Isolation (2026-11-30)

Replaces the unfinished per-connection/per-node draft (hardcoded 2/4 limits, `SocketAddr`
map keys, maps that never shrink, unused helpers) with a bounded, configurable,
lifecycle-safe design.

| Concern | Implementation |
|---|---|
| Limits | Global (default `available_parallelism()`), per-connection (default 8), per-node (default `max(global, 8)`), all overridable through `with_max_inflight`, `with_max_inflight_per_connection`, `with_max_inflight_per_node`. |
| Sharing | One per-node bucket per `peer_node_id`, shared by every connection of that node. |
| Lifecycle | The per-connection bucket is a local `Arc<Semaphore>` owned by `serve_connection`. The per-node map holds `Weak<Semaphore>`, prunes dead entries on access and removes the entry after the connection closes once no permit references it. No `SocketAddr` keys, no permanently growing maps. |
| Over capacity | The accept loop awaits the next permit, so the connection stays alive and the stream is served later; nothing is reset or failed. |
| Unauthenticated peers | `None` or an empty `peer_node_id` maps to one shared `<unauthenticated>` bucket. |
| RAII | A single `AdmissionGuard` owns the connection, node and global permits plus the in-flight gauge. It drops on completion, decode error, duplicate wait and cancellation; on execution timeout the whole guard moves into the reaper that awaits the still-running `spawn_blocking` work. |
| Ordering | Connection, then node, then global. The global permit is last, so a peer waiting for server-wide capacity never holds capacity unrelated peers need, and a connection cannot hoard node quota beyond its own connection limit. |
| Performance | The defaults keep the documented eight-way single-connection concurrency; the 8 x 4 MiB regression still sees a narrow latency band. |

Tests added in `ocn-compute/tests/quic_concurrency.rs`:
`per_connection_limit_is_configurable_and_enforced`,
`per_node_limit_is_shared_across_connections`,
`different_nodes_are_not_blocked_by_a_saturated_node`,
`connection_close_releases_admission_buckets`,
`stalled_request_timeout_releases_all_permits`. Unit tests in `server.rs` cover the default
limits and the unauthenticated bucket.

Acceptance run (2026-11-30): 12/12 active `quic_concurrency` tests pass (1 manual probe
ignored), 37/37 `ocn-compute` unit tests and 7/7 `quic_loopback` tests pass (from the
workspace run before the acceptance-only test additions).

Manual probe (`resource_isolation_performance_probe`, debug build, 8 x 4 MiB, one
connection, host default global = 12):

| Config | Wall | min / avg / max task | Spread | Peak | Failures |
|---|---|---|---|---|---|
| three-layer default (conn 8, node 12) | 5168 ms | 4358 / 4764 / 5183 ms | 1.19 | 8 | 0 |
| global-only reproduction (conn 64, node 64) | 5212 ms | 4291 / 4762 / 5226 ms | 1.22 | 8 | 0 |

Both configs admit all eight tasks together (peak 8), produce no timeouts and differ by
under 1 %, so the defaults do not regress the documented eight-way concurrency. Absolute
latencies are debug-build CPU-hashing numbers and are not comparable to §7.8.

The execution-timeout reaper path has no automated test: the executor is pure SHA-256 and
the minimum request timeout is 1 s, so no payload deterministically outlives its timeout
without injecting a slow executor.

## 8. Change log

### 2026-12-01 — user-facing frontends

- Coordinator serves an embedded browser console at `/`: dark dashboard with pending/total
  counts, task table, node list (GPU name) and a submit form; `/nodes` returns discovered
  nodes. Verified HTTP 200 and live node/task data.
- `scripts/ocn-ui.ps1` (Windows, opens browser) and `scripts/ocn-ui.sh` (Linux) start the
  coordinator and console. Windows launcher verified end to end.
- Android UI rebuilt: card layout, live status/fingerprint, token copy, Start/Stop buttons,
  launcher icon; installed and verified on the POCO device (`Running on port 9100`).

### 2026-12-01 — final packaging and release

- Built release artifacts: Windows portable + setup zips, Android APK, Linux x86_64
  tarball with `install.sh`; `dist/SHA256SUMS.txt` records all hashes.
- Removed stale duplicate AI scripts (`adapter.py`, `model_loader.py`, `rust_adapter.rs`,
  `test_inference.py`) and the untracked `ai/temp` cache; `runtime_service.py` is the only
  adapter and loads the original weights, verified against the model manifest SHA-256.
- Game SDK demo at game scale: 200 agents, local 4 ms, remote 77 ms (loopback).
- Honest limitation: no in-game (Genshin/HoYoPlay) hook exists; the SDK is library-level.

### 2026-12-01 — real TTM, GPU probe, relay, Game SDK, installer

- **Mind**: `runtime_service.py` now runs a real TinyTimeMixer forward pass through
  `granite-tsfm` (config + `model/model.safetensors`, 512 → 96 points). Verified 12.6 ms
  per prediction and the previously ignored Rust integration test now passes locally.
- **GPU**: `probe` detects the RTX 4050 (6141 MiB) via `nvidia-smi`; heartbeats add a `gpu`
  capability; the TTM runtime selects `cuda` when the PyTorch build supports it (installed
  torch is CPU-only, so compute remains on CPU).
- **Relay**: `ocn-compute relay --listen --target` forwards QUIC datagrams per client;
  verified 89 ms round trip. Fixed a crash on ICMP port-unreachable.
- **Game SDK**: `GameSdk` with deadline, verification and mandatory local fallback;
  `game` demo verified local, remote (49 ms) and connect-timeout fallback.
- **Installer/signing**: `package.ps1` emits portable and setup zips; `install.ps1` /
  `uninstall.ps1` tested (exe + docs copied, PATH/uninstall entries); `sign.ps1` wires
  signtool. No MSI and no certificate, so binaries remain unsigned.

### 2026-12-01 — part failover, audit sampling and bench matrix

- `shard`: a failed part now retries the next candidate (`OCN_SHARD_RETRY`) instead of
  aborting; checkpoint stays authoritative. Verified with a dead first peer: part 0
  retried and the batch completed `verified_parts=2 merged_verified=true`.
- `audit`: added `--samples` and `--quorum`; reports per-node distinct results, total
  samples, majority votes and quorum. Verified 2 nodes × 3 samples → 6/6 equal, quorum 1.00.
- `bench`: now accepts repeated `--payload-file`/`--peer` and prints one
  `OCN_BENCH_ROW` per payload × node plus `OCN_BENCH_MATRIX`; measured 2 payloads × 2 nodes.
- Documented the hardware-blocked items separately (second Windows PC, native Linux).

### 2026-12-01 — Android APK installed and validated

- Installed `app-debug.apk` on the POCO device (`Success`), after rebuilding `libocn_core.so`
  with the `android-jni` feature and moving the service start ahead of the JNI demo call.
- Node status: `{"ok":true,"node_id":"android-node-01","port":9100}` with a generated
  fingerprint; foreground service survives HOME/background.
- Windows→APK pass (15.3 ms connect), WSL→APK pass (34.0 ms), 10/10 repeated submissions.
- `am force-stop` → rejected, relaunch → pass (14.4 ms).
- 3-node audit (Windows + WSL + APK) 3/3 equal; 3-node shard `verified_parts=3`.
- Filled the missing Linux→Windows timing (36.2 ms connect) in the compatibility matrix.

### 2026-12-01 — stability loops, persistent seeds and audit

- Windows↔Windows: 20/20 submissions across two independent processes.
- Linux↔Linux (two WSL processes): 20/20.
- Windows↔Linux: 10/10 each direction.
- `fabric_seeds.json` persists explicit and learned peers; `--fabric-port` allows WSL to
  use 53531 while Windows keeps 53530 under mirrored networking. Restarted WSL/Windows
  nodes rediscovered each other without seed flags (registry evidence).
- `TaskCheckpoint` moved into `ocn-compute`; `shard --checkpoint` regression:
  `verified_parts=2` then `skipped_parts=2 merged_verified=true`.
- New `audit` command: same payload on N nodes, reports agreement/majority. Verified 3/3
  equal across Windows and Linux nodes for `npc_ai`.
- Android: refreshed JNI libraries and a foreground service; APK builds, but MIUI
  `INSTALL_FAILED_USER_RESTRICTED` still blocks installation.

### 2026-12-01 — three-platform compatibility matrix

- Windows, WSL Ubuntu and Android instances ran as independent nodes; WSL2 was switched to
  mirrored networking so it shares the Windows tether interface.
- 9/9 directed combinations passed with real QUIC, B-2 authentication and result
  re-hashing; Windows↔WSL uses `127.0.0.1`, external nodes use `10.130.231.66`.
- A 6-agent `npc_ai` batch was split into 3 parts across Windows, WSL and Android
  (`verified_parts=3`, `merged_verified=true`).
- Node exit/recovery passed for all three platforms; three concurrent cross-platform
  submissions passed.
- Discovery limitation recorded: WSL cannot bind fabric UDP 53530 under mirrored mode
  (`EADDRINUSE`), so the matrix uses explicit endpoints; `shard --peer` was added.
- Full details: [docs/COMPATIBILITY_MATRIX.md](docs/COMPATIBILITY_MATRIX.md).

### 2026-12-01 — coordinator HTTP API and Linux CI

- `coordinator --api-bind/--api-token`: HTTP/JSON control API (`/health`, `/tasks`,
  `/tasks/<id>`, `POST /tasks`). Verified: health, 201 submit, 409 duplicate, 401 without
  token, and the task reached `completed` through the coordinator.
- CI now runs the workspace tests and release build on both `windows-latest` and
  `ubuntu-latest`, giving the first automated Linux build/test signal.
- No new dependencies: the HTTP parser is a small in-tree implementation.

### 2026-12-01 — lease fencing, discovery probe and benchmark

- `TaskQueue`: `lease_generation` increments on every lease; `complete_with_generation` /
  `fail_with_generation` reject stale results (`OCN_QUEUE_FENCED`). Unit test covers an
  expired lease re-leased by another worker.
- Discovery sends a probe heartbeat; peers learn the source address and answer with unicast
  heartbeats. Verified to be interface-dependent; `--fabric-peer` remains authoritative.
- New `bench` command: local vs remote medians for an `npc_ai` payload. First measurement:
  local 0.013 ms, remote 0.967 ms, speedup 0.01 (network-dominated, no speedup claim).
- Added Linux milestones to §9 (build, Linux↔Android, Linux↔Windows, Linux↔Linux).
- Repaired double-encoded UTF-8 characters in this document.

### 2026-12-01 — fabric seed peers, coordinator and shard checkpoints

- `--fabric-peer <ip>:53530` makes the server send every heartbeat to explicit peers as
  well as the multicast group. Verified with Wi-Fi disabled: the Windows client discovered
  `android-srv` at `10.130.231.139` over USB tether (connect 13.1 ms, task 3.5 ms).
- `ocn-compute coordinator`: long-running scheduler loop that rediscovers nodes, runs N
  workers and reports cycles. Verified with three queued tasks: all completed, `pending=0`
  across repeated idle cycles.
- `shard --checkpoint`: completed parts are persisted and verified on resume. Verified:
  first run `verified_parts=2 skipped_parts=0`; second run `nodes=0 verified_parts=0
  skipped_parts=2 merged_verified=true`.
- Repository: Android Gradle/APK build output is no longer tracked (13 Android source and
  prebuilt files remain).

### 2026-12-01 — bidirectional Windows ↔ Android validation

- Rebuilt the arm64 CLI against wire v2 and verified both roles on the same binary.
- Windows → Android: connect 12.9 ms, `small` 3.1 ms. Android → Windows: connect 23.1 ms,
  `small` 4.3 ms. Simultaneous submissions succeeded in both directions.
- Both servers restarted with unchanged fingerprints and both clients reconnected.
- Noted limitation: fabric multicast over USB tether is one-way (Android sees Windows,
  Windows does not see Android), so restart checks used explicit endpoints.
- Added **Game Compute SDK** to §9 as a long-term item; no game workload is implemented.

### 2026-12-01 — repository wrap-up

- Untracked Android Gradle caches, APK intermediates and captured log files; `.gitignore`
  now covers `/android/.gradle/`, `/android/app/build/`, `*.log` and the old root logs.
- Removed accidental shell-redirect artifacts from the repository root.
- `Cargo.lock` is now tracked (this is a binary workspace).
- Added `LICENSE` (MIT), `.github/workflows/ci.yml` (tests + release build on
  `windows-latest`) and `scripts/package.ps1` (portable zip, not an installer).
- README documents packaging, CI, licence and the current milestone table.
- No behaviour changes in this commit.

### 2026-12-01 — Resource admission, sharding and result verification

- `TaskServer::with_resource_strategy`: `ResourceManager` now gates execution with a host
  snapshot; rejections use the new `RESOURCE_EXHAUSTED (11)` code. CLI exposes
  `--max-cpu-percent` (98) and `--max-ram-percent` (95); battery/temperature are permissive
  placeholders on desktop.
- `npc_ai`: `split_request`, `merge_results` and `verify` (local BFS re-computation).
- `ocn-compute shard`: splits a batch across ranked nodes, verifies each part locally,
  merges in order and verifies the merged result against a full local run.
- `drain` now re-verifies `npc_ai` results and treats a mismatch as a failed attempt.
- Verified: two nodes handled 2 shards (`verified_parts=2`, `merged_verified=true`,
  distances `[4,0,4,2]`); a server started with `--max-ram-percent 1` rejected a task with
  `error_code=11` and `High RAM usage: 83.2% (limit: 1.0%)`.

### 2026-11-30 — Predictive load (EWMA) and queue dependencies

- `ocn-core/src/fabric.rs`: `NodeRecord.cpu_load_ewma_pct` updated on every heartbeat
  (alpha 0.3); `predicted_load()` and `peer_score_with()` let callers rank with the smoothed
  estimate. Without history the latest sample is used.
- `ocn-node/src/bin/ocn-compute.rs`: both client discovery and `drain` re-rank candidates
  with the persisted registry's EWMA when `registry.json` exists.
- `ocn-compute/src/queue.rs`: `depends_on` + `next_ready` only releases a task once every
  dependency is `Completed`; `enqueue --depends-on` (repeatable) exposes it.
- Verified: a priority-9 child waited for a priority-1 parent; two nodes reported
  `load=30/24` and `ewma=26/26` in `registry.json`.

### 2026-11-30 — Concurrent drain workers and the `npc_ai` workload

- `ocn-compute drain --workers N`: discovery happens once, then N workers share the queue
  through an async mutex; each worker leases, executes and records its own task.
- New workload kind `16 = npc_ai`: deterministic BFS pathfinding over a JSON grid, with
  input validation and a re-computable result. `TaskType::NpcAi` dispatches through
  `runtime::execute_task`.
- `enqueue --payload-file` accepts binary or quote-sensitive payloads.
- Verified: 6 tasks drained by 3 workers in priority order with `pending=0`; an `npc_ai`
  task executed through the queue; a loopback test asserts the distances result.
- Remaining: server-side queue, retry across discovery failures, GPU probe.

### 2026-11-30 — Queue backoff and CPU-load-aware ranking

- `ocn-compute/src/queue.rs`: failed attempts now set `available_at_unix_ms` with
  exponential backoff (2 s, 4 s, 8 s, ... capped at 60 s); `next_ready` respects it.
- `ocn-core/src/fabric.rs`: CPU load is measured from `GetSystemTimes` deltas on Windows
  and `/proc/stat` on Linux/Android; `peer_score` applies a load factor (unknown load is
  treated as 75 %, not idle).
- Verified: a failed task skipped an immediate drain and retried after the backoff; two
  nodes reported `cpu_load_pct` in `registry.json`.
- Concurrent drain workers and a server-side queue are still pending.

### 2026-11-30 — MS-Task-Queue: persistent queue and drain loop

- `ocn-compute/src/queue.rs`: `TaskQueue` / `QueuedTask` with priority ordering
  (priority, creation time, task id), leases with expiry, retry until `max_attempts`,
  completion/failure states and JSON persistence.
- `ocn-compute` now depends on `serde_json` (already in the workspace lock).
- `ocn-compute enqueue` adds tasks; `ocn-compute drain` leases the next ready task,
  discovers a paired node, submits it, and records the result, retrying on failure.
- Verified locally: three tasks drained in priority order 9 -> 5 -> 1 with `pending=0`;
  with no server online a task retried three times and finished `failed` with `attempts=3`.
- Missing: retry backoff, concurrent workers, and a server-side queue.

### 2026-11-30 — MS-Compute-Fabric: candidate ranking and failover

- `ocn-core/src/fabric.rs`: `peer_score` ranks by available memory, then CPU cores.
- `ocn-node/src/bin/ocn-compute.rs`: discovery now collects all paired candidates (one
  extra second after the first heartbeat), prints `OCN_PEER_CANDIDATE`, sorts them and
  tries each in order; fingerprints are still taken from `peers.json`.
- Verified locally with two nodes: both candidates listed, deterministic selection, and
  after stopping the preferred node the client selected the remaining node and executed a
  task. Connect failures move to the next candidate.
- A persistent task queue and server-side preemption are still pending.

### 2026-11-30 — MS-Compute-Fabric: client auto-selection

- `FabricHeartbeat` now carries `listen_port` and `listen_addr`; clients resolve the
  endpoint from the advertised address, or from the datagram source IP when the server
  binds an unspecified host.
- `ocn-compute client` accepts omitting `--server`, `--server-node-id` and
  `--server-fingerprint` together: it waits for heartbeats (`--discover-timeout-secs`,
  default 10) and selects the first node that is already paired and advertises
  `workload:batch_hash`. Fingerprints still come from `peers.json`, never from the
  heartbeat.
- Verified locally: explicit pairing run, then a fully argument-free client run selected
  `192.168.68.118:19700` and executed a task; an unpaired client skipped the node and
  failed with a clear timeout message.
- Scheduler/queue integration and multi-node selection policy are still pending.

### 2026-11-30 — MS-Compute-Fabric: heartbeat transport

- `ocn-core/src/fabric.rs`: `FabricHeartbeat`, multicast socket (`239.255.42.99:53530`,
  `SO_REUSEADDR`), `send_heartbeat` / `recv_heartbeat`.
- `ocn-node/src/bin/ocn-compute.rs`: the server advertises every 5 s, records peers,
  prints `OCN_FABRIC_READY` / `OCN_PEER_ONLINE` / `OCN_PEER_OFFLINE`, and persists
  `<identity-dir>/registry.json`. Peers silent for 15 s are marked offline.
- Verified locally with two instances: mutual discovery with resources/capabilities,
  offline transition after the timeout, rejoin after restart, registry persisted.
- Heartbeats are unauthenticated LAN advertisements and must not be treated as trust.
  Scheduler integration, queue and preemption are still pending.

### 2026-11-30 — MS-Compute-Fabric: registry and resource snapshot

- `ocn-core/src/fabric.rs`: `ResourceSnapshot::collect` (CPU cores, total/available memory;
  CPU load and GPU presence stay `None` when not measured), `NodeRecord`, `NodeStatus`, and
  a persistent `NodeRegistry` with heartbeat upsert, offline timeout and JSON roundtrip.
- No new dependencies; Windows memory uses `GlobalMemoryStatusEx`, Linux/Android read
  `/proc/meminfo`, so the Android build is unaffected.
- Heartbeat transport, CLI wiring and scheduler integration are still pending.
- Tests: heartbeat transitions (unknown/online/offline/returning), early-timeout guard,
  registry JSON roundtrip, and snapshot sanity.

### 2026-11-30 — MS-Offloadable-Workload: task wire v2

- `ocn-core/src/task_wire.rs`: `TASK_WIRE_VERSION` is 2; requests carry `task_kind: u16`
  (`1 = batch_hash`). v1 request frames still decode as batch_hash; unknown versions keep
  their version so `validate` returns `BadVersion` with the task id intact.
- `ocn-compute/src/workload.rs`: `WorkloadKind` with stable wire ids; unsupported kinds are
  rejected instead of guessed.
- `ocn-compute/src/server.rs`: dispatch by workload kind; unknown kind maps to
  `UNSUPPORTED_TASK` (9). BatchHash behaviour is unchanged.
- Tests: v1 decode compatibility, kind roundtrip, unknown kind rejection, and the existing
  loopback/concurrency suites all pass. No game-specific workload has been implemented yet.

### 2026-11-30 — MS-Node-Management: persistent pairing records

- `ocn-core/src/identity.rs`: `PeerPairing` gains `load`, `save`, `add`, `remove` and
  `peers`; malformed entries are dropped on load; `init_pairing_store` and
  `save_pairing_store` manage the process-global store.
- `ocn-node/src/bin/ocn-compute.rs`: server and client load `<identity-dir>/peers.json`;
  the client records the out-of-band (node id, fingerprint) pair and persists it.
- Verified locally: two consecutive client runs against a local server succeed, and the
  file contains only node ids and fingerprints (no token).
- Registry, heartbeat, resource monitor and reputation remain to be implemented.

### 2026-11-30 — MS-Android-Node (partial) and cross-device evidence

- `ocn-compute` gained an optional `android-jni` feature exposing
  `OcnComputeNode.startServer/stopServer`; the arm64 build runs the real `TaskServer`
  with the normal B-2 handshake.
- Added the Android app shell (`OcnComputeNode.java`, status and token handling in
  `MainActivity`) and rebuilt `libocn_core.so` / `libocn_compute.so`.
- Verified Windows client → Android server over USB tethering: 16/16 tasks, 24.6 ms
  connect, 3,408,040 B in 1000.5 ms. Evidence in
  `artifacts/ms-real-device/android-dual-device-report.json`.
- Documented the Deco Wi-Fi client isolation, the vivo USB-install restriction, and the
  Windows inbound-firewall requirement. APK installation and the Android→Windows
  direction remain unverified; no two-Windows claim is made.

### 2026-11-30 — B-3 auth error codes and CLI exit codes

- `ocn-core/src/messages.rs`: documented `auth_error` codes (0 = none, 1 = invalid
  challenge, 4 = proof mismatch).
- `ocn-core/src/quic.rs`: server `AuthResult` payload is now
  `success:bool + error_code:u8 + message:string`; the client parses the code and fails
  with `Authentication rejected by server (code N): ...`. A rejected connection stays open
  for at most 5 s so the peer can read the result.
- `ocn-node/src/main.rs`: connection failure, auth rejection and missing/unexpected auth
  responses now return an error (process exit code 1) instead of `Ok(())`.
- `red_b3_auth_result_carries_nonzero_error_code` and
  `red_b3_binary_exits_nonzero_after_auth_failure` pass without skips. Full workspace
  suite passes.
- B-2 handshake, TLS pinning, message types and framing unchanged. No Git writes.

### 2026-11-30 — MS-Resource-Isolation

- `ocn-compute/src/server.rs`: replaced the unfinished per-connection/per-node draft with
  three admission layers, shared `Weak`-held per-node buckets, an `AdmissionGuard` that
  owns all three permits, capacity waiting instead of stream resets, and a shared
  `<unauthenticated>` bucket.
- Added `with_max_inflight_per_connection`, `with_max_inflight_per_node`,
  `max_inflight_per_connection`, `max_inflight_per_node` and `active_node_slots`.
- Removed the unused `ConnectionHandle` import, the dead semaphore helpers and the invalid
  `#![allow(doc_less)]` attribute from the draft.
- Added four isolation tests; the `quic_concurrency` suite is now 11 tests.
- `cargo test -p ocn-compute --test quic_concurrency`: 11/11; `--lib`: 37/37;
  `--test quic_loopback`: 7/7.
- No wire protocol, B-2/B-3, TLS, client verification or Android changes. No Git writes.

### 2026-11-27 — same-connection concurrency fix

- `ocn-compute/src/server.rs`: the accept loop no longer awaits the handler inline. Each
  admitted stream runs in its own task, bounded by `Arc<Semaphore>` with
  `with_max_inflight(n)` (default `available_parallelism()`).
- Added `InflightGuard`, an admission permit that keeps the in-flight gauge accurate and is
  moved into a reaper task on execution timeout so detached blocking work stays accounted.
- Added `peak_inflight()` / `max_inflight()` for direct limit testing.
- `ocn-compute/src/deduplication.rs`: added a `broadcast` completion channel,
  `subscribe_completions()`, and read-only `lookup()`. Concurrent duplicates now wait for
  the original and replay its cached result instead of returning `ALREADY_RUNNING`.
- Added `ocn-compute/tests/quic_concurrency.rs` with 7 tests; verified RED on the pre-fix
  accept loop for the 4 discriminating tests, then GREEN.
- `ocn-compute/Cargo.toml`: added `quinn` as a dev-dependency for the stalled-stream helper.
- Wire protocol, B-2 authentication, client verification, B-3, and Android untouched.
- Measured on one host over loopback only: stall 14,797 ms → 0.8 ms, 8 Ã— 4 MiB spread
  4.00 → 1.09, wall 666 → 351 ms. No dual-device claim.
- No Git operations were run.

### 2026-11-27 — concurrency bottleneck review (read-only)

- Traced the single-connection serialization to `ocn-compute/src/server.rs:59-67`.
- Measured it with a throwaway probe outside the repository: a stalled stream blocked a
  sibling task for 14,797 ms; 8 Ã— 4 MiB showed a strictly additive 160→639 ms staircase.
- Logged evidence at `artifacts/ms-real-device/concurrency-probe.log`.
- Documented secondary bottlenecks: dedup cache clone under the mutex, 15 s per-stream
  read blocking the connection, missing admission bound, non-cancellable blocking work,
  unwired `ResourceManager`.
- Designed a minimal fix (spawn per stream + bounded semaphore + owned `TaskStream`) and
  the single-flight dedup change required to keep duplicate semantics, plus nine tests.
- No production code modified. B-2 unchanged, B-3 still paused, no Android changes,
  no Git operations.

### 2026-11-27 — MS-Real-Device (partial)

- Added `ocn-node/src/bin/ocn-compute.rs` with `server` and `client` roles, reusing
  `TaskServer`, `TaskClient`, `QuicConnection`, `QuicTransport`, B-2 auth, and
  `ComputeExecutor`.
- Added scenario suite: small, 256k, 1m, concurrent (8), duplicate, invalid, timeout.
- Added metrics and JSON reporting, environment-based token handling, LAN bind warning,
  and public-fingerprint pairing.
- Added `README.md` and this status document.
- Verified single-device two-process flow and a LAN-interface bind on one host.
- No Android changes. No Git operations. B-2 code unchanged. B-3 untouched.

## 9. Remaining roadmap (2026-12-01)

Ordered by dependency. Items that were partially completed are marked with what exists.
Test policy: Wi-Fi interop and Windows-to-Windows runs are excluded from the current matrix
at the user's request.

1. **Automatic seed exchange** — implemented: explicit and learned peers are persisted to
   `fabric_seeds.json`, discovery probes let peers learn each other, and `--fabric-port`
   lets WSL use a private port under mirrored networking. Verified: WSL and Windows
   rediscovered each other after restart with no seed flags.
2. **Remote queue API hardening** — `coordinator --api-bind/--api-token` now exposes
   `GET /health`, `GET /tasks`, `GET /tasks/<id>` and `POST /tasks`; it is plain HTTP with an
   optional bearer token (no TLS), intended for loopback or a trusted LAN.
3. **Generic checkpoints** — `TaskCheckpoint` lives in `ocn-compute` (parts keyed by index);
   `shard` persists each verified part and resumes from the file, and retries the next node
   on failure. There is no per-workload incremental state, so a single long task still
   cannot checkpoint mid-execution.
4. **Migration** — part-level failover works (a failed part is retried on another node and
   the checkpoint survives), and fencing generations reject stale results. Migrating a
   *running* task with its live state is still not implemented.
5. **Non-deterministic verification** — `audit --samples N --quorum F` repeats the payload
   per node, reports per-node distinct results, majority votes and quorum. Verified 2 nodes
   × 3 samples: 6/6 equal. Weighted/Byzantine consensus is still open.
6. **OCN Mind integration** — `GraniteTTMProvider` now runs the real TTM-R2 forward pass
   through `granite-tsfm` (512-point context → 96-point forecast, `prediction_outputs`),
   verified end to end (12.1 ms inference). `ocn-mind` is still not wired into node
   selection/scoring.
7. **GPU runtime** — `probe` detects the GPU through `nvidia-smi` (RTX 4050, 6141 MiB) and
   nodes advertise a `gpu` capability; the TTM runtime selects CUDA when the PyTorch build
   has it. There is still no CUDA compute backend (installed torch is CPU-only).
8. **P2P / relay** — `ocn-compute relay --listen ... --target ...` forwards QUIC datagrams
   per client endpoint; verified through the relay (89 ms round trip). No DHT, NAT
   hole-punching or automatic relay discovery.
9. **Two-Windows real-device acceptance** — two independent Windows processes on one host
   pass 20/20 submissions and discover each other via fabric; a second physical PC is still
   missing.
10. **Android APK** — installed and validated: foreground service survives backgrounding,
    force-stop/relaunch recovery works, Windows/WSL submissions pass, 3-node audit and shard
    include the APK node. The APK serves only; Android-as-client still uses the CLI binary.
11. **Benchmark matrix** — `bench` now emits one row per payload × node
    (`OCN_BENCH_ROW`/`OCN_BENCH_MATRIX`); measured 2 payloads × 2 nodes on loopback.
    Split/merge overhead and multi-hop topologies are not measured yet.
12. **Formal packaging** — `scripts/package.ps1` now emits a portable zip and a setup zip
    with `install.ps1`/`uninstall.ps1` (per-user install, PATH, uninstall entry) and
    `sign.ps1` (signtool). No MSI (no WiX/Inno) and no certificate, so binaries are unsigned.
13. **Game Compute SDK** — `GameSdk`/`RemoteNpcPlanner` in `ocn-compute/src/game.rs`:
    deadline, result verification and mandatory local fallback; `game` demo verified for
    local, remote and connect-timeout fallback. Game engines still need their own adapter.
14. **Linux node build** — the WSL Ubuntu build is verified and participates in the matrix;
    a native Linux distribution/package and service unit are still missing.
15. **Linux ↔ Android validation** — verified through WSL (mirrored networking).
16. **Linux ↔ Windows validation** — verified through WSL (`127.0.0.1` path).
17. **Linux ↔ Linux validation** — verified with two independent WSL processes.

## 10. Waiting on hardware or a second machine (2026-12-01)

These are implemented and tested on this host; only a second physical machine (or a native
Linux install) can move them to done.

| Item | Current evidence | What is missing |
|---|---|---|
| Second physical Windows | two independent Windows processes, 20/20 submissions, fabric online both ways | a second PC running `ocn-compute server`/`client` |
| Native Linux packaging | WSL Ubuntu build + full Linux↔Linux/Windows/Android matrix | a native Linux host/VM and a `.deb`/service unit |

Android APK, WSL-as-Linux and the same-host Windows pair are tested and are not blocked on
hardware.

## 11. 未了目标 / Open goals (2026-12-01)

### A. 工程未完成（不需要额外硬件）

| 项 | 现状 | 下一步 |
|---|---|---|
| 游戏内接入（Genshin / HoYoPlay） | `GameSdk` 就绪，无引擎侧 hook | 引擎 adapter / mod |
| MSI + 代码签名 | PowerShell 安装器 + `sign.ps1`；无证书 | WiX/Inno + Authenticode 证书 |
| CUDA 计算后端 | 仅探测/广播；torch 为 CPU 版 | CUDA PyTorch + GPU worker |
| 运行中任务迁移 | 分片失败重试 + fencing；无实时迁移 | checkpoint + 双写切换 |
| 加权/拜占庭共识 | 多数票 quorum | 权重与容错模型 |
| Mind 接入调度 | TTM 真实推理，未参与节点打分 | 特征接入 `peer_score` |
| 自动 NAT 穿透 | 手动 `relay` | 打洞与中继自动发现 |
| Android 客户端 UI | APK 只有服务端角色 | 任务提交/查询界面 |
| 自动更新 | 无 | 更新源与版本检查 |
| Linux 包管理器元数据 | tar.gz | `.deb`/`.rpm` + systemd unit |

### B. 需要第二台硬件

| 项 | 阻塞原因 |
|---|---|
| 第二台实体 Windows 验收 | 缺第二台 PC |
| 原生 Linux 安装包验收 | 缺原生 Linux 主机/VM |

### C. 已验证、待产品化

三平台 9 方向矩阵、三节点分片/审计、APK 前台服务、GPU 探测、持久化 seed、checkpoint
恢复、分片失败重试均已验证；产品化缺口集中在 A/B 两表。
