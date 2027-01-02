# Cells Architecture & Engineering Specification

This document describes the internal design, invariants, scheduling math, D-Bus preemption protocol, and cache layout of `cells`.

## 1. Core Invariants

1. **Single active hub.** Only the central `cells.daemon` initiates SSH/rsync traffic. Workers run no `cells` daemon, emit no heartbeats, and experience zero idle wakeups.
2. **Zero `cells` software installed on workers.** Workers require only standard Linux tools (`sshd`, `systemd`, `python3`, `rsync`, `glib2`, plus QEMU/KVM and/or rootless Podman) and a dedicated unprivileged `cells` system user.
3. **Opaque placement.** Clients declare resource and capability requirements and DAG dependencies — never hostnames.
4. **Least privilege & default-deny network.** Jobs never run as `root` or as a human user. Guest network defaults to `"none"`.
5. **Event-driven laptop policy without root.** Battery (`org.freedesktop.UPower`) and network changes (`org.freedesktop.NetworkManager`) are watched over the system D-Bus without root inside each job's ephemeral transient unit — never via `ConditionACPower=true` (which does not stop running units and is ignored on scopes).
6. **Backup-safe worker spools.** Worker spools live at `~cells/.cache/cells` with a standard `CACHEDIR.TAG`.

## 2. Architecture

```mermaid
flowchart TB
  subgraph clients [Clients]
    CLI["cells CLI"]
  end
  subgraph hub [Hub: cells.service as user cells]
    SOCK["/run/cells/cells.sock (0660 cells:cells)"]
    WSOCK["/run/cells/web.sock (0660 cells:www-data, read-only)"]
    DB[(/srv/cells/state/cells.db)]
    BLOBS["/srv/cells/blobs/<sha256>"]
    STORE["/srv/cells/store/<job-id>/"]
    CACHE["/srv/cells/cache/images/<sha256>.{qcow2,oci.tar}"]
    DAEMON["cells.daemon (Python 3.12+ stdlib)"]
  end
  subgraph workers [Passive Workers: user cells + KVM / Podman]
    Wl["hub (local transport)"]
    Wd["desktop (ssh cells@desktop)"]
    Wx["laptop (ssh cells@laptop, D-Bus battery/LAN watch)"]
  end
  CLI -->|"local Unix socket or SSH ControlMaster"| SOCK
  SOCK --> DAEMON
  WSOCK --> DAEMON
  DAEMON --> DB
  DAEMON --> BLOBS
  DAEMON --> STORE
  DAEMON --> CACHE
  DAEMON -->|local systemd-run --user| Wl
  DAEMON -->|SSH + rsync --sparse| Wd
  DAEMON -->|SSH + rsync --sparse| Wx
```

### Runtime Layout on the Hub (`/srv/cells/`, `0750 cells:cells`)

- `state/cells.db` — SQLite (WAL mode, `foreign_keys = ON`): jobs, DAG edges, blobs, image layers/refs, worker pause flags, and 24 h `worker_samples`.
- `blobs/<sha256>` — immutable content-addressed input files.
- `store/<job-id>/` — `job.toml`, `job.log`, `console.log`, `qemu.stderr`, `outputs/`.
- `cache/images/<sha256>.{qcow2,oci.tar}` — flat content-addressed cache; qcow2 backing refs are always relative (`-b <parent_sha256>.qcow2`).
- `staging/` — temporary ISO/tar/overlay staging (auto-cleaned).

## 3. Event-Driven Laptop Policy via System D-Bus (No Root)

Before placement (in the probe) and immediately before spawning QEMU or Podman inside `runner.py`:

1. **Battery (`stop_on_battery = true`):**
   `busctl --system get-property org.freedesktop.UPower /org/freedesktop/UPower org.freedesktop.UPower OnBattery`
   If `b true`: refuse placement or write `preempted:battery` to `runner.state` and exit `75`.
2. **Home network (`allowed_gateways` / `allowed_subnets` / `allowed_connections`):**
   Query `org.freedesktop.NetworkManager` `State` (`>= 60`), `PrimaryConnection`, `Connection.Active.{Id,Uuid,Ip4Config}`, and `IP4Config.{Gateway,AddressData}`. Verify all configured constraints; on mismatch write `preempted:off_lan` and exit `75`.

While the workload runs, `runner.py` attaches non-blocking `gdbus monitor --system` subprocesses to UPower and NetworkManager inside the same transient systemd unit. On `OnBattery=true` or network violation, `runner.py` writes `preempted:*`, terminates the workload (`SIGTERM`, then `SIGKILL` after 5 s), and exits `75`.

## 4. Scheduler & Admission Accounting

### On-Demand Probing

Hosts are probed only when at least one queued job has all `after` predecessors `succeeded`, or when active jobs need supervision. Unreachable hosts enter exponential backoff up to 120 s.

### Committed-RAM Accounting

Because QEMU allocates guest RAM lazily, `MemAvailable` alone overcommits rapid back-to-back launches. For each candidate host:

```text
unfaulted_mb     = sum(max(0, active.memory_mb - active.current_mem_mb) for active on host)
effective_mem_mb = probe.mem_available_mb - unfaulted_mb
```

A host admits a job iff:
1. Not paused and probe succeeded.
2. Host capabilities cover `requirements.need`.
3. Production policy satisfied (`avoid_production = true` forbids `avoid_production_ok = false`; `"prefer"` allows fallback only when zero `avoid_production_ok = true` hosts are online and eligible).
4. Battery and network policies pass.
5. `len(active) < host.max_jobs`.
6. `host.max_vcpus - sum(active.vcpus) >= job.effective_min_vcpus` (launched with `min(job.vcpus, avail_vcpus)`).
7. `sum(active.memory_mb) + job.memory_mb <= host.max_memory_mb`.
8. `effective_mem_mb >= job.memory_mb + host.reserve_mem_mb`.
9. `probe.spool_free_gb >= job.disk_gb + host.reserve_disk_gb`.

Scoring favors higher `placement_weight`, warm local image cache (`+25`), higher `effective_mem_mb`, lower `cpu_pressure_avg60` (from `/proc/pressure/cpu`, falling back to `load1`), and penalizes clamped vCPUs (`-100`).

### Detached Transient Units & Crash Recovery

Every job launches as a detached transient user `.service` (`systemd-run --user --unit=cells-job-<id>` with `MemoryHigh`, `MemoryMax`, `MemorySwapMax`, `CPUWeight`, `OOMScoreAdjust`, `OOMPolicy=kill`, `KillMode=control-group`, and `CPUQuota` for containers).

Because units are detached from SSH, restarting `cells.service` on the hub does not kill active workloads. On startup, `CellsDaemon.reconcile()` re-attaches to running units, collects finished ones, and requeues vanished units.

## 5. Image Cache & Ref-Counted GC

- **Staging:** Walks `image_layers(sha256, parent_sha256)` from root base to target layer, transferring missing layers via `rsync --sparse --partial` under a per-image `flock` lock and verifying SHA-256 before atomic rename.
- **Publishing:** Only on exit `0`. VM overlays either rebase to a relative `<base_sha256>.qcow2` (`keep_layers = true`) or flatten via `qemu-img convert` (`keep_layers = false`). Containers commit and save an OCI archive.
- **Garbage collection (`cells cache gc`):** Fixed-point ref-counted LRU eviction deletes a layer only when no `image_refs` row points to it, no remaining layer has it as `parent_sha256`, and no non-terminal job references it or any descendant. Stale unreferenced blobs in `blobs/` are pruned in the same pass.

## 6. HTTP-over-Unix-Socket API

- **Control socket (`/run/cells/cells.sock`, `0660 cells:cells`):** Full read/write API (blob upload/dedup, `submit`, `submit-batch`, `cancel`, `worker pause/resume`, `cache import/gc/rm`, plus all read endpoints).
- **Web socket (`/run/cells/web.sock`, `0660 cells:www-data`):** Serves static UI (`/`, `/app.css`, `/app.js`) and read-only telemetry endpoints (`GET /v1/overview`, `/v1/jobs`, `/v1/jobs/<id>`, `/v1/jobs/<id>/logs`, `/v1/workers`, `/v1/cache`); all mutating HTTP methods return `405`.
