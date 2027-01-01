# AGENTS.md — Using `cells` (Machine / AI Agent Guide)

`cells` is a cross-machine KVM VM and rootless Podman job runner. Clients submit self-contained job bundles (`job.toml` + optional input files); the hub schedules jobs across workers without exposing hostnames to clients.

## Core Rules for Agents Submitting Jobs

1. **Never target a specific worker.** Placement is opaque. Declare `[resources]` and `[requirements]` only.
2. **Default network is offline (`network = "none"`).** Set `network = "internet"` under `[vm]` or `[container]` only if the job genuinely requires outbound Internet access.
3. **Prefer flexible vCPUs and production fallback** for portable suites:
   - Set `[resources].min_vcpus` (e.g. `vcpus = 4`, `min_vcpus = 2`) so jobs get full speed on larger workers and clamp cleanly on small fallback hosts.
   - Set `[requirements].avoid_production = "prefer"` so production hosts are avoided while any non-production worker is online, and used only as a fallback when none are reachable.
4. **Keep bundles self-contained.** No host SSH, host HTTP callbacks, `-fw_cfg`, or absolute paths. All input paths in `job.toml` must be relative to the bundle directory with no `..` and no escaping symlinks.
5. **Use `submit-batch` for DAGs.** Submitting dependent jobs together validates `after` / `needs_outputs` atomically and deduplicates shared blobs once.

## Minimal `job.toml` Templates

### VM job (`runtime = "vm"`)

```toml
[job]
project = "myproj"
timeout_sec = 3600

[resources]
vcpus = 4
min_vcpus = 2
memory_mb = 4096
disk_gb = 16

[requirements]
runtime = "vm"
need = ["kvm"]
avoid_production = "prefer"

[image]
from = "cache:myproj/ubuntu-26.04"      # or bundle-local "inputs/disk.qcow2"

[vm]
user_data = "inputs/user-data.yaml"     # OR seed_iso = "inputs/seed.iso" (mutually exclusive)
# inputs_iso = "inputs/inputs.iso"      # mounted in guest as LABEL=JOB_INPUTS
network = "none"                        # "none" | "internet"
firmware = "bios"                       # "bios" | "uefi"

[outputs]
enabled = false                         # true -> guest tars to /dev/virtio-ports/job.outputs

# [cache]
# publish = "myproj/built-layer"        # published only on exit 0
# keep_layers = true                    # true = thin qcow2 delta; false = flattened qcow2
```

**VM guest contract:**
- Write logs and final sentinel `CELLS_JOB_EXIT=<int>` to `/dev/virtio-ports/job.log` (fallback: serial console).
- If `[outputs].enabled = true`, write a tar stream to `/dev/virtio-ports/job.outputs` **before** printing `CELLS_JOB_EXIT=0`.
- Power off cleanly (`systemctl poweroff`). Multi-boot inside the guest is supported (`-no-reboot` is never passed).
- If `[cache].publish` is set, clean cloud-init / per-job markers (`cloud-init clean`) before poweroff.

### Container job (`runtime = "container"`)

```toml
[job]
project = "myproj"
timeout_sec = 1800

[resources]
vcpus = 4
min_vcpus = 2
memory_mb = 4096
disk_gb = 8

[requirements]
runtime = "container"
need = ["podman"]
avoid_production = "prefer"

[image]
from = "oci:docker.io/library/debian:13"  # or "cache:<name>" or "inputs/image.tar"

[container]
command = ["/bin/bash", "/run/job/inputs/run.sh"]
workdir = "/work"
env = { CI = "1" }
inputs_tar = "inputs/inputs.tar"          # extracted read-only at /run/job/inputs
network = "none"                          # "none" | "internet"

[outputs]
enabled = true                            # contents of /job/artifacts packed on exit 0
```

**Container guest contract:**
- Standard UNIX exit code (`0` = succeeded, non-zero = failed; no sentinel needed).
- Stdout/stderr streams directly to `job.log`.
- Read inputs from `/run/job/inputs` (read-only); parent outputs from `needs_outputs` appear at `/run/job/inputs/needs/<parent-id>/`.
- Write artifacts to `/job/artifacts` when `[outputs].enabled = true`.

## CLI Commands & Client Connection

- Local hub: connects to `CELLS_SOCKET` (default `/run/cells/cells.sock`).
- Remote client: forwards over SSH to `CELLS_SSH` (or `ssh_host` in `~/.config/cells/client.toml`) with automatic `ControlMaster` multiplexing and retry on exit `255`.

| Command | Purpose |
|---|---|
| `cells submit <dir> --follow` | Upload missing blobs, submit, stream `job.log`, exit `0` iff `succeeded` |
| `cells submit <dir> --wait --json` | Submit, wait for terminal state, exit `0` iff `succeeded` |
| `cells submit-batch <d1> <d2> --wait` | Atomic DAG submit and wait |
| `cells status [id] --json` | Machine-readable status (`state`, `host`, `exit_code`, `reason`, `preemptions`) |
| `cells logs [-f] [--console\|--stderr] <id>` | Inspect logs |
| `cells outputs <id> <dest-dir>` | Extract collected outputs (path-traversal safe) |
| `cells cancel <id>` | Cancel queued or running job |
| `cells workers --json` | Inspect fleet state, memory/disk headroom, active jobs |
| `cells cache ls --json` | List cached image refs and layer sizes |
| `cells cache import <name> <qcow2>` | Import a base qcow2 into the hub cache |
| `cells cache gc [--max-gb N]` | Reclaim unreferenced layers and stale blobs |

## Running the Test Suite (Maintaining `cells`)

```bash
python3 -m unittest discover -s tests -v
```

Code is pure Python 3.12+ standard library (`cells/`). Do not add third-party runtime dependencies. Keep worker hosts passive (never require `cells` to be installed on workers).
