# cells

**Cross-machine KVM virtual machine and rootless Podman job runner — single hub, zero worker daemons, Python 3.12+ standard library only.**

`cells` dispatches self-contained VM and container batch jobs across a fleet of Linux machines (servers, desktops, laptops) over SSH. Workers stay completely passive: no agent daemon, no heartbeat polling, no third-party runtime dependencies, and automatic battery / off-LAN preemption for laptops via unprivileged system D-Bus.

## Features

- **Zero worker daemons & zero idle wakeups:** Only the central hub initiates SSH/rsync traffic, and only when jobs are queued or running.
- **Two runtimes, one scheduler:**
  - **KVM virtual machines** (`runtime = "vm"`): QEMU/KVM with virtio disks, BIOS or UEFI (OVMF), cloud-init (`user_data` or `seed_iso`), read-only `inputs.iso`, `virtio-serial` log and tar-output channels, and multi-boot support.
  - **Rootless Podman containers** (`runtime = "container"`): runs inside the same transient `systemd-run --user` cgroup unit with `CPUQuota`, memory bounds, read-only `/run/job/inputs`, `/job/artifacts`, and OCI image caching.
- **Least privilege & default-deny network:** Jobs run as an unprivileged `cells` system user (never `root`). Guests default to `network = "none"` (`-nic none` / `--network=none`); Internet access is opt-in per job.
- **Event-driven laptop policy without root:** Watches `org.freedesktop.UPower` (battery) and `org.freedesktop.NetworkManager` (home gateway/subnet/connection) over system D-Bus inside each job's transient unit. Unplugging a laptop preempts the job within seconds and requeues it onto another host.
- **Committed-RAM admission & flexible vCPU fallback:** Accounts for lazy QEMU memory faulting (`effective_mem_available`), enforces host memory/disk reserves, supports `min_vcpus` clamping on smaller fallback hosts, and supports `avoid_production = "prefer"` so production servers stay untouched unless all non-production workers are offline.
- **Content-addressed image cache & DAGs:** Deduplicated input blobs, layered qcow2 (relative backing chains) and OCI archive caching, ref-counted LRU garbage collection, atomic `submit-batch` DAG validation, `after` dependencies, and `needs_outputs` artifact passing.
- **Read-only mobile-friendly web monitor:** Built-in responsive web UI served over a separate Unix socket (`/run/cells/web.sock`) with live worker gauges, 24 h telemetry sparklines, swimlane timeline, cell cards, live log viewer, and image cache explorer.

## Documentation

| Document | Audience | Contents |
|---|---|---|
| [`AGENTS.md`](AGENTS.md) | AI agents / scripts | Compact operational guide, exact `job.toml` schema, CLI commands, and pitfalls |
| [`docs/manifest.md`](docs/manifest.md) | Humans & agents | Complete `job.toml` reference, VM and container guest contracts, DAGs, caching |
| [`docs/deployment.md`](docs/deployment.md) | Operators | Hub installation, passive worker setup, systemd, nginx web UI, security hardening |
| [`docs/spec.md`](docs/spec.md) | Maintainers | Full architecture, admission math, D-Bus watchers, state machine, and cache GC spec |
| [`examples/`](examples/) | Everyone | Sample `hosts.toml`, `cells.service`, `nginx-cells.conf`, `client.toml`, VM & container jobs |

## Requirements

- **Hub:** Linux with Python 3.12+, `systemd`, `openssh-client`, `rsync`, `qemu-img`, `genisoimage` (or `mkisofs`). No virtualenv or PyPI packages required.
- **Workers:** Linux with `sshd`, `systemd` (user lingering), `python3`, `rsync`, `glib2` (`gdbus`, for battery/LAN policy), plus `qemu-system-x86_64` + `qemu-img` + `/dev/kvm` (for VM jobs) and/or rootless `podman` (for container jobs).
- **Clients:** Python 3.12+ and `openssh-client` (if submitting remotely over SSH).

## Quickstart

### 1. Install the hub

```bash
git clone https://github.com/jprupp/cells.git
cd cells
cp examples/hosts.toml /tmp/hosts.toml
# Edit /tmp/hosts.toml with your worker hostnames, capabilities, and resource limits
sudo scripts/cells-hub-install --hosts /tmp/hosts.toml --user "$USER"
```

The installer creates the `cells` system user, generates `/var/lib/cells/.ssh/id_ed25519`, installs code to `/opt/cells`, creates `/srv/cells`, and enables `cells.service`. It prints the hub's SSH public key.

### 2. Prepare each passive worker

On every remote worker host (no `cells` code installation required):

```bash
sudo scripts/cells-worker-setup --pubkey "ssh-ed25519 AAAA... cells@hub"
```

Seed the worker host keys into `/var/lib/cells/.ssh/known_hosts` on the hub (see [`docs/deployment.md`](docs/deployment.md)).

### 3. Install the CLI on client machines

Either run directly from a checkout (`bin/cells`) or install via `pip`/`pipx`:

```bash
pip install --user .          # installs `cells` and `cells-daemon`
# Or symlink directly:
ln -sfn "$PWD/bin/cells" ~/.local/bin/cells
```

On the hub host itself (with your user in group `cells`), `cells` connects directly to `/run/cells/cells.sock`.

On remote machines, configure the SSH target once via `~/.config/cells/client.toml`:

```toml
ssh_host = "your-hub-hostname"
```

(Or set `CELLS_SSH=your-hub-hostname` in your environment.) Remote CLI calls automatically multiplex over an SSH `ControlMaster` socket (`~/.cache/cells/ssh-%C.sock`) with retry on transient SSH resets.

### 4. Run a job

```bash
# Verify fleet workers
cells workers

# Run the example rootless container job
cells submit examples/container-job --follow

# Import a cloud base image and run the example VM job
cells cache import ubuntu/26.04 /path/to/ubuntu-26.04-server-cloudimg-amd64.img
cells submit examples/vm-job --follow
```

### 5. Web monitoring UI (optional)

`cells.service` serves a built-in read-only responsive dashboard on `/run/cells/web.sock` (`0660 cells:www-data`, rejecting all mutating HTTP methods). Put it behind an authenticated reverse proxy using [`examples/nginx-cells.conf`](examples/nginx-cells.conf), or preview locally over SSH:

```bash
ssh -N -L 127.0.0.1:8088:/run/cells/web.sock your-hub
# Open http://127.0.0.1:8088/
```

See [`docs/deployment.md`](docs/deployment.md#6-read-only-web-monitoring-ui) for full reverse-proxy and permission setup.

## CLI Summary

```text
cells submit <bundle-dir> [--job-id ID] [--wait] [--follow|-f] [--json]
cells submit-batch <dir1> <dir2> ... [--wait] [--json]
cells status [job-id] [--state STATE] [--json]
cells logs [-f] [--console|--stderr] <job-id>
cells outputs <job-id> <dest-dir>
cells cancel <job-id>
cells workers [--json]
cells worker pause <host> [--drain | --hard]
cells worker resume <host>
cells cache ls [--json]
cells cache import <name> <qcow2-path>
cells cache gc [--max-gb N]
cells cache rm <name>
```

## Testing

All tests use Python's stdlib `unittest` and require no network, root access, or live VMs:

```bash
python3 -m unittest discover -s tests -v
```

## License

[MIT](LICENSE)
