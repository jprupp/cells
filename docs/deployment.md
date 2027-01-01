# Deployment Guide

`cells` uses one central hub running `cells.service` and zero-daemon passive workers reachable over SSH (plus an optional local worker on the hub itself).

## 1. Host Packages

### Hub
- Python 3.12+
- `systemd`, `openssh-client`, `rsync`
- `qemu-utils` (`qemu-img`) and `genisoimage` (Ubuntu/Debian) or `qemu-img` and `genisoimage` (Fedora)

### Workers
- `sshd`, `systemd` (with user lingering), `python3`, `rsync`, `glib2` (`gdbus`)
- For VM jobs: `qemu-system-x86_64`, `qemu-img`, `/dev/kvm`, optional OVMF (`ovmf` / `edk2-ovmf`) for `firmware = "uefi"`
- For container jobs: `podman` (rootless, with `/etc/subuid` and `/etc/subgid` configured)

## 2. Configure the Fleet (`hosts.toml`)

Start from [`examples/hosts.toml`](../examples/hosts.toml). Each `[[hosts]]` table defines one worker:

| Field | Required | Description |
|---|---|---|
| `name` | yes | Unique host identifier |
| `transport` | yes | `"ssh"` or `"local"` |
| `ssh_host` | if `ssh` | DNS name or IPv4 address reachable by the `cells` user on the hub (note: system user `cells` does not read your personal `~/.ssh/config`) |
| `user` | no | Remote SSH username (default `"cells"`) |
| `spool` | no | Remote spool directory (default `"~/.cache/cells"`) |
| `capabilities` | no | List of capabilities, e.g. `["kvm", "podman"]` |
| `placement_weight` | no | Higher weights are preferred (default `50`) |
| `max_jobs` | no | Concurrent jobs cap (default `1`) |
| `max_vcpus` | no | Concurrent vCPU cap (default `4`) |
| `max_memory_mb` | no | Sum of committed guest RAM cap (default `8192`) |
| `reserve_mem_mb` | no | Host `MemAvailable` reserve floor (default `4096`) |
| `reserve_disk_gb` | no | Spool free-space reserve floor (default `20`) |
| `avoid_production_ok` | no | `true` for normal workers; `false` for production hosts (default `true`) |
| `stop_on_battery` | no | `true` for laptops (watches UPower over system D-Bus) |
| `allowed_gateways` | no | Allowed IPv4 gateways via NetworkManager (e.g. `["192.0.2.1"]`) |
| `allowed_subnets` | no | Allowed IPv4 CIDRs via NetworkManager (e.g. `["192.0.2.0/24"]`) |
| `allowed_connections` | no | Allowed NetworkManager connection UUIDs or names |
| `cgroup_cpu_weight` | no | Systemd `CPUWeight` (default `30`) |
| `cgroup_swap_max_mb` | no | Systemd `MemorySwapMax` in MiB (default `1024`) |
| `oom_score_adj` | no | Systemd `OOMScoreAdjust` (default `900`) |
| `preempt_below_mem_mb` | no | Dynamic low-memory yield threshold in MiB (default `0` = off). When host `MemAvailable` drops below this floor mid-run, `runner.py` cleanly preempts and requeues the job (`preempted:low_memory`) before desktop/swap thrashing occurs. |

## 3. Install the Hub

```bash
sudo scripts/cells-hub-install --hosts /path/to/your-hosts.toml --user "$USER"
```

This idempotent script:
1. Creates the unprivileged `cells` system user (`/var/lib/cells`, group `kvm`, locked password, no `sudo`, lingering enabled, rootless Podman subuids/subgids).
2. Adds `--user` to group `cells` so the CLI can access `/run/cells/cells.sock` (`0660 cells:cells`). Log out/in (or run `newgrp cells`) for the new group to take effect in existing sessions.
3. Generates `/var/lib/cells/.ssh/id_ed25519` for hub-to-worker SSH.
4. Installs the Python package to `/opt/cells/cells/` and host registry to `/opt/cells/config/cells-hosts.toml`.
5. Creates `/srv/cells/{state,blobs,store,cache/images,staging,local-spool}` (`0750 cells:cells`) and sets `chattr +C` on image/spool directories where supported.
6. Installs and enables `/etc/systemd/system/cells.service`.

## 4. Prepare Remote Workers

On each remote worker host:

```bash
sudo scripts/cells-worker-setup --pubkey "<contents of hub's /var/lib/cells/.ssh/id_ed25519.pub>"
```

This creates the unprivileged `cells` user, configures subuid/subgid ranges for rootless Podman, enables `loginctl enable-linger cells`, writes `~cells/.cache/cells/CACHEDIR.TAG` (so backups using `--exclude-caches` skip VM overlays and container layers), and installs a restricted `authorized_keys` entry (`no-port-forwarding,no-X11-forwarding,no-agent-forwarding,no-pty`).

On the hub, populate `/var/lib/cells/.ssh/known_hosts` for each remote worker:

```bash
sudo -u cells ssh-keyscan -t ed25519 <worker-ssh-host> | sudo -u cells tee -a /var/lib/cells/.ssh/known_hosts >/dev/null
sudo -u cells ssh -o BatchMode=yes cells@<worker-ssh-host> true
```

## 5. Client Access

- **On the hub:** `cells` connects directly to `/run/cells/cells.sock`.
- **On remote machines:** ensure `cells` is installed in `$PATH` on both the client and the hub (`~/.local/bin/cells` or `/usr/local/bin/cells`), and configure `~/.config/cells/client.toml`:
  ```toml
  ssh_host = "your-hub"
  ```
  Alternatively set `CELLS_SSH=your-hub`.

## 6. Read-Only Web Monitoring UI

`cells.service` serves a built-in, zero-dependency, responsive web monitoring dashboard (desktop and mobile card layout, dark/light theme, worker RAM/load/disk gauges and 24 h sparklines, swimlane timeline, live cell log viewer, and cache explorer) over a dedicated Unix socket:

- Socket path: `/run/cells/web.sock` (override via `--web-sock` or `CELLS_WEB_SOCKET`; pass `--no-web` to disable).
- Strict privilege separation: `web.sock` is `0660 cells:www-data` (set via `ExecStartPost` in `cells.service`, configurable via `--web-group` in `scripts/cells-hub-install`). Your web server never joins group `cells` and can never submit or cancel jobs.
- Every mutating HTTP method (`POST`, `PUT`, `DELETE`) is rejected with `405 Method Not Allowed` on `web.sock`.

### Reverse proxy with nginx

1. Copy [`examples/nginx-cells.conf`](../examples/nginx-cells.conf) to `/etc/nginx/snippets/cells.conf` (adjusting the location prefix if you want something other than `/cells/`).
2. Protect the location with your preferred authentication mechanism (`auth_request` / OIDC / `oauth2-proxy`, mTLS, or `auth_basic`) — `cells` does not implement user authentication itself.
3. Include the snippet inside your HTTPS `server { ... }` block:
   ```nginx
   include /etc/nginx/snippets/cells.conf;
   ```
4. Verify and reload:
   ```bash
   sudo nginx -t && sudo systemctl reload nginx
   sudo -u www-data curl --unix-socket /run/cells/web.sock http://localhost/v1/overview
   ```

### Quick local preview (without nginx)

From a client machine over SSH (OpenSSH 6.7+ Unix socket forwarding):

```bash
ssh -N -L 127.0.0.1:8088:/run/cells/web.sock your-hub
# Then open http://127.0.0.1:8088/ in your browser
```

(Requires your SSH user on the hub to be in group `cells` or the web socket's group.)

## 7. Security & Defense-in-Depth

- **Backup safety:** Worker spools sit at `~cells/.cache/cells/` with a standard `CACHEDIR.TAG` (`Signature: 8a477f597d28d172789f06886806bc55`), automatically excluded by restic/borg/tar `--exclude-caches`.
- **Guest network lock:** Default `network = "none"` gives VMs `-nic none` and containers `--network=none`.
- **Optional host LAN egress block:** Because every job runs under dedicated UID `cells`, a host `nftables` output rule can drop `meta skuid cells` packets destined for private LAN subnets while allowing public Internet access for `network = "internet"` jobs (exempting hub → worker TCP port 22 on the hub).
