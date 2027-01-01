# Job Manifest & Guest Contract (`job.toml`)

Every `cells` submission is a directory (bundle) containing a `job.toml` manifest and any referenced input files (e.g. `inputs/user-data.yaml`, `inputs/seed.iso`, `inputs/inputs.iso`, `inputs/inputs.tar`, or a bundle-local image).

## Complete `job.toml` Schema

```toml
[job]
id = "my-job-1"                       # optional; regex ^[a-z0-9][a-z0-9._-]{0,63}$; auto-generated if omitted
project = "default"                   # optional string (default "default")
priority = 50                         # integer 0..1000, higher runs first (default 50)
timeout_sec = 3600                    # wall-clock timeout in seconds, 10..28800 (default 3600)
boot_timeout_sec = 300                # max seconds before first log output, 10..3600 (default 300)
max_preemptions = 3                   # auto-requeue limit on battery/off-LAN/host-loss, 0..20 (default 3)
after = ["parent-job"]                # optional list of predecessor job IDs
needs_outputs = ["parent-job"]        # optional subset of `after` whose outputs are mounted in inputs

[resources]
vcpus = 4                             # desired vCPUs, 1..128 (default 1)
min_vcpus = 2                         # minimum vCPUs, 1..vcpus (default = vcpus); enables clamping on smaller hosts
memory_mb = 4096                      # RAM in MiB, 256..524288 (default 1024)
disk_gb = 16                          # virtual overlay size (VM) / disk reservation (container), 1..2048 (default 8)

[requirements]
runtime = "vm"                        # "vm" (default) or "container"
need = ["kvm"]                        # host capabilities; defaults to ["kvm"] for vm, ["podman"] for container
avoid_production = true               # true | "prefer" | false (default true)

[image]
# VM:        "cache:<name>" or relative bundle path "inputs/<file>.qcow2"
# Container: "oci:<registry/repo:tag>", "cache:<name>" (OCI archive), or relative bundle path "inputs/<file>.tar"
from = "cache:ubuntu/26.04"

[vm]                                  # allowed only when runtime = "vm"
seed_iso = "inputs/seed.iso"          # mutually exclusive with user_data
# user_data = "inputs/user-data.yaml" # hub generates cidata seed.iso with unique instance-id
inputs_iso = "inputs/inputs.iso"      # optional ISO (LABEL=JOB_INPUTS)
network = "none"                      # "none" (default, -nic none) or "internet" (-nic user,model=virtio-net-pci)
firmware = "bios"                     # "bios" (default) or "uefi" (OVMF)

# [container]                         # allowed only when runtime = "container"
# command = ["/bin/sh", "-c", "..."]  # required non-empty argv list of strings
# workdir = "/work"                   # working directory inside container (default "/work")
# env = { KEY = "VALUE" }             # optional string-to-string environment variables
# inputs_tar = "inputs/inputs.tar"    # optional tar archive extracted read-only to /run/job/inputs
# network = "none"                    # "none" (default, --network=none) or "internet" (rootless pasta/slirp4netns)

[outputs]
enabled = false                       # default false

[cache]
publish = "myproj/base-v1"            # optional cache ref name; published only when job succeeds (exit 0)
keep_layers = true                    # VM only: true = thin qcow2 delta layer; false = flattened standalone qcow2
```

## Validation Rules

- Unknown sections or unknown keys are rejected.
- Duplicate `job.id` returns HTTP `409 Conflict`.
- All bundle-local paths must be relative, must not contain `..` or leading `/`, and symlinks must not resolve outside the bundle directory.
- `vm.seed_iso` and `vm.user_data` are mutually exclusive.
- `job.needs_outputs` must be a subset of `job.after`.
- `job.after` references must already exist in the hub database or be included in the same `submit-batch` call, and the resulting graph must be acyclic.
- `cache.publish` must match `^[a-z0-9][a-z0-9._/-]{0,127}$` with no `..` or `//`.

## `avoid_production` Semantics

| Value | Behavior |
|---|---|
| `true` (default) | Never placed on hosts with `avoid_production_ok = false`. |
| `"prefer"` | Skips `avoid_production_ok = false` hosts whenever **any** `avoid_production_ok = true` host is online and eligible (even if temporarily busy at `max_jobs`). Falls back to production hosts only when zero non-production hosts are online/eligible. |
| `false` | Eligible on all hosts, ordered by `placement_weight` and score. |

## `min_vcpus` Clamping

When a host has fewer available vCPUs than `resources.vcpus` but at least `resources.min_vcpus`, `cells` admits the job with `assigned_vcpus = min(vcpus, avail_vcpus)` (applied to QEMU `-smp` and systemd `CPUQuota`). Hosts requiring clamping incur a `-100` score penalty so full-vCPU hosts always win when available.

## VM Guest Contract (`runtime = "vm"`)

1. **Disk:** Copy-on-write overlay (`disk.qcow2`, size `disk_gb`) backed by the resolved base image, attached via `virtio`.
2. **Seed media:** If `seed_iso` or `user_data` is given, attached read-only as a virtio CD-ROM (`cidata`, `config-2`, `COMBUSTION`, etc.).
3. **Inputs media:** If `inputs_iso` or `needs_outputs` is set, attached read-only as a virtio CD-ROM with volume label `JOB_INPUTS`. Parent outputs appear under `needs/<parent-id>/`.
4. **Logs:** Attach a virtio-serial port named `job.log` (`/dev/virtio-ports/job.log`). Serial console (`-serial file:console.log`) is also captured.
5. **Outputs:** When `[outputs].enabled = true`, attach a virtio-serial port named `job.outputs` (`/dev/virtio-ports/job.outputs`). Stream a tar archive to it before emitting the exit sentinel:
   ```sh
   tar -C /job/artifacts -cf /dev/virtio-ports/job.outputs .
   ```
   The hub extracts `outputs.tar` safely, rejecting absolute paths, `..`, escaping symlinks/hardlinks, and device/FIFO nodes.
6. **Exit sentinel:** Emit `CELLS_JOB_EXIT=<int>` on `job.log` (or serial console) and power off (`systemctl poweroff`). QEMU is launched without `-no-reboot`, so guest-driven reboots work transparently.
7. **Publishing images (`cache.publish`):** Before poweroff, run `cloud-init clean` (for cloud-init bases) and delete per-job marker files so child jobs booting from the published layer run their own `seed.iso`.

## Container Guest Contract (`runtime = "container"`)

1. **Storage & isolation:** Runs rootless `podman run --rm --cgroups=disabled` inside the job's transient `systemd-run --user` unit, with storage under `~cells/.cache/cells/containers/storage`.
2. **Mounts:**
   - `/run/job/inputs` (read-only): extracted `inputs_tar` plus `needs/<parent-id>/` from `needs_outputs`.
   - `/work` (writable, default workdir).
   - `/job/artifacts` (writable, packed into `outputs.tar` on exit `0` when `[outputs].enabled = true`).
3. **Exit code & logs:** Standard process exit code (`0` = succeeded, non-zero = failed); stdout and stderr stream directly to `job.log`.
4. **Publishing images (`cache.publish`):** On exit `0`, runs `podman commit` + `podman save --format oci-archive` and publishes the resulting OCI archive to the hub cache under `cache:<name>`.

## DAGs & Failure Cascade

- A queued job becomes runnable once every predecessor in `after` reaches `succeeded`.
- If any predecessor transitions to `failed`, `canceled`, or `timed_out`, all transitive queued dependents are immediately marked `failed` with `reason = "dependency_failed:<parent-id>"`.
- Non-zero job exits and timeouts are **not** retried. Battery, off-LAN, or host-unreachable preemptions automatically requeue up to `max_preemptions`.
