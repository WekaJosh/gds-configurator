# configure_gds.sh

Automated GPU direct storage configuration for NVIDIA (GDS / cuFile) and AMD (hipFile / AMD Infinity Storage) hosts, for any supported storage backend. Configures one or more Linux hosts — locally or via SSH — so that `gdscheck -p` (NVIDIA) or `ais-check` (AMD) reports a fully working setup.

The GPU platform is detected per host (`nvidia-smi` vs. devices bound to the `amdgpu` driver), so a single invocation can handle a mixed NVIDIA/AMD fleet. Use `-g` to force a platform.

## Supported backends

| Backend | Type | NVIDIA | AMD | Description |
|---------|------|--------|-----|-------------|
| `weka` | RDMA | Yes | No | WekaFS with GPU-direct RDMA |
| `lustre` | RDMA | Yes | No | Lustre / DDN EXAScaler with per-mount RDMA |
| `nfs` | RDMA | Yes | Yes* | NFS RDMA (includes VAST Data) with per-mount config |
| `beegfs` | RDMA | Yes | No | BeeGFS with per-mount RDMA |
| `gpfs` | RDMA | Yes | No | IBM Spectrum Scale / GPFS with per-mount RDMA |
| `scatefs` | RDMA | Yes | No | ScaTeFS with per-mount RDMA |
| `nvme` | P2P | Yes | Yes | Local NVMe via PCIe peer-to-peer DMA (no RDMA) |
| `auto` | — | Yes | Yes | Auto-detect from active mounts and hardware (default) |

Multiple backends can be configured simultaneously (e.g., `-t lustre,nvme`).

*AMD NFS support is NFS-over-RDMA via the `amdgpu-file` kernel driver (ROCm 7.14+), not the cuFile userspace RDMA stack.

**Why the AMD column is mostly "No":** hipFile has no equivalent of `libcufile_rdma.so`, so the userspace-RDMA filesystems (WEKA, Lustre, BeeGFS, GPFS, ScaTeFS) cannot use GPU direct storage on AMD GPUs today. On AMD hosts, `auto` skips those backends with an informational note; naming one explicitly with `-t` is an error. If AMD adds support upstream, the gate lives in one function (`backend_amd_supported`).

## What it does

The script runs in two phases:

1. **Plan** — dry-runs all targets in parallel, showing what would change
2. **Apply** — after user confirmation, applies changes in parallel

### On NVIDIA hosts

- Installs GDS packages (`nvidia-gds`) if missing, matched to the installed CUDA version
- Loads `nvidia_fs` kernel module
- Detects active backends (or uses the one specified with `-t`)
- **For RDMA backends** (weka, lustre, nfs, beegfs, gpfs, scatefs):
  - Loads `nvidia_peermem` kernel module
  - Ensures `libcufile_rdma.so` is in the linker path
  - Detects GPU-resident Mellanox (mlx5) RDMA interfaces via NUMA topology
  - Resolves those interfaces to their IPv4 addresses
  - Excludes management interfaces (those carrying the default route)
  - Discovers mount points for backends that need per-mount config
  - Updates `/etc/cufile.json`:
    - `properties.rdma_dev_addr_list` — data-plane IPs
    - `properties.use_compat_mode` / `allow_compat_mode` — set to `false`
    - `properties.gds_rdma_write_support` — set to `true`
    - Backend-specific `fs.<backend>.*` settings
    - Per-mount `mount_table` entries (lustre, nfs, beegfs, gpfs, scatefs)
- **For NVMe backend**:
  - Detects NVMe controllers on GPU PCIe buses (P2P capable)
  - Sets `properties.use_pci_p2pdma` to `true`
- Handles NVIDIA's stock `cufile.json` with C-style `//` comments
- Backs up the original config before writing (`/etc/cufile.json.bak.<timestamp>`)

### On AMD hosts

There is no `cufile.json` equivalent — hipFile is configured through kernel module options and environment variables, so the AMD path is mostly checks plus two small config writes:

- Verifies ROCm 7.2+ is installed (errors below 7.2, warns below 7.14 where hipFile is early-access)
- Verifies the `amdgpu` kernel module is loaded and the kernel has `CONFIG_PCI_P2PDMA=y` (hard requirement for the P2P fast path)
- Checks Large BAR is enabled on every GPU (warns if the largest BAR is under 1 GiB)
- Checks for `libhipfile` and `ais-check` (reports if missing — hipFile ships with ROCm 7.14+ and is not auto-installed)
- Detects NVMe controllers on GPU PCIe buses (same topology matching as NVIDIA)
- Writes `/etc/modprobe.d/hipfile-nvme.conf` with `options nvme_core multipath=N` (hipFile does not support multipath NVMe; warns that a reboot is needed if multipath is currently active)
- Writes `/etc/profile.d/hipfile.sh` with `HIPFILE_ALLOW_COMPAT_MODE=false` (parity with `use_compat_mode=false` on NVIDIA)
- Flags NVMe mounts that aren't ext4 or xfs (the only filesystems hipFile supports locally)
- For `nfs`: checks the `amdgpu-file` driver is available (ROCm 7.14+)

## Usage

```
configure_gds.sh [-l] [-c] [-t type] [-g platform] [ip_file|ip ...] [-u user] [-k keyfile] [-p port] [-a] [-v] [-f]
```

### Options

| Flag | Default | Description |
|------|---------|-------------|
| `-l` | — | Run on the local system (no SSH; implied if no hosts given) |
| `-c` | — | Validate: parse `gdscheck -p` (NVIDIA) or `ais-check` (AMD) output |
| `-t type` | `auto` | Storage backend: `weka`, `lustre`, `nfs`, `beegfs`, `gpfs`, `scatefs`, `nvme`, `auto`. Comma-separated for multiple. |
| `-g platform` | `auto` | GPU platform: `nvidia`, `amd`, `auto`. Auto is detected per host. |
| `-u user` | `root` | SSH username (uses `sudo` automatically if not root) |
| `-k file` | — | SSH private key file |
| `-p port` | `22` | SSH port |
| `-a` | — | Apply: make changes (default is dry-run, which shows what would change) |
| `-v` | — | Verbose: show `[INFO]` detection lines per host |
| `-f` | — | Force: skip the confirmation prompt between plan and apply |

### Targets

Hosts can be supplied as a file, inline IPs, or both:

```
ip_file       Text file with one IP/hostname per line (# comments and blank lines ok)
ip [ip ...]   One or more IPs/hostnames directly on the command line
```

## Examples

```bash
# Dry-run locally with auto-detect (the default)
sudo ./configure_gds.sh

# Configure local system for WEKA and apply changes
sudo ./configure_gds.sh -t weka -a

# Configure for NVMe P2P (no RDMA needed)
sudo ./configure_gds.sh -t nvme -a

# Configure remote hosts for Lustre (dry-run)
./configure_gds.sh hosts.txt -u ubuntu -t lustre

# Multi-backend: Lustre + NVMe on same hosts
./configure_gds.sh hosts.txt -u ubuntu -t lustre,nvme -a

# Auto-detect and apply on remote hosts
./configure_gds.sh hosts.txt -u ubuntu -a

# Verbose dry-run on remote hosts
./configure_gds.sh hosts.txt -u ubuntu -v

# Apply and skip confirmation (for automation)
./configure_gds.sh hosts.txt -u ubuntu -a -f

# Validate local GDS configuration
sudo ./configure_gds.sh -c

# Validate remote hosts
./configure_gds.sh hosts.txt -u ubuntu -c

# Configure then validate
./configure_gds.sh hosts.txt -u ubuntu -t weka -f && ./configure_gds.sh hosts.txt -u ubuntu -c

# AMD host: hipFile local NVMe
sudo ./configure_gds.sh -g amd -t nvme -a

# Mixed NVIDIA/AMD fleet: platform auto-detected per host
./configure_gds.sh hosts.txt -u ubuntu -a

# Validate AMD hosts (runs ais-check)
./configure_gds.sh amd_hosts.txt -u ubuntu -c
```

## Example output

### Plan and apply

```
[09:15:22] Querying 3 host(s) in parallel...

[10.0.68.50]
  [DRY-RUN] Would load nvidia_fs kernel module
  [DRY-RUN] Would backup /etc/cufile.json to /etc/cufile.json.bak.20260328_091522
  [DRY-RUN] Would write new config to /etc/cufile.json
  [DRY-RUN] New rdma_dev_addr_list: ['10.224.4.50', '10.224.20.50', ...]

[10.0.68.51]
  [INFO]  No changes needed — configuration already up to date

[10.0.68.52]
  [DRY-RUN] Would install GDS packages for CUDA 12.6
  [DRY-RUN] Would write new config to /etc/cufile.json

=== Plan ===
  Changes needed:    2
  Already up to date: 1

Apply these changes? [y/N] y

[09:15:30] Applying changes to 3 host(s) in parallel...
...
=== Summary ===
Applied:     2
Up to date:  1
Failed:      0
```

### Validation (`-c`)

```
[09:20:00] Validating GDS configuration on 2 host(s) in parallel...

========== [10.0.68.50] ==========
  === System Checks ===
  [PASS]  nvidia_fs module: loaded
  [PASS]  nvidia_peermem module: loaded
  [PASS]  libcufile_rdma.so: found in linker cache
  [PASS]  /etc/cufile.json: exists
  === GDS Validation ===
  [PASS]  WekaFS: Supported
  [PASS]  fs.weka.rdma_write_support: true
  === RDMA Checks ===
  [PASS]  Userspace RDMA: Supported
  [PASS]  Mellanox PeerDirect: Enabled
  [PASS]  RDMA library: Loaded (libcufile_rdma.so)
  [PASS]  RDMA devices: Configured
  [PASS]  RDMA device status: Up: 16 Down: 0
  [PASS]  use_compat_mode: false
  [PASS]  gds_rdma_write_support: true
  [PASS]  Platform verification: succeeded
  === GPU Status ===
  [PASS]  All 8 GPU(s) support GDS
  RESULT: PASS — GDS is properly configured

=== Validation Summary ===
Passed:  2 / 2
Failed:  0
```

## Per-backend cufile.json configuration (NVIDIA)

Each backend configures specific fields in `/etc/cufile.json` (AMD hosts have no cufile.json — see "On AMD hosts" above):

| Backend | `fs.*` settings | `properties.*` settings | Mount table? |
|---------|----------------|------------------------|-------------|
| weka | `fs.weka.rdma_write_support = true` | RDMA common* | No |
| lustre | `fs.lustre.posix_gds_min_kb = 0` | RDMA common* | Yes |
| nfs | *(none beyond mount table)* | RDMA common* | Yes |
| beegfs | `fs.beegfs.posix_gds_min_kb = 0` | RDMA common* | Yes |
| gpfs | `fs.gpfs.gds_write_support = true`, `gds_async_support = true` | RDMA common* | Yes |
| scatefs | `fs.scatefs.posix_gds_min_kb = 0` | RDMA common* | Yes |
| nvme | *(none)* | `use_pci_p2pdma = true` | No |

*RDMA common = `rdma_dev_addr_list`, `use_compat_mode = false`, `allow_compat_mode = false`, `gds_rdma_write_support = true`

**Mount table** backends auto-discover active mount points and create per-mount `rdma_dev_addr_list` entries:

```json
{
  "fs": {
    "lustre": {
      "posix_gds_min_kb": 0,
      "mount_table": {
        "/mnt/lustre1": {
          "rdma_dev_addr_list": ["10.224.4.50", "10.224.20.50"]
        }
      }
    }
  }
}
```

## Requirements

**Controller (where you run the script):**
- bash 4.2+
- ssh client

**Target hosts (NVIDIA):**
- NVIDIA GPU driver installed (`nvidia-smi` in PATH)
- RDMA-capable NICs for RDMA backends (`/sys/class/infiniband/` present)
- NVMe controllers for NVMe backend (`/sys/class/nvme/` present)
- python3 or jq (for JSON manipulation; python3 preferred)
- Passwordless sudo if connecting as a non-root user

**Target hosts (AMD):**
- AMD GPU driver loaded (`amdgpu` bound to the GPUs)
- ROCm 7.2 or newer (7.14+ recommended; hipFile is production-ready as of 7.14)
- hipFile installed (`libhipfile`, `ais-check`) — reported if missing, not auto-installed
- Kernel built with `CONFIG_PCI_P2PDMA=y`
- Large BAR / Resizable BAR enabled in firmware
- NVMe mounts on ext4 (`data=ordered`) or xfs; NVMe multipath disabled
- Passwordless sudo if connecting as a non-root user

## How GPU-resident detection works

The script identifies which RDMA NICs are co-located with GPUs on the same PCIe domain:

1. Gets GPU PCIe bus IDs via `nvidia-smi` and maps them to NUMA nodes via sysfs
2. Gets mlx5 device NUMA nodes from `/sys/class/infiniband/*/device/numa_node`
3. Matches by NUMA node — mlx5 devices on the same NUMA node as a GPU are GPU-resident
4. Falls back to PCIe root complex matching if NUMA info is unavailable (all nodes report -1)
5. Resolves matched mlx5 devices to network interface IPv4 addresses
6. Excludes the management interface (the one carrying the default route)

For NVMe, a similar PCIe topology match identifies NVMe controllers on the same PCIe root buses as GPUs for P2P DMA capability.

## Auto-detection

When no `-t` flag is given (default: `auto`), the script scans the target system:

- **Mounts**: checks `mount -t <type>` for lustre, nfs, nfs4, beegfs, fuse.beegfs, gpfs, scatefs, wekafs
- **WEKA agent**: checks if the `weka` CLI is available
- **NVMe**: checks for NVMe controllers in `/sys/class/nvme/`

All detected backends are configured in a single pass. Use `-t` to restrict to specific backends. On AMD hosts, detected backends without hipFile support (weka, lustre, beegfs, gpfs, scatefs) are skipped with an informational note.

## Platform detection

When no `-g` flag is given (default: `auto`), each host picks its own platform:

1. `nvidia-smi -L` succeeds → **nvidia**
2. Otherwise, any PCI device bound to the `amdgpu` driver → **amd**
3. Both present → **nvidia** wins, with a warning (use `-g amd` to override)
4. Neither → error

In validation mode (`-c`), version consistency across hosts is checked per platform group (CUDA / nvidia_fs / GDS versions for NVIDIA hosts; ROCm / amdgpu / hipFile versions for AMD hosts), so a mixed fleet doesn't produce false mismatches.
