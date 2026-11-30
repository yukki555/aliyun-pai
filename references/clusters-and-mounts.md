# Aliyun PAI Clusters, VPCs, Mounts & Storage Guide

## 1. Built-In Regional Templates & Local Private Overlays (`pai_lib/profiles.py`)

Select a profile via `-p/--profile <name>` in `pai_ctl.py` or `"profile": "<name>"` inside `backend_config.config` for `pai_dlc_adapter.py`. Explicit keys always override profile defaults.

| Profile (Aliases) | Region / Endpoint (Gateway Auto-VPC) | Accelerator & Typical Spec | Notes |
|---|---|---|---|
| `hangzhou-ppu` (`hz`, `hangzhou`) | `cn-hangzhou` / `pai-dlc[-vpc].cn-hangzhou.aliyuncs.com` | 16x PPU-ZW810E (96 GiB HBM each), whole-node Lingjun defaults (`PodCount=1`, `GPU=16`, `CPU=176`, `Memory=1600Gi`, `SharedMemory=1600Gi`, `Driver="2.0.0"`, `EnableRDMA=true`) | Auto-selects a working remote Python with Aliyun SDKs; bypasses gateway `http_proxy`/`https_proxy` env vars automatically |
| `ulanqab-a100` (`wlcb`, `ulanqab`) | `cn-wulanchabu` / `pai-dlc[-vpc].cn-wulanchabu.aliyuncs.com` | NVIDIA A100-SXM4-80GB | Sets `EnableErrorMonitoringInAIMaster=false`; degrades gracefully if `paistudio`/`pai_dsw` SDKs are absent |
| `shanghai-l20z` (`sh`, `shanghai`) | `cn-shanghai` / `pai-dlc[-vpc].cn-shanghai.aliyuncs.com` | NVIDIA L20Z (8x GPU nodes) | Configure workspace/mounts/Python venv path via local overlay below |

### Keeping Private Cluster IDs Out of Git (`~/.config/aliyun-pai/profiles.json`)
Built-in profiles contain only generic regional templates. Store organization-specific `workspace_id`, `resource_id`, `user_vpc`, `default_data_sources`, `extra_ro_mounts`, container `image`, and custom `gateway_python_candidates` in an untracked local overlay (`chmod 600`):
1. `--profiles-file <path>` CLI flag or `PAI_PROFILES_FILE` environment variable (set `PAI_PROFILES_FILE=""` to disable overlays).
2. `~/.config/aliyun-pai/profiles.json` (user default; see [examples/local-profiles-example.json](../examples/local-profiles-example.json)).
3. `<workspace>/aliyun-pai.local.json` adjacent to the discovered `AGENTS.md` (optional workspace-local override).

### DSW SSH Entry Points (Decoupled — Auto-Resolved From Workspace `AGENTS.md`)
Do **not** hardcode user DSW IP addresses or SSH ports in this skill. Declare current `Hangzhou`, `Ulanqab`, and `Shanghai` SSH targets in your active workspace's `AGENTS.md` (for example `Hangzhou: ssh root@<IP> -p 22`), and `pai_ctl.py` will auto-resolve them when `--gateway` is omitted or set to `auto`:
- **Hangzhou DSW**: Internal IP rotates on DSW restart; refresh `AGENTS.md` after restarts.
- **Ulanqab DSW**: Check `pai_ctl.py host -p wlcb` for co-tenant GPU usage before scheduling DSW workloads.
- **Shanghai DSW**: Use internal IPs for inter-server traffic across regions where public IPs are firewalled.

---

## 2. VPC & `DataSources` Mount Rules

> **Critical Trap (DSW Mounts != DLC Mounts)**: FUSE mounts visible inside a DSW instance **never** propagate automatically into DLC pods. Every CPFS or OSS path a DLC job reads or writes MUST be declared in `DataSources` (with `MountAccess: "RW"` if writing to OSS), and BMCPFS mounts require `UserVpc` (`VpcId`, `SwitchId`, `SecurityGroupId`, `ExtendedCIDRs`).

Configure `default_data_sources`, `extra_ro_mounts` (enabled via `--with-all-mounts`), and `user_vpc` in `~/.config/aliyun-pai/profiles.json` or per-job JSON specs. See [examples/local-profiles-example.json](../examples/local-profiles-example.json) for the exact schema.

---

## 3. Ulanqab (`cn-wulanchabu`) Operational Quirks

1. **`scp` may fail on some SSH gateways**: Always stream files via tar-over-SSH stdin (`tar -cf - ... | ssh ... "tar -xf - -C ..."`), which `codex-orchestrator` and `pai_lib/transfer.py` do natively.
2. **Disable AIMaster Error Monitoring**: Set `EnableErrorMonitoringInAIMaster: false` on Ulanqab DLC jobs (default in `ulanqab-a100`).
3. **CUDA Allocator & Driver Compat**: Set `PYTORCH_CUDA_ALLOC_CONF=expandable_segments:True`. Login `nvidia-smi` may report an older host driver while the container compat layer exposes newer CUDA (`cu124`/`cu128`)—verify with `torch.cuda.is_available()` inside the target env rather than trusting host `nvidia-smi` driver strings.
4. **OSS Transfer**: `ossutil` may hit `403` (`EC: 0003-00000301`) on cross-region or restricted buckets; verify bucket ACL / STS scope before bulk transfers.

---

## 4. CPFS vs `ossfs2` Storage Safety & Performance Matrix

**Default Rule**: Prefer **CPFS** whenever free space allows (check with `pai_ctl.py mounts -p hz --paths /mnt/cpfs` or `pai_ctl.py host -p hz`).

| Operation | CPFS (BMCPFS) | `ossfs2` (OSS FUSE) | Mitigation When Using `ossfs2` |
|---|---|---|---|
| `torch.save` / `.safetensors` / sequential logs | Direct write OK | Direct write OK (`1.78-2.32x` faster on 2 GiB checkpoints) | Avoid small frequent sync flushes |
| MP4 / HDF5 / SQLite / `zipfile` writes | Direct write OK | **FORBIDDEN** (in-place random writes / seeks corrupt or fail) | Stage in `/tmp`, finalize, then copy flat file out |
| Symlinks (`ln -s`) | Supported | **FORBIDDEN** (`ENOTSUP` / broken links) | Use atomic `os.replace` or a `latest.txt` pointer file |
| Extended attributes (`xattr`) | Unsupported | Unsupported | Disable `--xattrs` in `tar`/`rsync` |
| Cold metadata walks (`rglob` on LeRobot) | Fast | **`10-12x` slower** | Pre-build a single JSON/Parquet index manifest |
| Cold Zarr single-frame random slices / cold video | Fast | **`4.9x` slower** (Zarr) / **`1.7-2.7x` slower** (video) | Use `num_workers=8-16` + `prefetch_factor`; catch corrupt upstream `.mp4` (missing `moov`) |
| Warm / large sequential reads (256 MB) | Fast | Competitive (`1.57x` faster 1-thread cold 256 MB read) | Keep shard sizes large |
| Stale mount / FUSE drop (`ENOTCONN` / `ESTALE`) | Rare | Can happen after reconnect | `pai_lib/common.py:mount_info()` probes `statvfs` + `os.W_OK` before dispatch |
