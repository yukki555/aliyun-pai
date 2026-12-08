# Aliyun PAI DLC API Reference, PPU Runtime & Triage Runbook

## 1. Official `CreateJob` API Fields Supported by `pai_lib`

All fields map directly to `alibabacloud_pai_dlc20201203.models.CreateJobRequest` (verified against installed SDK `1.11.7`):

| `config` Key | DLC API Field | Notes & Best Practices |
|---|---|---|
| `accessibility` | `Accessibility` | Default `"PUBLIC"`. Required on shared workspaces. Post-create `GetJob` warns if mismatched. |
| `priority` | `Priority` | Integer `1..9` (higher = scheduled earlier). Hangzhou team training uses `6`; use `1` for low-priority smoke tests. |
| `job_max_running_time_minutes` | `JobMaxRunningTimeMinutes` | Server-side wall-time cap (minutes). In `pai_dlc_adapter.py`, if omitted and Protocol v1 `timeout_s` is set, auto-derived as `ceil(timeout_s / 60)`. |
| `scheduling_strategy` | `SchedulingStrategy` | e.g., `Auto`, `Binpack`, `Spread`. |
| `success_policy` | `SuccessPolicy` | `AllWorkers` (default for DDP) or `ChiefWorker` (master exit completes job). |
| `envs` | `Envs` | API-level container env dict (in addition to shell `task_env`). |
| `ecs_spec` | `JobSpecs[0].EcsSpec` | For ECS-spec quotas (omit `ResourceConfig` when using pure `ecs_spec`). |
| `restart_policy` | `JobSpecs[0].RestartPolicy` | Per-spec restart policy (e.g., `Never`, `OnFailure`). |
| `pod_count`, `pod_gpu`, `pod_cpu`, `pod_memory`, `pod_shared_memory`, `pod_gpu_type` | `JobSpecs[0].PodCount`, `ResourceConfig.{GPU,CPU,Memory,SharedMemory,GPUType}` | On whole-node Lingjun PPU quotas, only whole-node specs (`16 GPU / 176 CPU / 1600Gi / 1600Gi`) are accepted; smaller specs return `400 BadRequest`. |
| `driver`, `enable_rdma`, `allocate_all_rdma_devices`, `oversold_type` | `Settings.{Driver,EnableRDMA,AllocateAllRDMADevices,OversoldType}` | Production training: `OversoldType="ForbiddenQuotaOverSold"` to prevent idle-resource preemption. |
| `enable_error_monitoring_in_aimaster`, `error_monitoring_args` | `Settings.{EnableErrorMonitoringInAIMaster,ErrorMonitoringArgs}` | AIMaster fault tolerance / Hang / C4D diagnosis (e.g., `--job-execution-mode=Sync --enable-job-restart=True --enable-job-hang-detection=True`). Set `false` on Ulanqab. |
| `enable_sanity_check`, `sanity_check_args` | `Settings.{EnableSanityCheck,SanityCheckArgs}` | Pre-run hardware health check on Lingjun nodes. |
| `job_reserved_minutes`, `job_reserved_policy` | `Settings.{JobReservedMinutes,JobReservedPolicy}` | Retain finished pod context (e.g., `Always` + `30` min) for post-mortem debugging. |
| `shell`, `tags` | `Settings.{Shell,Tags}` | Set `tags: {"CloneFromJobID": "<old_job_id>"}` when cloning verified templates. |
| `data_sources` | `DataSources[]` | Tolerates optional `DataSourceType` (`bmcpfs`/`oss`/`nas`/`cpfs`) in user configs and emits exact `CreateJobRequestDataSources` keys (`MountPath`, `Uri`, `DataSourceId`, `MountAccess`, `Options`, `RoleArn`, `AccessPointId`, etc.). |
| `user_vpc` | `UserVpc` | Normalizes `extended_cidrs` / `ExtendedCidrs` / `ExtendedCIDRs` to `ExtendedCIDRs` (exact key read by `CreateJobRequestUserVpc.from_map`; note `GetJob` returns `ExtendedCidrs`). |
| `dry_run` / `server_dry_run` | Local validation / `DryRun=True` | Local `dry_run` validates payload without writing `SUBMISSION_INTENT.json`. `server_dry_run` sends real Aliyun `CreateJob(DryRun=True)` validating quota/spec/VPC/IAM server-side without creating any job. |

### Verified SDK Quirks (`alibabacloud-pai-dlc20201203 1.11.7`)
- Always pass `show_own=False` and `start_time="1970-01-01T00:00:00Z"` on `ListJobsRequest` when reconciling display names or counting shared-cluster pods.
- Older SDK responses may wrap `Jobs` as `{"Job": [...]}` instead of a list; `pai_lib/client.py:extract_jobs()` handles both.
- Always call `GetJobRequest(need_detail=True)` to inspect `Pods`, `DataSources`, `UserVpc`, `ReasonCode`, `ReasonMessage`, and `SubStatus`.

### Update an existing job with `UpdateJob`

Run `pai_ctl.py update <job_id> --priority 6 --accessibility PUBLIC --description "Training run"` with at least one of the following options.

| CLI option | DLC API field | Accepted value |
|---|---|---|
| `--priority` | `Priority` | Integer from 1 to 9. |
| `--accessibility` | `Accessibility` | `PUBLIC` or `PRIVATE`, case-insensitive. |
| `--description` | `Description` | Text. Pass `--description ""` to submit an empty description. |

The command reports the request ID and verifies the submitted fields with `GetJob`. A mismatch or read failure adds a warning while preserving the successful update result. The `jobs`, `inspect`, `overview`, and `update` summaries show the reported priority. Use `update --full` to include the verified job in table output.

---

## 2. `PyTorchJob` Distributed Env Contract & Multi-Pod Safety

1. **DLC injects `WORLD_SIZE` and `RANK` as node count / node index** (NOT `NNODES` / `NODE_RANK`). Passing an empty `$NODE_RANK` to `torchrun` fails with `invalid int value: ''`.
   - `pai_lib/jobs.py:wrapped_command()` automatically exports:
     ```bash
     export NODE_RANK="${NODE_RANK:-${RANK:-0}}"
     export NNODES="${NNODES:-${WORLD_SIZE:-1}}"
     ```
2. **Multi-pod log & marker isolation**: When `pod_count > 1`, `wrapped_command()` directs rank `0` to `attempt_dir/run.log` + atomic `attempt_dir/done.json`, and non-zero ranks to `attempt_dir/run.rank-${NODE_RANK}.log` + `attempt_dir/done.rank-${NODE_RANK}.json`, preventing interleaved log corruption and premature non-rank-0 exit races.
3. **Stripping distributed env for packed single-PPU workers or PyTorch Lightning**:
   - DLC injects `RANK`, `WORLD_SIZE`, `MASTER_ADDR`, `MASTER_PORT` even on 1-pod jobs, which confuses single-card packed workers and PyTorch Lightning.
   - Set `"strip_distributed_env": true` in config (unsets `RANK LOCAL_RANK WORLD_SIZE GROUP_WORLD_SIZE NODE_RANK MASTER_ADDR MASTER_PORT`).
4. **Packed sub-worker process-group cleanup**: Launch packed sub-workers with `start_new_session=True`, unique loopback `--master-port` (`base + index`), and tear down via `os.killpg(pgid, SIGTERM)` -> 5s -> `SIGKILL` to prevent zombie PPU holders.

---

## 3. Hangzhou PPU-ZW810E Runtime Checklist

- **Environment activation**:
  ```bash
  source /usr/local/PPU_SDK/envsetup.sh cuda >/dev/null
  export UMD_PLATFORM_TYPE=1 HGGC_DRIVER_CANDIDATE=UMD
  ```
  (Auto-injected by `wrapped_command()` when `accelerator == "ppu"` and `ppu_envsetup` is set.)
- **Device probe**: Use `ppu-smi --query-ppu=...` (`98304 MiB` HBM per PPU; 16 PPUs per Lingjun node).
- **DSW venv != DLC image packages**: Never assume packages installed in a DSW venv (e.g., `scipy`, `h5py`) exist inside the DLC container image. Always run a fast same-image import + BF16 matmul / fused `AdamW` smoke check before launching long multi-node runs.

---

## 4. DLC Status Map & Failure Triage Runbook

### Status Mapping (`pai_lib/common.py`)
- `Creating`, `Queuing`, `Dequeuing`, `Initializing`, `Pending` -> `queued` (active; pauses `stall_timeout_s` in `codex-orchestrator v4.2.0`)
- `Running`, `Stopping`, `Restarting`, `Failover`, `SanityChecking` -> `running` (active)
- `Succeeded` -> `succeeded` (`exit_code=0`)
- `Failed`, `EnvFailed`, `Preempted`, `Timeout` -> `failed` (`exit_code=1`, overridden by `done.json` exit code if present)
- `Stopped`, `Cancelled`, `Canceled` -> `cancelled` (`exit_code=143`)

### Triage Order When a Job Queues or Fails
1. **Inspect job metadata & `ReasonCode`/`ReasonMessage`**:
   ```bash
   pai_ctl.py --profile hangzhou-ppu --gateway root@<DSW_IP> inspect <job_id>
   ```
2. **Check Kubernetes / DLC system events** (scheduling delays, OOMKilled, image pull, mount errors):
   ```bash
   pai_ctl.py --profile hangzhou-ppu --gateway root@<DSW_IP> events <job_id> [--pod <pod_id>]
   ```
3. **Pull pod logs (auto-prioritizes `Failed` pods, then `master-0`)**:
   ```bash
   pai_ctl.py --profile hangzhou-ppu --gateway root@<DSW_IP> logs <job_id> [--all-pods] [--container aimaster-worker] --max-lines 200
   ```
   In multi-node crashes, trace the **earliest** failing rank traceback rather than downstream NCCL/PCCL peer-abort cascades.
4. **Clone a known-good historical job**:
   ```bash
   pai_ctl.py --profile hangzhou-ppu --gateway root@<DSW_IP> inspect <good_job_id> --export-template > job.json
   ```
   Update `DisplayName`, `UserCommand`, and `Settings.Tags.CloneFromJobID`, verify with `pai_ctl.py submit --server-dry-run --job-file job.json`, then submit.
