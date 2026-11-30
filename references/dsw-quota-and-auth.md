# Aliyun PAI DSW, Quota Probing, Auth & `pai_ctl.py` Recipes

## 1. Credential Resolution Chain (`pai_lib/client.py`)

`credential_spec()` checks providers in strict priority order:
1. `ALIBABA_CLOUD_CREDENTIALS_URI` environment variable (`type="credentials_uri"`)
2. `~/.aliyun/config.json` active profile (`current` / `current_profile` -> `credentials_uri` or `access_key` / `sts`)
3. `/mnt/.alibabacloud/credentials` STS token file (`access_key_id`, `access_key_secret`, `security_token`)

> **Hangzhou CredentialsURI Caveat**: On Hangzhou DSW (resolve SSH target/port from workspace `AGENTS.md`), `ALIBABA_CLOUD_*` env vars are unset and `/root/.aliyun/config.json` uses `mode=CredentialsURI`. Calling default `CredentialClient()` with no arguments fails with `unsupported profile mode 'CredentialsURI'`; `pai_lib/client.py` always parses the profile explicitly and constructs `CredentialClient(CredentialConfig(type="credentials_uri", credentials_uri=...))`.

---

## 2. Quota & Capacity Probing (Why Never `GetQuota`)

- `paistudio.get_quota` (`GetQuota`) returns **`403 RAMForbidden`** on Hangzhou. Never call it.
- When `pod_gpu` is configured, `PAIStudio.list_nodes(quota_id=..., verbose=True)` is the primary capacity source. It counts pod placements separately on each schedulable node, accounting for GPU fragmentation and excluding unready, cordoned, and otherwise unschedulable nodes. `pai_ctl.py quota` exposes `node_summary` and `node_gpu_availability` when node data is available. The histogram uses whole GPUs per node, matching the PAI Console. The summary also reports fractional GPU headroom as `available_gpu_exact`.
- When a node probe yields no usable data, the adapter falls back to `PAIStudio.list_quotas(workspace_id=..., quota_id=..., verbose=True)`. `QuotaDetails.NodeStatistics.EmptyNodeNum` counts nodes with zero workloads of any kind. On Lingjun it can report `0` even when GPUs are idle, because every node runs a 0-GPU ancestor CPU workload (`AncestorQuotaWorkloadNum >= 1`). If `EmptyNodeNum` is zero, `AncestorsAllocatedQuota` shows positive CPU and zero or absent GPU, and `AllocatedNodeNum >= ActualMinNodeNum > 0`, the adapter estimates pod capacity from `(ActualMinQuota.GPU - AllocatedQuota.GPU) // pod_gpu`. This aggregate estimate cannot account for fragmentation.
- `ListQuotas` also reports `QuotaDetails.SelfAllocatedQuota`, `SelfSubmittedQuota`, and `DescendantsAllocatedQuota`. `QuotaConfig` includes supported GPU drivers, the RDMA flag, the default `UserVpc`, and preemption bounds.
- If quota capacity is unavailable and `quota_total_pods` is configured, the adapter subtracts `occupied_pods` from that total. The pod inventory aggregates `PodCount` across `Running`, `Queuing`, `Creating`, `Initializing`, and `Dequeuing` jobs via `DLC.jobs(show_own=False)`.

### Quota-Aware `batch_cli` Slot Accounting (`pai_lib/probe.py`)
When `codex-orchestrator` polls `pai_dlc_adapter.py probe`:
- **Zero Self-Collision**: Virtual slots currently leased by active managed attempts (`active_attempts[].gpu_ids`) are **never** marked `external_busy=true`, eliminating false `external_collision` and self-preemption under `yield_gpu`/`preempt_gpu`.
- The adapter converts cluster-wide free pod capacity to job capacity using `pod_count` before applying the queue budget.
- **Queue Throttling (`max_queued_jobs`)**:
  - `max_queued_jobs: 0` — Dispatch only when the capacity probe reports space for all pods of a job.
  - `max_queued_jobs: 1` — Allow at most 1 managed job to queue when full; mark remaining unleased virtual slots `external_busy=true` so the scheduler does not flood the queue.
  - Omitted — Defaults to `max_concurrent_jobs`.

---

## 3. PAI DSW Inspection (`pai_dsw.ListInstances` / `GetInstance`)

`pai_ctl.py dsw` queries `alibabacloud_pai_dsw20220101` (`pai-dsw.<region>.aliyuncs.com`) to list DSW instances, specs, status, mounts, and private IPs.

> **Visibility Caveat**: On Hangzhou, if the gateway's `CredentialsURI` RAM principal does not own the DSW instance (or lacks workspace-wide DSW read scope), `ListInstances` returns `[]` cleanly (`ok: true`) rather than failing. Use `pai_ctl.py dsw --instance-id <id>` when targeting a known instance ID.

---

## 4. `pai_ctl.py` Operator Recipes (`v2.1.0`)

All subcommands accept `-f/--format table|json`, `-p/--profile hz|wlcb|sh` (or full `hangzhou-ppu|ulanqab-a100|shanghai-l20z`), and `--gateway auto|root@<DSW_IP> [--gateway-port <PORT>]` **before or after** the subcommand. When run from a workspace with `AGENTS.md`, `--gateway` auto-resolves the live DSW SSH target, auto-selects a working remote Python with Aliyun SDKs, strips gateway proxy env vars, and prefers VPC endpoints (`--public-endpoint` opts out). Job commands accept either positional `<job_id>` or `--job-id <job_id>`.

```bash
CTL=~/.gemini/config/skills/aliyun-pai/scripts/pai_ctl.py

# 1. Parallel multi-cluster overview (quota + active jobs + optional DSW host health / DSW list)
python3 -B "$CTL" overview --include-host [--profiles hz,wlcb,sh] [--include-dsw] [--limit 20]

# 2. DSW host health probe (auto-locates ppu-smi/nvidia-smi/tmux, CPFS/OSS disk, training procs)
python3 -B "$CTL" host -p hz [--paths /mnt/cpfs /mnt/data] [--check-sdks]

# 3. Inspect Lingjun quota, per-node GPU availability, and active DLC pod count
python3 -B "$CTL" quota -p hz [--full]

# 4. List DLC jobs (Active, All, or comma-separated statuses; concise table by default)
python3 -B "$CTL" jobs -p hz --status Active --limit 20
python3 -B "$CTL" jobs -p wlcb --status Running,Queuing --name huaping --gpu-min 8 --since 24h

# 5. Inspect job summary / export round-trip-compatible CreateJob JSON template
python3 -B "$CTL" inspect -p hz --job-id <job_id>
python3 -B "$CTL" inspect -p hz <job_id> --export-template -f json > job.json

# 6. One-shot failure triage (summary + pods + job/pod events + failed-pod-first multiline logs)
python3 -B "$CTL" triage -p hz <job_id> --max-events 30 --max-lines 120

# 7. Individual events / logs / resilient polling wait
python3 -B "$CTL" events -p hz <job_id> [--pod <pod_id>] --max-events 50
python3 -B "$CTL" logs -p hz <job_id> [--pod <pod_id> | --all-pods] [--max-pods 4] --max-lines 200
python3 -B "$CTL" wait -p hz <job_id> --until running --interval 15 --timeout 300

# 8. Check CPFS / mount health, free GiB, and write permission
python3 -B "$CTL" mounts -p hz --paths /mnt/cpfs

# 9. Plan / server-dry-run / submit (supports --from-job, --cmd-file, repeatable --env KEY=VAL)
python3 -B "$CTL" plan -p hz --from-job <ref_job_id> --name my-run --cmd-file run.sh
python3 -B "$CTL" submit -p hz --server-dry-run --job-file examples/hangzhou-dlc-job-example.json
python3 -B "$CTL" submit -p hz --job-file job.json --env WANDB_MODE=offline --no-aimaster
python3 -B "$CTL" reconcile -p hz --display-name <name> --intent-file /mnt/cpfs/.../SUBMISSION_INTENT.json
python3 -B "$CTL" stop -p hz <job_id>

# 10. Atomic code snapshot onto CPFS (excludes .git / __pycache__, refuses symlinks)
python3 -B "$CTL" snapshot -p hz --src /mnt/cpfs/workspace/repo --dst /mnt/cpfs/workspace/snapshots/run-01

# 11. Query DSW instances
python3 -B "$CTL" dsw -p hz [--instance-id <id>] [--status Running]
```

## 5. `codex-orchestrator` `batch_cli` Protocol v1 Adapter

`scripts/pai_dlc_adapter.py` implements all 9 Protocol v1 actions (`preflight`, `probe`, `submit`, `cancel`, `pull`, `sync`, `mirror`, `relay_pull`, `relay_push`) in both direct and SSH gateway modes, including single-file cross-backend `relay_pull` / `relay_push` (`stage_dst_path`, `max_bytes`, `O_NOFOLLOW`, atomic `os.replace`).

```bash
co dispatch validate --cluster cluster.json --manifest manifest.json
co dispatch plan --cluster cluster.json --manifest manifest.json --live-probe
co dispatch start --cluster cluster.json --manifest manifest.json --run-dir ./run --sync
co dispatch wait --run-dir ./run --until terminal --timeout 1800
co dispatch receipt --run-dir ./run --task <task_id>
```
