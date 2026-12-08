---
name: aliyun-pai
description: Operate Aliyun PAI DSW instances, PAI DLC batch clusters (Hangzhou PPU-ZW810E, Ulanqab A100, Shanghai L20Z), PAI Studio quotas, CPFS/OSS (ossfs2) storage safety, the standalone `pai_ctl.py` operator CLI, and the `pai_dlc_adapter.py` `batch_cli` Protocol v1 adapter for `codex-orchestrator`. Use when inspecting quotas/DSW/DLC jobs, troubleshooting events or logs, validating or submitting DLC jobs, checking CPFS vs OSS storage paths, or wiring Aliyun DLC into `co dispatch` / `/dispatch`.
---

# Aliyun PAI Operations (`v2.1.0`)

Standalone Aliyun PAI skill cleanly decoupled from `codex-orchestrator` and from user-specific SSH host inventories. All PAI credentials, cluster profiles, SDK wrappers, quota occupancy, DSW host probing, and gateway transport live strictly inside this skill; live DSW SSH addresses and ports are auto-resolved from the active workspace's `AGENTS.md`.

## Architecture

```text
scripts/pai_lib/ (pure-stdlib core; Aliyun SDKs imported lazily)
  ├── profiles.py   # hangzhou-ppu (hz), ulanqab-a100 (wlcb), shanghai-l20z (sh), AGENTS.md auto-gateway & VPC endpoints
  ├── client.py     # CredentialsURI/STS auth, automatic proxy bypass + DLC, PAIStudio, PAIDSW wrappers
  ├── jobs.py       # CreateJob payload, SDK validate(), SUBMISSION_INTENT.json, DryRun, snapshot
  ├── probe.py      # preflight, smart failed-pod + events diagnostics, quota-aware occupancy
  ├── host.py       # zero-install DSW host health probe (ppu-smi/nvidia-smi, mounts, training procs, tmux, SDK scan)
  ├── ops.py        # multi-status filtering, concise job/quota summaries, template round-trip, triage & multi-cluster snapshots
  ├── transfer.py   # hardened tar-stream sync/pull/mirror + single-file relay_pull/relay_push
  ├── gateway.py    # hardened SSH command, auto remote Python SDK selection, noise-resistant JSON framing
  ├── adapter.py    # codex-orchestrator v4.2.0 BatchCliBackend Protocol v1 dispatcher
  └── cli.py        # standalone operator CLI backend

Entrypoints:
  - scripts/pai_ctl.py         -> Human / agent PAI operator CLI (direct, --gateway SSH, or auto from AGENTS.md)
  - scripts/pai_dlc_adapter.py -> codex-orchestrator batch_cli Protocol v1 adapter
```

## Tool Selection & Server Discovery

- **Never Write Ad-Hoc Inline Python/Bash PAI Scripts**: Do **not** write `python3 -c` parsers, inline `alibabacloud_*` SDK snippets, manual `sleep`/`while` polling loops, or raw `ssh ... ppu-smi/nvidia-smi/df/ps` one-liners for routine PAI checks. Always call `scripts/pai_ctl.py` with query flags—it returns concise, readable tables by default and structured JSON with `--format json`.
- **Auto-Resolve Server SSH Targets & Private Overlays**: Never hardcode user DSW IPs, SSH ports, or private cluster IDs in this skill—DSW IPs rotate across restarts and private workspace/quota/VPC/mount settings belong outside Git. Store private profile overrides in `~/.config/aliyun-pai/profiles.json` (`chmod 600`, see [examples/local-profiles-example.json](examples/local-profiles-example.json), overridable via `--profiles-file` / `PAI_PROFILES_FILE` / workspace `aliyun-pai.local.json`). When run from a workspace with `AGENTS.md`, `pai_ctl.py` automatically resolves `Hangzhou` / `Ulanqab` / `Shanghai` SSH targets & ports, selects a working remote Python with Aliyun SDKs, bypasses gateway `http_proxy`/`https_proxy`, and uses fast `-vpc` endpoints automatically. Explicit `--gateway root@<IP> [--gateway-port <PORT>]` always overrides auto-discovery.
- **Global Flags Work Anywhere**: `-p/--profile` (`hz`/`hangzhou-ppu`, `wlcb`/`ulanqab-a100`, `sh`/`shanghai-l20z`), `-f/--format` (`table`|`json`), `--gateway`, `--timeout`, `--vpc`/`--public-endpoint` are accepted **before or after** any subcommand. Job-targeted commands (`inspect`, `update`, `events`, `logs`, `triage`, `wait`, `stop`) accept either positional `<job_id>` or `--job-id <job_id>`.

### High-Frequency `pai_ctl.py` Quick Reference (`CTL=~/.gemini/config/skills/aliyun-pai/scripts/pai_ctl.py`)

```bash
# Multi-cluster dashboard (quota + active jobs + optional DSW GPU/disk health in parallel)
python3 -B "$CTL" overview --include-host

# DSW host health (auto-locates ppu-smi / nvidia-smi / DSW tmux, CPFS/OSS disk, training procs)
python3 -B "$CTL" host -p hz [--check-sdks]

# Quota / node GPU histogram & active/filtered DLC jobs (table includes Priority; --status Active covers all queuing/running states; --since accepts 24h/7d or ISO-8601 e.g. 2026-12-08T00:00:00+08:00; default lists workspace jobs unless --show-own)
python3 -B "$CTL" quota -p hz
python3 -B "$CTL" jobs -p hz --status Active --limit 20 [--name SUBSTR] [--user SUBSTR] [--gpu-min N] [--since 24h]

# Update an existing DLC job (--priority 1..9, --accessibility PUBLIC|PRIVATE, --description TEXT; auto-verifies via GetJob)
python3 -B "$CTL" update -p hz --job-id <job_id> --priority 6 [--accessibility PUBLIC] [--description TEXT]
# Tip: Run `python3 -B "$CTL" <subcommand> --help` for exact flags instead of reading `pai_lib/*.py` source.

# One-shot diagnostics (inspect + pods + job/pod events + failed-pod-first multiline logs)
python3 -B "$CTL" triage -p hz <job_id> [--max-events 30] [--max-lines 120]

# Resilient polling (replaces sleep/while scripts; auto-attaches triage diagnostics on failure)
python3 -B "$CTL" wait -p hz <job_id> --until running --interval 15 --timeout 300

# Clone verified job spec + validate (DryRun=True) + submit (supports --cmd-file, --env KEY=VAL)
python3 -B "$CTL" submit -p hz --from-job <ref_job_id> --name <run> --cmd-file run.sh --pods 1 --gpu 16 --server-dry-run
```

- **Multi-task DAG sweeps, hybrid DSW + DLC orchestration, or `codex-rsi` v2 receipts**: use `co dispatch` (`codex-orchestrator v4.2.0+`) with `"backend": "batch_cli"` pointing `adapter_argv` at `["python3", "~/.gemini/config/skills/aliyun-pai/scripts/pai_dlc_adapter.py"]` and filling `gateway_ssh_target` / `gateway_ssh_port` from workspace `AGENTS.md`.

## Mandatory Safety Rules

1. **Public Accessibility**: Always set `Accessibility="PUBLIC"` on shared team workspaces so teammates can view and stop jobs; `pai_lib` runs a post-create `GetJob` check and warns on mismatch.
2. **Single-Attempt API Calls**: Every Alibaba Cloud SDK request uses `RuntimeOptions(autoretry=False, max_attempts=1)` with explicit connect/read timeouts.
3. **Idempotent Submission**: Claim `SUBMISSION_INTENT.json` atomically (`O_EXCL`) before `CreateJob`; reconcile ambiguous failures via `ListJobs(show_own=False, start_time="1970-01-01T00:00:00Z")` before retrying. Local `--dry-run` and server `--server-dry-run` (`DryRun=True`) never poison `SUBMISSION_INTENT.json`.
4. **Probe GPU Capacity Per Node**. Use `PAIStudio.list_nodes(quota_id=..., verbose=True)` to match the PAI Console's GPU availability histogram, exclude unschedulable nodes, and account for fragmentation when placing pods. `pai_ctl.py quota` reports the node summary and histogram when available. Fall back to `ListQuotas(verbose=True)`, where `NodeStatistics.EmptyNodeNum` can report zero on Lingjun when every node runs a 0-GPU ancestor CPU workload (`AncestorQuotaWorkloadNum >= 1`). The quota fallback checks for this case and uses aggregate GPU headroom. If quota capacity is unavailable, use the configured `quota_total_pods` and `ListJobs(show_own=False)` pod inventory. Never call `GetQuota`, which returns `403 RAMForbidden` on Hangzhou.
5. **Validate Before Submitting**: Run `pai_ctl.py plan` or `pai_ctl.py submit --server-dry-run` (`CreateJob(DryRun=True)`) on any new spec/mount/VPC before submitting real pods.
6. **Storage Safety (CPFS First)**: Prefer CPFS when capacity permits. Never write MP4, HDF5, SQLite, `zipfile`, or symlinks directly onto `ossfs2`—stage in `/tmp` and copy flat files. Never assume DSW FUSE mounts appear automatically in DLC containers.
7. **Distributed Env & Multi-Pod Hygiene**: Normalize `NODE_RANK=${NODE_RANK:-${RANK:-0}}` and `NNODES=${NNODES:-${WORLD_SIZE:-1}}` before `torchrun`; strip distributed env vars (incl. `GROUP_WORLD_SIZE`, `NODE_RANK`) for single-PPU packed workers or PyTorch Lightning. Isolate per-rank logs/markers when `pod_count > 1`.
8. **Zero Secret Leaks**: Never print AccessKeys, STS tokens, or `CredentialsURI` endpoints; never commit secrets into configs or logs.

## Reference Guide

- **Clusters, VPCs, mounts, Ulanqab quirks & CPFS vs `ossfs2` benchmarks**: [references/clusters-and-mounts.md](references/clusters-and-mounts.md)
- **PAI DLC API schema, AIMaster/SanityCheck, PPU-ZW810E runtime & triage runbook**: [references/dlc-api-and-runbook.md](references/dlc-api-and-runbook.md)
- **PAI DSW API, Quota probing, CredentialsURI auth & `pai_ctl.py` recipes**: [references/dsw-quota-and-auth.md](references/dsw-quota-and-auth.md)
- **Hybrid `ssh_host` + `batch_cli` inventory example**: [examples/hybrid-cluster-example.json](examples/hybrid-cluster-example.json)
- **Standalone Hangzhou 16-PPU job template**: [examples/hangzhou-dlc-job-example.json](examples/hangzhou-dlc-job-example.json)
