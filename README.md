# Aliyun PAI Agent Skill & Operator CLI (`v2.1.0`)

A standalone, zero-dependency (pure Python 3.9+ stdlib core) Agent Skill and operator CLI for **Alibaba Cloud PAI** (DLC batch clusters, PAI Studio quotas, and PAI DSW instances), plus a `codex-orchestrator` `batch_cli` Protocol v1 adapter.

## Highlights

- **16 Parameterized CLI Commands (`scripts/pai_ctl.py`)**: `overview`, `host`, `quota`, `dsw`, `jobs`, `inspect`, `events`, `logs`, `triage`, `wait`, `plan`, `submit`, `reconcile`, `stop`, `mounts`, `snapshot`.
- **Zero-Install Remote Gateway Execution**: Streams an in-memory ~15 KB ZIP bundle of `pai_lib/` over SSH stdin—no remote installation required. Automatically selects a remote Python interpreter with Aliyun SDKs installed, strips interfering gateway proxy env vars, prefers fast `-vpc` endpoints, and recovers JSON cleanly from MOTD/warning output.
- **Ergonomic & Agent-Safe CLI**:
  - Global flags (`-p/--profile`, `-f/--format`, `--gateway`, `--timeout`, `--vpc`/`--public-endpoint`, `--agents-file`, `--profiles-file`) work **before or after** any subcommand.
  - Job commands accept either positional `<job_id>` or `--job-id <job_id>`.
  - `jobs --status` accepts `Active`, `All`, or comma-separated statuses (`Running,Queuing,Creating,Initializing`) with `--name`, `--user`, `--gpu-min`, and `--since` filters.
  - Concise human/agent-readable default tables (with `--full` and `--format json` available) and readable multi-line pod logs.
- **Decoupled Private Config**: No organization IDs, VPCs, buckets, or DSW IPs are hardcoded in this repository. Store private cluster defaults in `~/.config/aliyun-pai/profiles.json` (`chmod 600`) and live DSW SSH targets in your workspace `AGENTS.md`.
- **Idempotent & Safe Submissions**: Atomic `SUBMISSION_INTENT.json` locking, server-side `CreateJob(DryRun=True)` validation, single-attempt SDK calls (`autoretry=False, max_attempts=1`), `--from-job` cloning, and strict secret redaction.

## Quick Start

1. **Install as a Skill** (e.g. `~/.gemini/config/skills/aliyun-pai`):
   ```bash
   git clone https://github.com/yukki555/aliyun-pai.git ~/.gemini/config/skills/aliyun-pai
   ```

2. **Configure Your Private Cluster Overlay** (optional, stays outside Git):
   ```bash
   mkdir -p ~/.config/aliyun-pai
   cp ~/.gemini/config/skills/aliyun-pai/examples/local-profiles-example.json ~/.config/aliyun-pai/profiles.json
   chmod 600 ~/.config/aliyun-pai/profiles.json
   # Edit ~/.config/aliyun-pai/profiles.json with your workspace_id, resource_id, VPC, mounts, and SDK venv paths
   ```

3. **Run Operator Commands** (auto-resolves DSW SSH target from workspace `AGENTS.md` or pass `--gateway root@<IP>`):
   ```bash
   CTL=~/.gemini/config/skills/aliyun-pai/scripts/pai_ctl.py

   # Multi-cluster overview (quota + active jobs + DSW host health in parallel)
   python3 -B "$CTL" overview --include-host

   # DSW host probe (auto-locates ppu-smi / nvidia-smi / tmux, CPFS/OSS disk, training procs)
   python3 -B "$CTL" host -p hz --check-sdks

   # Quota & filtered active DLC jobs
   python3 -B "$CTL" quota -p hz
   python3 -B "$CTL" jobs -p hz --status Active --limit 20

   # One-shot diagnostics & resilient job polling
   python3 -B "$CTL" triage -p hz <job_id> --max-events 30 --max-lines 120
   python3 -B "$CTL" wait -p hz <job_id> --until running --interval 15 --timeout 300

   # Clone a verified job spec & server-side DryRun validate
   python3 -B "$CTL" submit -p hz --from-job <ref_job_id> --name my-run --cmd-file run.sh --server-dry-run
   ```

## Testing

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s scripts -p 'test_*.py' -v
```

## Documentation

- [SKILL.md](SKILL.md) — Agent skill entrypoint, architecture, and mandatory safety rules
- [references/clusters-and-mounts.md](references/clusters-and-mounts.md) — Profiles, local overlays, VPC/mounts, and CPFS vs `ossfs2` storage matrix
- [references/dlc-api-and-runbook.md](references/dlc-api-and-runbook.md) — PAI DLC `CreateJob` schema, PPU runtime, status mapping, and triage runbook
- [references/dsw-quota-and-auth.md](references/dsw-quota-and-auth.md) — CredentialsURI auth, Lingjun per-node quota probing, CLI recipes, and `batch_cli` adapter
