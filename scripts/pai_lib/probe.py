from datetime import datetime, timezone
import errno
from itertools import islice
import math
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tempfile
import time
import warnings

from .client import PAIStudio, _extract_pod_count, is_missing_sdk_error, occupied_pods, quota_unavailable
from .common import (LOG_BYTES, STATUSES, absolute_path, failure, integer, map_dlc_status, mount_info,
                     object_value, optional_json, read_tail, redact_secrets, request_secrets,
                     response, sanitize, string_list, string_value, text_value, under_root,
                     validate_config)
from .jobs import task_environment

TERMINAL_JOB_STATES = frozenset({"succeeded", "failed", "cancelled"})


def preflight(request, sdk_factory):
    root = validate_config(request)
    config = request["config"]
    rendered = text_value(request.get("rendered_cmd"), "rendered_cmd")
    setup = text_value(request.get("setup_cmd"), "setup_cmd")
    if config.get("dry_run"):
        info = {"dry_run": True}
    else:
        info = mount_info(root, require_write=True)
        if info["mount_error"]:
            return failure(info["mount_error"], **info)
        for mount in config.get("check_mounts", []):
            checked = mount_info(absolute_path(mount, "check_mounts entry"))
            if checked["mount_error"]:
                return failure(checked["mount_error"], **{**info, "mount_error": checked["mount_error"]})
        sdk_factory().list_page(page_size=1)
    if setup.strip() or rendered.strip():
        shell = shutil.which("bash") or "/bin/sh"
        script = "\n".join(("set -e", "set +u", setup, "set +u", rendered))
        with tempfile.TemporaryFile() as output:
            result = subprocess.run([shell, "-c", script], cwd=root,
                                    env={**os.environ, **task_environment(request)},
                                    stdin=subprocess.DEVNULL, stdout=output,
                                    stderr=subprocess.STDOUT, check=False, shell=False,
                                    timeout=request.get("timeout_s"))
            if result.returncode:
                return failure(f"Preflight command exited with {result.returncode}: {read_tail(output)}", **info)
    return response(**info)


def markers_present(root, item):
    markers = string_list(item.get("done_markers", []), "done_markers")
    if not markers:
        return False
    out_dir = under_root(root, item.get("out_dir"), "out_dir")
    paths = [under_root(out_dir, marker, "done marker") for marker in markers]
    return all(path.exists() for path in paths)


def select_diagnostic_pods(job):
    pods = job.get("Pods") or job.get("JobPods") or []
    if isinstance(pods, dict):
        pods = pods.get("Pod") or []
    return sorted((pod for pod in pods if isinstance(pod, dict) and pod.get("PodId")),
                  key=pod_priority)


def pod_priority(pod):
    if str(pod.get("Status", pod.get("PodStatus", pod.get("Phase", "")))).lower() in ("failed", "error"):
        return 0
    names = [str(pod.get(key, "")).lower() for key in ("PodId", "PodName", "Name", "Type", "Role")]
    if any(name in ("chief", "master") or name.endswith(("chief-0", "master-0")) for name in names):
        return 1
    return 2


def _failure_details(job, pod, sdk, job_id, pod_id):
    lines = []
    errors = []
    for label, item in (("Job", job), ("Pod", pod)):
        for field in ("ReasonCode", "ReasonMessage"):
            if item.get(field):
                lines.append(f"{label} {field}: {item[field]}")
    calls = [("GetJobEvents", lambda: sdk.job_events(job_id, max_events_num=5))]
    if pod_id:
        calls.append(("GetPodEvents", lambda: sdk.pod_events(
            job_id, pod_id, pod_uid=pod.get("PodUid"), max_events_num=5)))
    for label, query in calls:
        try:
            lines.extend(f"{label}: {event}" for event in query()[-5:])
        except Exception as error:
            errors.append(f"{label} failed: {error}")
    return lines, errors


def _local_logs(attempt_dir, multi_pod, warnings):
    ranked = []
    if multi_pod:
        for path in attempt_dir.glob("run.rank-*.log"):
            match = re.fullmatch(r"run\.rank-([0-9]+)\.log", path.name)
            if match is None:
                continue
            rank = int(match[1])
            done_name = f"done.rank-{match[1]}.json"
            try:
                done = optional_json(under_root(attempt_dir, done_name, done_name))
            except (OSError, ValueError) as error:
                warnings.append(f"Could not read {done_name}: {error}")
                done = None
            failed = isinstance(done, dict) and type(done.get("exit_code")) is int and done["exit_code"] != 0
            ranked.append((0 if failed else 1 if rank == 0 else 2, rank, path.name))
    return [name for _, _, name in sorted([*ranked, (1, -1, "run.log")])]


def _iso_epoch(value):
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.timestamp()
        except (OSError, OverflowError, ValueError):
            pass
    return None


def _telemetry_number(value):
    if type(value) in (int, float) and _number(value) is not None:
        return value
    return None


def _read_telemetry(attempt_dir, observation, max_age, now):
    try:
        sample = optional_json(under_root(attempt_dir, "telemetry.json", "telemetry.json"))
    except (OSError, ValueError, RuntimeError):
        return None
    ts = _telemetry_number(sample.get("ts")) if isinstance(sample, dict) else None
    if ts is None or now - ts > max_age:
        return None
    observation["telemetry_at"] = float(ts)
    for key, convert in (("gpu_utilization_pct", float), ("gpu_memory_used_mb", int)):
        value = _telemetry_number(sample.get(key))
        if value is not None and value >= 0:
            observation[key] = convert(value)
    storage = _telemetry_number(sample.get("storage_write_bytes"))
    return int(storage) if storage is not None and storage >= 0 else None


def _progress_files(root, item, attempt_dir):
    watched = {}

    def record(path, file_stat):
        if stat.S_ISREG(file_stat.st_mode) and not (
                path.parent == attempt_dir and
                (path.name == "telemetry.json" or path.name.startswith("telemetry.json.tmp."))):
            watched[path] = file_stat

    def scan(directory):
        try:
            with os.scandir(directory) as entries:
                for entry in islice(entries, 64):
                    try:
                        record(directory / entry.name, entry.stat(follow_symlinks=False))
                    except OSError:
                        continue
        except OSError:
            pass

    out_dir = None
    if item.get("out_dir"):
        try:
            out_dir = under_root(root, item["out_dir"], "out_dir").resolve()
        except (OSError, ValueError, RuntimeError):
            pass
    if out_dir is not None:
        scan(out_dir)

    for value in item.get("progress_paths") or ():
        try:
            path = Path(string_value(value, "progress path"))
            if not path.is_absolute():
                if out_dir is None:
                    continue
                path = under_root(out_dir, value, "progress path").resolve()
            else:
                path = absolute_path(value, "progress path").resolve()
            file_stat = path.stat()
        except (OSError, ValueError, RuntimeError):
            continue
        if stat.S_ISDIR(file_stat.st_mode):
            if path != out_dir:
                scan(path)
        else:
            record(path, file_stat)
    return watched.values()


def probe_attempt(root, item, sdk, dry_run, *, secrets=(), pod_count=1,
                  telemetry_max_age_s=300, now=None):
    secrets = sorted(set(secrets) | set(getattr(sdk, "secrets", [])), key=len, reverse=True)
    job_id = item.get("external_job_id") or item.get("job_id")
    status_warnings = []
    job = pod = None
    pod_id = None
    pod_log_empty = False
    raw_status = None
    log = ""
    attempt_dir = under_root(root, item["attempt_dir"], "attempt_dir") if item.get("attempt_dir") else None
    done = optional_json(under_root(attempt_dir, "done.json", "done.json")) if attempt_dir else None
    done_exit = None
    if done is not None:
        done_exit = integer(object_value(done, "done.json").get("exit_code"), "done.json exit_code")
    markers = markers_present(root, item)
    if dry_run or (isinstance(job_id, str) and job_id.startswith(("dryrun-", "server-dryrun-"))):
        if done_exit is not None:
            raw_status = "Succeeded" if done_exit == 0 else "Failed"
        else:
            raw_status = "Succeeded" if markers else "Running"
    else:
        job = sdk.get(string_value(job_id, "external_job_id"), need_detail=True)
        raw_status = job.get("Status")
        pods = select_diagnostic_pods(job)
        pod_id = item.get("pod_id") or (pods[0]["PodId"] if pods else None)
        pod = next((entry for entry in pods if entry["PodId"] == pod_id), {})
        if pod_id:
            try:
                log = sdk.logs(job_id, pod_id, pod.get("PodUid"), max_lines=100)
            except Exception as error:
                status_warnings.append(f"GetPodLogs failed: {error}")
        pod_log_empty = not log.strip()
    observation = {}
    if attempt_dir:
        multi_pod = (_extract_pod_count(job) or item.get("pod_count") or pod_count) > 1
        if log.strip():
            names = ["run.log", "run.rank-0.log"] if multi_pod else ["run.log"]
        else:
            names = _local_logs(attempt_dir, multi_pod, status_warnings)
        for name in names:
            try:
                with under_root(attempt_dir, name, name).open("rb") as stream:
                    log_stat = os.fstat(stream.fileno())
                    if not log.strip():
                        log = read_tail(stream)
                    if not observation or log.strip():
                        observation.update(log_size=log_stat.st_size, log_mtime=log_stat.st_mtime)
                    if log.strip():
                        break
            except (OSError, ValueError) as error:
                if not isinstance(error, FileNotFoundError):
                    status_warnings.append(f"Could not read {name}: {error}")
    storage_write_bytes = None
    if attempt_dir:
        storage_write_bytes = _read_telemetry(
            attempt_dir, observation, telemetry_max_age_s, time.time() if now is None else now)
    files = _progress_files(root, item, attempt_dir.resolve() if attempt_dir else None)
    if files:
        observation["progress_mtime"] = round(max(entry.st_mtime for entry in files), 3)
    if files or storage_write_bytes is not None:
        observation["progress_bytes"] = sum(entry.st_size for entry in files) + (storage_write_bytes or 0)
    with warnings.catch_warnings(record=True) as mapped_warnings:
        warnings.simplefilter("always")
        mapped_status = map_dlc_status(raw_status)
    if mapped_status is None:
        message = str(mapped_warnings[0].message)
        return None, sanitize(" | ".join([*status_warnings, message]), secrets)
    status, active, exit_code = mapped_status
    if job is not None and status != "queued":
        running_started_at = _iso_epoch(job.get("GmtRunningTime"))
        if running_started_at is not None:
            observation["running_started_at"] = running_started_at
    if not active and status != "cancelled" and done_exit is not None:
        if done_exit:
            status, exit_code = "failed", done_exit
        elif status == "succeeded":
            exit_code = done_exit
    if job is not None and (status == "failed" or pod_log_empty):
        lines, errors = _failure_details(job, pod, sdk, job_id, pod_id)
        log = "\n".join(filter(None, (log, *lines)))
        status_warnings.extend(errors)
    observation.update(job_state=status,
                       log_tail=sanitize(log, secrets)[-LOG_BYTES:])
    if item.get("attempt") is not None:
        observation["attempt"] = integer(item["attempt"], "attempt")
    if exit_code is not None:
        observation["exit_code"] = exit_code
    if item.get("done_markers"):
        observation["done_markers_present"] = markers
    return observation, sanitize(" | ".join(status_warnings), secrets) or None


def probe(request, sdk_factory, studio_factory=None):
    root = absolute_path(request.get("work_root"), "work_root")
    info = mount_info(root)
    if info["mount_error"]:
        return failure(info["mount_error"], attempts={}, existing_done_tasks=[], gpus=[], **info)
    config = request["config"]
    dry_run = config.get("dry_run", False)
    telemetry_interval = integer(config.get("telemetry_interval_s", 60), "telemetry_interval_s", 0)
    sdk = None if dry_run else sdk_factory()
    attempts = {}
    probe_warnings = []
    secrets = list(request_secrets(request))
    active_attempts = request.get("active_attempts", [])
    for item in active_attempts:
        item = object_value(item, "active_attempts entry")
        task_id = string_value(item.get("task_id"), "task_id")
        try:
            observation, warning = probe_attempt(
                root, item, sdk, dry_run, secrets=secrets, pod_count=config.get("pod_count", 1),
                telemetry_max_age_s=max(300, 3 * telemetry_interval))
        except Exception as error:
            observation, warning = None, redact_secrets(error)
        if observation is not None:
            attempts[task_id] = observation
        if warning:
            probe_warnings.append(f"{task_id}: {warning}")
    done = [string_value(item.get("task_id"), "task_id") for item in request.get("marker_checks", [])
            if markers_present(root, object_value(item, "marker_checks entry"))]
    host = object_value(request.get("host", {}), "host")
    slots = request.get("gpu_ids", host.get("gpu_ids"))
    if slots is not None and (
            not isinstance(slots, list) or any(type(slot) is not int or slot < 0 for slot in slots)):
        raise ValueError("gpu_ids must be a list of non-negative integers")
    concurrency = request.get("max_concurrent_jobs")
    if concurrency is None:
        concurrency = config.get("max_concurrent_jobs")
    if concurrency is None:
        concurrency = len(slots) if slots is not None else 1
    concurrency = integer(concurrency, "max_concurrent_jobs")
    if slots is None:
        slots = [] if request.get("accelerator") == "cpu" else range(concurrency)
    managed_ids = string_list(request.get("all_managed_job_ids", []), "all_managed_job_ids")
    gpus, capacity_warnings, capacity = _slot_occupancy(
        slots, active_attempts, attempts, config, max_concurrent_jobs=concurrency,
        sdk=sdk, studio=studio_factory, dry_run=dry_run, all_managed_job_ids=managed_ids)
    return response(attempts=attempts, existing_done_tasks=done, gpus=gpus, cluster_capacity=capacity,
                    warning=" | ".join(probe_warnings + capacity_warnings) or None, **info)


def _gpu_count(resource):
    if isinstance(resource, dict):
        return resource.get("GPU", resource.get("Gpu", resource.get("gpu")))
    if isinstance(resource, list):
        for entry in resource:
            if (isinstance(entry, dict) and
                    str(entry.get("ResourceType", entry.get("Name", ""))).lower() == "gpu"):
                return entry.get("Amount", entry.get("Value"))
    return resource


def _number(value):
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def summarize_node_capacity(nodes, *, pod_gpu=None):
    if not isinstance(nodes, (list, tuple)) or not nodes or not all(isinstance(node, dict) for node in nodes):
        return None

    pod_gpu = _number(pod_gpu)
    count_pods = pod_gpu is not None and pod_gpu > 0
    histogram = {}
    ready_nodes = gpu_empty_nodes = available_gpu = schedulable_pods = 0
    total_gpu = total_pods = 0
    available_gpu_exact = 0.0
    for node in nodes:
        status = str(node.get("NodeStatus", "")).strip().lower()
        order = str(node.get("OrderStatus", "")).strip().lower()
        if (status not in ("", "ready") or order in ("expired", "released", "stopped") or
                node.get("Unschedulable") or node.get("IsCordoned")):
            continue

        ready_nodes += 1
        gpu = node.get("GPU")
        cap = _number(gpu)
        if cap is None:
            cap = _number(_gpu_count(gpu)) or 0.0
        cap = max(0.0, cap)
        usage = (_number(node.get(key)) for key in ("RequestGPU", "AllocatedGPU", "LimitGPU"))
        used = max(0.0, next((value for value in usage if value is not None), 0.0))
        free_exact = max(0.0, cap - used)
        free_whole = math.floor(free_exact + 1e-9)
        histogram[free_whole] = histogram.get(free_whole, 0) + 1
        total_gpu += math.floor(cap + 1e-9)
        available_gpu += free_whole
        available_gpu_exact += free_exact
        if cap > 0 and used <= 1e-9:
            gpu_empty_nodes += 1
        if count_pods:
            total_pods += int((cap + 1e-9) // pod_gpu)
            schedulable_pods += int((free_exact + 1e-9) // pod_gpu)

    return {
        "total_nodes": len(nodes),
        "ready_nodes": ready_nodes,
        "unready_nodes": len(nodes) - ready_nodes,
        "gpu_empty_nodes": gpu_empty_nodes,
        "total_gpu": total_gpu,
        "available_gpu": available_gpu,
        "available_gpu_exact": round(available_gpu_exact, 3),
        "pod_gpu": int(pod_gpu) if count_pods else None,
        "total_pods": total_pods if count_pods else None,
        "schedulable_pods": schedulable_pods if count_pods else None,
        "node_gpu_availability": [
            {"available_gpu": gpu, "nodes": count}
            for gpu, count in sorted(histogram.items(), reverse=True)
        ],
    }


def _quota_headroom(quota, pod_gpu):
    details = quota.get("QuotaDetails") or {}
    node_stats = details.get("NodeStatistics") or {}
    empty = node_stats.get("EmptyNodeNum")
    if empty is not None:
        empty = int(empty)
        if empty != 0 or pod_gpu <= 0:
            return max(0, empty)
        ancestors = details.get("AncestorsAllocatedQuota") or {}
        if not isinstance(ancestors, dict):
            return 0
        ancestor_cpu = _number(ancestors.get("CPU")) or 0
        ancestor_gpu = _gpu_count(ancestors)
        allocated_nodes = _number(node_stats.get("AllocatedNodeNum")) or 0
        min_nodes = _number(node_stats.get("ActualMinNodeNum")) or 0
        if not (ancestor_cpu > 0 and (ancestor_gpu is None or _number(ancestor_gpu) == 0) and
                allocated_nodes >= min_nodes > 0):
            return 0
    if pod_gpu <= 0:
        return None
    for actual, allocated in _quota_gpu_counts(quota):
        return max(0, int((float(actual) - float(allocated)) // pod_gpu))
    return None


def _quota_gpu_counts(quota):
    for scope in (quota.get("QuotaDetails") or {}, quota):
        actual = _gpu_count(_first_value(scope, "ActualMinQuota", "ActualGpu", "ActualGPU", "Actual"))
        allocated = _gpu_count(_first_value(scope, "AllocatedQuota", "AllocatedGpu", "AllocatedGPU", "Allocated"))
        if actual is not None and allocated is not None:
            yield actual, allocated


def _quota_capacity(quota, pod_gpu):
    for actual, allocated in _quota_gpu_counts(quota):
        actual, allocated = _number(actual), _number(allocated)
        if actual is not None and allocated is not None:
            total_gpus = max(0, math.floor(actual + 1e-9))
            free_gpus = math.floor(max(0.0, actual - allocated) + 1e-9)
            total_pods = int(actual // pod_gpu) if pod_gpu > 0 else None
            return total_gpus, free_gpus, total_pods
    return None, None, None


def _first_value(mapping, *keys):
    return next((mapping[key] for key in keys if mapping.get(key) is not None), None)


def _is_terminal(obs):
    state = obs.get("job_state") if isinstance(obs, dict) else None
    return isinstance(state, str) and state in TERMINAL_JOB_STATES


def _is_definitely_not_queued(obs):
    state = obs.get("job_state") if isinstance(obs, dict) else None
    return isinstance(state, str) and (state == "running" or state in TERMINAL_JOB_STATES)


def _managed_job_states(active_attempts, observations, all_job_ids, sdk, warnings):
    known_tasks = set()
    by_job = {}
    without_job = []
    for item in active_attempts:
        task_id = item.get("task_id")
        known_tasks.add(task_id)
        obs = observations.get(task_id)
        job_id = item.get("external_job_id") or item.get("job_id")
        if job_id:
            if job_id not in by_job or by_job[job_id] is None:
                by_job[job_id] = obs
        else:
            without_job.append(obs)
    without_job.extend(obs for task_id, obs in observations.items() if task_id not in known_tasks)
    for job_id in dict.fromkeys(all_job_ids):
        if job_id in by_job:
            continue
        by_job[job_id] = None
        if sdk is not None and not job_id.startswith(("dryrun-", "server-dryrun-")):
            try:
                status = map_dlc_status(sdk.get(job_id, need_detail=False).get("Status"))
                if status is not None:
                    by_job[job_id] = {"job_state": status[0]}
            except Exception as error:
                warnings.append(f"GetJob failed for managed job {job_id}: {error}")
    return [*by_job.values(), *without_job]


def compute_slot_occupancy(slots, active_attempts, attempts_obs, config, *,
                           max_concurrent_jobs, sdk=None, studio=None, dry_run=False):
    gpus, warnings, _ = _slot_occupancy(slots, active_attempts, attempts_obs, config,
                                       max_concurrent_jobs=max_concurrent_jobs, sdk=sdk, studio=studio,
                                       dry_run=dry_run)
    return gpus, warnings


def _quota_probe_warning(method, error, config):
    if is_missing_sdk_error(error, PAIStudio.PACKAGE):
        return f"{method} unavailable because the PAIStudio SDK package {PAIStudio.PACKAGE} is missing."
    if quota_unavailable(error):
        if config.get("gateway_sdk_paths"):
            return f"{method} unavailable. Check PAIStudio SDK availability and quota permissions on the gateway."
        return None
    return f"{method} failed: {error}"


def analyze_quota_queue(jobs, *, resource_id=None, managed_job_ids=(),
                        physical_free_pods=None, our_priority=None, now=None):
    managed = set(managed_job_ids)
    total = 0
    external = []
    for job in jobs:
        if not isinstance(job, dict):
            continue
        status = STATUSES.get(str(job.get("Status")).strip().lower())
        if status is None or status[0] != "queued":
            continue
        if resource_id and job.get("ResourceId") and job["ResourceId"] != resource_id:
            continue
        total += 1
        job_id = job.get("JobId")
        if not isinstance(job_id, str):
            job_id = None
        if job_id not in managed:
            priority = job.get("Priority")
            created_raw = job.get("GmtCreateTime")
            created_ts = _iso_epoch(created_raw)
            external.append((job_id, _extract_pod_count(job) or 1,
                             priority if type(priority) is int else 0,
                             created_ts,
                             created_raw.strip() if isinstance(created_raw, str) and created_ts is not None else None))

    if external:
        job_id, pods, priority, created, created_iso = min(
            external, key=lambda job: (-job[2], math.inf if job[3] is None else job[3], job[0] or ""))
    else:
        job_id = pods = priority = created = created_iso = None
    free = physical_free_pods or 0
    now = time.time() if now is None else now
    blocked = pods is not None and (
        (pods > free and (our_priority is None or priority >= our_priority)) or
        (free > 0 and created is not None and now - created >= 300))
    warning = None
    if blocked:
        queued_since = created_iso or (datetime.fromtimestamp(created, timezone.utc).isoformat()
                                       if created is not None else "unknown")
        warning = (f"Quota queue HoL-blocked by {job_id or 'an unknown job'} "
                   f"({pods} pods, priority {priority}, queued since {queued_since}); {free} physical pods idle")
    return {
        "queued_jobs_total": total,
        "external_queued_jobs": len(external),
        "external_queued_pods": sum(job[1] for job in external),
        "queue_head_blocked": blocked,
        "queue_head_job_id": job_id,
        "queue_head_pods": pods,
        "queue_head_priority": priority,
        "queue_head_created_at": created_iso,
        "queue_warning": warning,
    }


def list_quota_queue(sdk):
    return sdk.jobs(status="Queuing", show_own=False, start_time="1970-01-01T00:00:00Z")


def _slot_occupancy(slots, active_attempts, attempts_obs, config, *,
                    max_concurrent_jobs, sdk=None, studio=None, dry_run=False, all_managed_job_ids=()):
    pods_per_job = integer(config.get("pod_count", 1), "pod_count", 1)
    leased_slots = {slot for item in active_attempts for slot in item.get("gpu_ids", [])
                    if type(slot) is int}
    unleased_slots = [slot for slot in slots if slot not in leased_slots]
    capacity_warnings = []
    managed = _managed_job_states(active_attempts, attempts_obs, all_managed_job_ids,
                                  None if dry_run else sdk, capacity_warnings)
    active_managed = sum(not _is_terminal(obs) for obs in managed)
    our_queued = sum(not _is_definitely_not_queued(obs) for obs in managed)
    managed_headroom = max(0, max_concurrent_jobs - active_managed)
    quota_headroom = managed_headroom
    queue_headroom_jobs = None
    queue_info = analyze_quota_queue(())
    pod_gpu = integer(config.get("pod_gpu") or 0, "pod_gpu")
    cluster_free_pods = None
    total_gpus = free_gpus = total_pods = None
    capacity_source = "max_concurrent_jobs"
    histogram = {}
    if sdk is not None and not dry_run:
        if studio is not None and config.get("enable_quota_probe", True) and config.get("resource_id"):
            try:
                client = studio if hasattr(studio, "list_nodes") or hasattr(studio, "list_quotas") else studio()
                if pod_gpu > 0 and hasattr(client, "list_nodes"):
                    try:
                        nodes = client.list_nodes(quota_id=config["resource_id"], verbose=True)
                        summary = summarize_node_capacity(nodes, pod_gpu=pod_gpu)
                        if summary is not None:
                            cluster_free_pods = summary["schedulable_pods"]
                            capacity_source = "nodes"
                            total_gpus = summary["total_gpu"]
                            free_gpus = summary["available_gpu"]
                            total_pods = summary["total_pods"]
                            histogram = {str(row["available_gpu"]): row["nodes"]
                                         for row in summary["node_gpu_availability"]}
                    except Exception as error:
                        warning = _quota_probe_warning("ListNodes", error, config)
                        if warning:
                            capacity_warnings.append(warning)
                if cluster_free_pods is None and hasattr(client, "list_quotas"):
                    quotas = client.list_quotas(workspace_id=config.get("workspace_id"),
                                                quota_id=config["resource_id"], verbose=True)
                    if quotas:
                        cluster_free_pods = _quota_headroom(quotas[0], pod_gpu)
                        if cluster_free_pods is not None:
                            capacity_source = "quotas"
                            total_gpus, free_gpus, total_pods = _quota_capacity(quotas[0], pod_gpu)
            except Exception as error:
                warning = _quota_probe_warning("ListQuotas", error, config)
                if warning:
                    capacity_warnings.append(warning)
        if cluster_free_pods is None and config.get("quota_total_pods") is not None:
            total = integer(config["quota_total_pods"], "quota_total_pods")
            capacity_source = "quota_total_pods"
            try:
                used_pods = occupied_pods(sdk)
            except Exception as error:
                capacity_warnings.append(f"ListJobs quota inventory failed: {error}")
            else:
                if used_pods is None:
                    capacity_warnings.append("Active DLC job pod count is unknown; assuming 0 free cluster pods")
                else:
                    cluster_free_pods = max(0, total - used_pods)
            total_pods = total
            if pod_gpu > 0:
                total_gpus = total * pod_gpu
                if cluster_free_pods is not None:
                    free_gpus = cluster_free_pods * pod_gpu
        if capacity_source != "max_concurrent_jobs":
            limit = config.get("max_queued_jobs")
            limit = max_concurrent_jobs if limit is None else integer(limit, "max_queued_jobs")
            queue_headroom_jobs = max(0, limit - our_queued)
            if config.get("enable_queue_probe", True):
                managed_ids = (*all_managed_job_ids, *(item.get("external_job_id") or item.get("job_id")
                                                       for item in active_attempts))
                try:
                    queue_info = analyze_quota_queue(
                        list_quota_queue(sdk), resource_id=config.get("resource_id"),
                        managed_job_ids=managed_ids, physical_free_pods=cluster_free_pods,
                        our_priority=config.get("priority"))
                except Exception as error:
                    capacity_warnings.append(f"ListJobs quota queue probe failed: {error}")
    effective_free_pods = 0 if queue_info["queue_head_blocked"] else cluster_free_pods
    if queue_info["queue_warning"]:
        capacity_warnings.append(queue_info["queue_warning"])
    if queue_headroom_jobs is not None:
        cluster_free_jobs = (effective_free_pods or 0) // pods_per_job
        quota_headroom = cluster_free_jobs + queue_headroom_jobs
    additional_free = min(len(unleased_slots), managed_headroom, quota_headroom)
    busy = set(unleased_slots[additional_free:])
    gpus = [{"index": slot, "memory_total_mb": 0, "memory_used_mb": 0,
             "utilization_pct": None, "external_pids": [], "external_busy": slot in busy}
            for slot in slots]
    queue_info.pop("queued_jobs_total")
    capacity = {
        "free_pods": effective_free_pods,
        "physical_free_pods": cluster_free_pods,
        "effective_free_pods": effective_free_pods,
        "queue_headroom_jobs": queue_headroom_jobs,
        **queue_info,
        "total_gpus": total_gpus,
        "free_gpus": free_gpus,
        "total_pods": total_pods,
        "max_pods_per_job": pods_per_job if capacity_source == "max_concurrent_jobs" else cluster_free_pods or 0,
        "pod_gpu": pod_gpu,
        "capacity_source": capacity_source,
        "node_gpu_histogram": histogram,
        "active_managed_jobs": active_managed,
        "queued_managed_jobs": our_queued,
    }
    return gpus, capacity_warnings, capacity
