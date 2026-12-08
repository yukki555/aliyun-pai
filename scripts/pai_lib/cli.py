"""Command-line interface for Aliyun PAI operators."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import importlib.machinery
import importlib.util
import json
import math
from pathlib import Path
import sys
import time

from .client import (DLC, PAIDSW, PAIStudio, is_missing_sdk_error, occupied_pods, quota_unavailable,
                     sdk_paths, validate_sdk_payload)
from .common import (absolute_path, failure, map_dlc_status, mount_info, object_value, redact_response,
                     redact_secrets, reject_json_constant, response, run_safely, string_list)
from .gateway import run_ctl_gateway, run_ctl_local
from .host import probe_host
from .jobs import (RESOURCE_FIELDS, SETTINGS, apply_from_job_template, reconcile, snapshot_tree,
                   submission_payload, submit)
from .probe import pod_priority, select_diagnostic_pods, summarize_node_capacity
from .ops import (cluster_snapshot, expand_statuses, export_job_template as _template, list_jobs,
                  parse_env_pairs, parse_since, quota_queue_status,
                  summarize_job, summarize_pods, summarize_quota_row, template_to_job_request, triage_job)
from .profiles import canonical_profile, load_profiles, resolve_config, resolve_gateway_from_agents_md


def _positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("expected an integer greater than zero")
    return number


def _nonnegative(value):
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("expected a non-negative integer")
    return number


def _priority(value):
    message = "expected an integer from 1 to 9"
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(message) from None
    if not 1 <= number <= 9:
        raise argparse.ArgumentTypeError(message)
    return number


def _timeout(value):
    number = float(value)
    if not 0 < number < math.inf:
        raise argparse.ArgumentTypeError("expected a finite timeout greater than zero")
    return number


class _ArgumentParser(argparse.ArgumentParser):
    def error(self, message):
        super().error(redact_secrets(message))


def _globals(*, subcommand=False):
    parent = argparse.ArgumentParser(add_help=False)
    default = argparse.SUPPRESS if subcommand else None
    parent.add_argument("-p", "--profile", default=default, metavar="PROFILE")
    parent.add_argument("--config", type=Path, default=default)
    parent.add_argument("--gateway", default=default, help="SSH target or auto to read AGENTS.md")
    parent.add_argument("--gateway-port", type=_positive, default=default)
    parent.add_argument("--gateway-python", default=default)
    parent.add_argument("--sdk-path", dest="sub_sdk_path" if subcommand else "sdk_path",
                        action="append", default=default)
    parent.add_argument("--timeout", type=_timeout, default=default, metavar="SECONDS",
                        help="Operation timeout or total wait budget (default for wait: 600 seconds)")
    parent.add_argument("-f", "--format", choices=("json", "table"),
                        default=default if subcommand else "table")
    parent.add_argument("--agents-file", type=Path, default=default)
    parent.add_argument("--profiles-file", default=default,
                        help="Local JSON profile overlay. Pass an empty value to disable overlays.")
    endpoints = parent.add_mutually_exclusive_group()
    endpoints.add_argument("--vpc", dest="use_vpc_endpoints", action="store_true", default=default)
    endpoints.add_argument("--public-endpoint", dest="use_vpc_endpoints", action="store_false", default=default)
    return parent


def _job_id_arguments(command):
    command.add_argument("job_id", nargs="?")
    command.add_argument("--job-id", dest="named_job_id")


def _resolve_job_id(options):
    positional, named = options.get("job_id"), options.get("named_job_id")
    if positional and named and positional != named:
        raise ValueError("Conflicting job IDs supplied as a positional argument and --job-id")
    if not (named or positional):
        raise ValueError("A job ID is required. Supply it as a positional argument or use --job-id.")
    return named or positional


def parser():
    main = _ArgumentParser(parents=[_globals()], description="Operate Aliyun PAI DLC, DSW, and quotas.")
    commands = main.add_subparsers(dest="command", required=True)
    global_parent = _globals(subcommand=True)

    def subcommand(name, help_text):
        return commands.add_parser(name, parents=[global_parent], help=help_text)

    quota = subcommand("quota", "Show quota and active DLC pod usage")
    quota.add_argument("--full", action="store_true")
    dsw = subcommand("dsw", "List or inspect DSW instances")
    dsw.add_argument("--instance-id")
    dsw.add_argument("--status")
    jobs = subcommand("jobs", "List DLC jobs")
    jobs.add_argument("--status", default="All", help="All, Active (all queuing/running states), or comma-separated DLC statuses")
    jobs.add_argument("--show-own", action="store_true", help="Restrict to jobs owned by the caller (default shows workspace jobs)")
    jobs.add_argument("--limit", type=_nonnegative)
    jobs.add_argument("--name")
    jobs.add_argument("--user", help="Case-insensitive substring match on Username or UserId")
    jobs.add_argument("--gpu-min", type=_nonnegative)
    jobs.add_argument("--since", help="Relative duration (e.g. 24h, 30m, 7d) or ISO-8601 timestamp (e.g. 2026-12-08T00:00:00+08:00)")
    jobs.add_argument("--full", action="store_true")
    inspect = subcommand("inspect", "Show detailed DLC job information")
    _job_id_arguments(inspect)
    inspect.add_argument("--export-template", action="store_true")
    inspect.add_argument("--full", action="store_true")
    update = subcommand("update", "Update an existing DLC job (verifies changes via post-update GetJob)")
    _job_id_arguments(update)
    update.add_argument("--priority", type=_priority, help="Job priority integer from 1 to 9")
    update.add_argument("--accessibility", type=str.upper, choices=("PUBLIC", "PRIVATE"), help="PUBLIC or PRIVATE")
    update.add_argument("--description", help="Job description text (pass empty string to clear)")
    update.add_argument("--full", action="store_true")
    events = subcommand("events", "Read DLC job and optional pod events")
    _job_id_arguments(events)
    events.add_argument("--pod")
    events.add_argument("--max-events", type=_positive, default=100)
    logs = subcommand("logs", "Read DLC pod logs")
    _job_id_arguments(logs)
    pod_scope = logs.add_mutually_exclusive_group()
    pod_scope.add_argument("--pod")
    pod_scope.add_argument("--all-pods", action="store_true")
    logs.add_argument("--max-lines", type=_positive, default=200)
    logs.add_argument("--max-pods", type=_positive, default=4)
    logs.add_argument("--container", action="append")
    triage = subcommand("triage", "Read job diagnostics in one request")
    _job_id_arguments(triage)
    triage.add_argument("--pod")
    triage.add_argument("--max-events", type=_positive, default=30)
    triage.add_argument("--max-lines", type=_positive, default=120)
    triage.add_argument("--max-pods", type=_positive, default=4)
    triage.add_argument("--container", action="append")
    wait = subcommand("wait", "Poll a DLC job until it reaches the requested state")
    _job_id_arguments(wait)
    wait.add_argument("--until", choices=("running", "terminal", "succeeded"), default="terminal")
    wait.add_argument("--interval", type=_timeout, default=15.0)
    diagnostics = wait.add_mutually_exclusive_group()
    diagnostics.add_argument("--no-fetch-on-fail", action="store_true")
    diagnostics.add_argument("--fetch-on-fail", dest="no_fetch_on_fail", action="store_false")
    host = subcommand("host", "Report DSW accelerator, mount, and process health")
    host.add_argument("--paths", nargs="+")
    host.add_argument("--check-sdks", action="store_true")
    overview = subcommand("overview", "Summarize quota and active jobs across clusters")
    overview.add_argument("--profiles", help="Comma-separated profiles")
    overview.add_argument("--include-host", action="store_true")
    overview.add_argument("--include-dsw", action="store_true")
    overview.add_argument("--limit", type=_nonnegative, default=20)
    for command in ("plan", "submit"):
        job = subcommand(command, "Validate a job payload" if command == "plan" else "Submit a DLC job")
        job.add_argument("--job-file", help="JSON job request, CreateJob template, or inspect export")
        job.add_argument("--from-job")
        for key in ("name", "image", "memory", "shm", "work-root", "out-dir", "attempt-dir", "driver"):
            job.add_argument("--" + key)
        command_text = job.add_mutually_exclusive_group()
        command_text.add_argument("--cmd")
        command_text.add_argument("--cmd-file", help="Read command from a local file or - for stdin")
        job.add_argument("--env", action="append", metavar="KEY=VALUE")
        job.add_argument("--rdma", action=argparse.BooleanOptionalAction, default=None)
        job.add_argument("--aimaster", action=argparse.BooleanOptionalAction, default=None)
        for key in ("priority", "max-minutes", "pods", "cpu"):
            job.add_argument("--" + key, type=_positive)
        job.add_argument("--gpu", type=_nonnegative)
        job.add_argument("--with-all-mounts", action="store_true", default=None)
        if command == "submit":
            mode = job.add_mutually_exclusive_group()
            mode.add_argument("--dry-run", action="store_true", default=None)
            mode.add_argument("--server-dry-run", action="store_true", default=None)
    recover = subcommand("reconcile", "Find a submitted job and update its intent file")
    recover.add_argument("--display-name", required=True)
    recover.add_argument("--intent-file", required=True)
    _job_id_arguments(subcommand("stop", "Stop a DLC job"))
    subcommand("mounts", "Check mount health and free space").add_argument("--paths", nargs="+", required=True)
    snapshot = subcommand("snapshot", "Atomically publish a directory snapshot")
    snapshot.add_argument("--src", required=True)
    snapshot.add_argument("--dst", required=True)
    snapshot.add_argument("--overwrite", action="store_true")
    return main


_JOB_CONFIG = {
    "image": "image", "priority": "priority", "max_minutes": "job_max_running_time_minutes",
    "pods": "pod_count", "gpu": "pod_gpu", "cpu": "pod_cpu", "memory": "pod_memory",
    "shm": "pod_shared_memory", "with_all_mounts": "with_all_mounts", "driver": "driver",
    "rdma": "enable_rdma", "aimaster": "enable_error_monitoring_in_aimaster",
}


def _job_file(data):
    request = dict(object_value(data or {}, "job file"))
    nested = object_value(request.pop("config", {}), "job config")
    if any(key in request for key in ("template", "JobSpecs", "UserCommand")):
        request = template_to_job_request(request)
    config_fields = (*_JOB_CONFIG.values(), *RESOURCE_FIELDS, *SETTINGS,
                     "profile", "endpoint", "region_id", "workspace_id", "resource_id",
                     "job_type", "pod_type", "ecs_spec", "restart_policy", "accessibility",
                     "description", "envs", "success_policy", "scheduling_strategy",
                     "data_sources", "user_vpc", "ppu_envsetup", "strip_distributed_env")
    flat = {key: request.pop(key) for key in config_fields if key in request}
    for key, field in _JOB_CONFIG.items():
        if key in request and request[key] is not None:
            flat[field] = request.pop(key)
    for alias, field in (("name", "display_name"), ("cmd", "rendered_cmd")):
        if alias in request:
            request.setdefault(field, request.pop(alias))
    return request, {**request.pop("config", {}), **flat, **nested}


def _job_request(config, options, *, template_sdk=None, profile_resolved=False):
    request, file_config = _job_file(options.get("job_file"))
    config = {**config, **file_config}
    for key, field in _JOB_CONFIG.items():
        if options.get(key) is not None:
            config[field] = options[key]
    envs = options.get("env_overrides") or parse_env_pairs(options.get("env"))
    if envs:
        config["envs"] = {**(config.get("envs") or {}), **envs}
    if options.get("dry_run"):
        config.update(dry_run=True, server_dry_run=False)
    if options.get("server_dry_run"):
        config.update(dry_run=False, server_dry_run=True)
    config = resolve_config(config, profile_resolved=profile_resolved)
    for key, field in (("name", "display_name"), ("cmd", "rendered_cmd")):
        if options.get(key) is not None:
            request[field] = options[key]
    for key in ("work_root", "out_dir", "attempt_dir", "timeout_s"):
        if options.get(key) is not None:
            request[key] = options[key]
        elif key not in request and key in config:
            request[key] = config[key]
    if options.get("from_job"):
        overrides = {**options.get("job_config_overrides", file_config),
                     **{field: config[field] for key, field in _JOB_CONFIG.items() if options.get(key) is not None}}
        request = apply_from_job_template({**request, "config": {**config, "from_job": options["from_job"]}},
                                          template_sdk, overrides=overrides)
        config = request.pop("config")
    request.setdefault("run_id", "pai-ctl")
    request.setdefault("task_id", request.get("display_name", "job"))
    if "out_dir" not in request or "attempt_dir" not in request:
        # Use a stable, path-safe component for idempotent CLI reruns.
        identity = json.dumps([request["run_id"], request["task_id"], request.get("display_name")])
        slug = hashlib.sha256(identity.encode()).hexdigest()[:16]
        request.setdefault("out_dir", f".pai-ctl/{slug}/output")
        request.setdefault("attempt_dir", f".pai-ctl/{slug}/attempt")
    return {**request, "config": config}


def _dsw_summary(instance):
    fields = (
        "InstanceId", "InstanceName", "DisplayName", "Name", "Status", "InstanceStatus",
        "EcsSpec", "InstanceSpec", "ResourceSpec", "ResourceType", "InstanceType", "Spec",
        "Datasets", "DataSources", "Mounts", "VolumeMounts", "StorageConfig", "UserVpc",
        "CloudDisks", "DynamicMount", "RequestedResource", "AcceleratorType", "PodIps",
        "PrivateIp", "PrivateIP", "PrivateIpAddress", "AccessIp", "AccessIP", "AccessIpAddress",
        "InstanceIp", "InstanceIP", "IpAddress", "AccessUrl", "InstanceUrl", "WorkspaceId",
        "GmtCreateTime", "GmtModifiedTime", "ImageUrl", "UserName", "ReasonCode", "ReasonMessage",
        "GPU", "CPU", "Memory",
    )
    return {key: instance[key] for key in fields if instance.get(key) is not None}


_PROBE_OCCUPANCY = object()


def _missing_sdk_hint(package):
    return f"Missing SDK package {package} in {sys.executable}. Install it or select an interpreter that has it."


def _quota(config, paths, *, active_pods=_PROBE_OCCUPANCY):
    studio = None
    quotas = []
    node_fields = {}
    warning = None
    secrets = []
    try:
        studio = PAIStudio(config, paths)
        secrets.extend(studio.secrets)
        quotas = studio.list_quotas(workspace_id=config.get("workspace_id"),
                                    quota_id=config.get("resource_id"), verbose=True)
    except Exception as error:
        if not quota_unavailable(error):
            raise
        detail = _missing_sdk_hint(PAIStudio.PACKAGE) if is_missing_sdk_error(error, PAIStudio.PACKAGE) else error
        warning = f"ListQuotas unavailable: {detail}"
    if studio is not None and config.get("resource_id") and hasattr(studio, "list_nodes"):
        try:
            nodes = studio.list_nodes(quota_id=config["resource_id"], verbose=True)
            summary = summarize_node_capacity(nodes, pod_gpu=config.get("pod_gpu"))
            if summary is not None:
                availability = summary.pop("node_gpu_availability")
                node_fields = {"node_summary": summary, "node_gpu_availability": availability}
        except Exception as error:
            if not quota_unavailable(error):
                warning = " | ".join(filter(None, (warning, f"ListNodes failed: {error}")))
    pods = active_pods
    queue_fields = {}
    if pods is _PROBE_OCCUPANCY:
        dlc = DLC(config, paths)
        secrets.extend(dlc.secrets)
        pods = occupied_pods(dlc)
        if config.get("enable_queue_probe", True):
            try:
                queue = quota_queue_status(dlc, config, quotas, node_fields.get("node_summary", {}))
                if queue["queued_jobs_total"]:
                    queue_fields["queue_status"] = queue
            except Exception as error:
                warning = " | ".join(filter(None, (warning, f"ListJobs quota queue probe failed: {error}")))
    if pods is None:
        warning = " | ".join(filter(None, (warning, "Active DLC job pod count is unknown")))
    return redact_response(response(quotas=quotas, quota_summary=[summarize_quota_row(row) for row in quotas],
                                    occupied_pods=pods, warning=warning, **node_fields, **queue_fields), secrets)


def _dlc_command(sdk, command, options):
    job_id = options.get("job_id")
    if command == "jobs":
        since = options.get("since")
        rows = list_jobs(sdk, expand_statuses(options.get("status", "All")),
                         show_own=options.get("show_own", False), limit=options.get("limit"),
                         name=options.get("name"), user=options.get("user"), gpu_min=options.get("gpu_min"),
                         since_iso=parse_since(since) if since else None)
        return response(jobs=rows, count=len(rows), summary=[summarize_job(job) for job in rows])
    if command == "stop":
        sdk.stop(job_id)
        return response(job_id=job_id)
    if command == "update":
        updates = {key: options[key] for key in ("priority", "accessibility", "description")
                   if options.get(key) is not None}
        body = sdk.update(job_id, **updates)
        updated = {key.capitalize(): value for key, value in updates.items()}
        request_id = body.get("RequestId") if isinstance(body, dict) else None
        result = response(job_id=job_id, request_id=request_id, updated=updated)
        warnings = []
        try:
            job = sdk.get(job_id, need_detail=True)
            summary = summarize_job(job)
        except Exception as error:
            warnings.append("UpdateJob succeeded but post-update GetJob verification failed. "
                            f"{redact_secrets(str(error))}")
        else:
            result.update(summary=summary, job=job)
            for field, value in updated.items():
                if job.get(field) != value:
                    warnings.append(f"UpdateJob succeeded but post-update GetJob returned a different value for {field}.")
        if warnings:
            result["warnings"] = warnings
        return result
    if command == "reconcile":
        return reconcile(options["display_name"], options["intent_file"], sdk)
    if command == "inspect":
        job = sdk.get(job_id, need_detail=True)
        fields = {"job": job, "summary": summarize_job(job)}
        if options.get("export_template"):
            fields["template"] = _template(job)
            fields["job_file"] = template_to_job_request(fields["template"])
        return response(**fields)
    if command == "events":
        count = options.get("max_events", 100)
        fields = {"job_id": job_id, "job_events": sdk.job_events(job_id, max_events_num=count)}
        pod_id = options.get("pod")
        if pod_id:
            fields["pod_id"] = pod_id
            pod_uid = None
            try:
                pods = select_diagnostic_pods(sdk.get(job_id, need_detail=True))
                pod_uid = next((pod.get("PodUid") for pod in pods if pod["PodId"] == pod_id), None)
            except Exception:
                pass
            fields["pod_events"] = sdk.pod_events(job_id, pod_id, pod_uid=pod_uid, max_events_num=count)
        return response(**fields)
    if command == "logs":
        pods = select_diagnostic_pods(sdk.get(job_id, need_detail=True))
        pod_id = options.get("pod")
        if pod_id:
            pods = [next((pod for pod in pods if pod["PodId"] == pod_id), {"PodId": pod_id})]
        elif not options.get("all_pods"):
            pods = [pod for pod in pods if pod_priority(pod) < 2] or pods[:1]
            pods = pods[:options.get("max_pods", 4)]
        logs = [{"pod_id": pod["PodId"], "text": sdk.logs(
            job_id, pod["PodId"], pod.get("PodUid"), max_lines=options.get("max_lines", 200),
            containers=options.get("container"))} for pod in pods]
        return response(job_id=job_id, logs=logs)
    if command == "triage":
        return triage_job(sdk, job_id, pod_id=options.get("pod"), max_events=options.get("max_events", 30),
                          max_lines=options.get("max_lines", 120), max_pods=options.get("max_pods", 4),
                          containers=options.get("container"))
    if command == "poll":
        job = sdk.get(job_id, need_detail=True)
        summary = summarize_job(job)
        status = summary["Status"]
        state = map_dlc_status(status)
        return response(status=status, state=state[0] if state else "unknown",
                        active=state[1] if state else True, summary=summary)
    raise ValueError(f"Unknown operator command {command}")


def execute(config, command, options, *, profile_resolved=False):
    if command in ("plan", "submit"):
        template_sdk = None
        if options.get("from_job"):
            effective = config if profile_resolved else resolve_config(config)
            dry_run = (options.get("dry_run") or effective.get("dry_run")) and not options.get("server_dry_run")
            if command == "plan" or not dry_run or sdk_paths(effective):
                template_sdk = DLC(effective, sdk_paths(effective))
        request = _job_request(config, options, template_sdk=template_sdk, profile_resolved=profile_resolved)
        config = request["config"]
        if command == "plan":
            def plan():
                payload, _ = submission_payload(request)
                return response(request_preview=validate_sdk_payload(config, payload))

            result = run_safely(request, plan)
        else:
            result = run_safely(request, lambda: submit(request, lambda: DLC(config, sdk_paths(config))))
        return redact_response(result, getattr(template_sdk, "secrets", ()))

    if not profile_resolved:
        config = resolve_config(config)
    if command == "mounts":
        rows = []
        for value in options["paths"]:
            path = absolute_path(value, "mount path")
            health = mount_info(path)
            write_health = mount_info(path, require_write=True) if health["mount_error"] is None else health
            rows.append({"path": str(path), **health, "writable": write_health["mount_error"] is None,
                         "write_error": write_health["mount_error"]})
        return response(mounts=rows)
    if command == "snapshot":
        return snapshot_tree(options["src"], options["dst"], overwrite=options.get("overwrite", False))

    if command == "host":
        candidates = string_list(config.get("gateway_python_candidates") or [], "gateway_python_candidates")
        if config.get("gateway_python") not in (None, "auto") and config.get("gateway_ssh_target"):
            candidates.insert(0, config["gateway_python"])
        return response(**probe_host(options.get("paths") or config.get("default_host_paths"),
                                     check_sdks=options.get("check_sdks", False),
                                     python_candidates=list(dict.fromkeys([sys.executable, *candidates]))))
    paths = sdk_paths(config)
    if command == "overview":
        return cluster_snapshot(config, paths, include_host=options["include_host"],
                                include_dsw=options["include_dsw"], active_limit=options["limit"])
    if command == "quota":
        return _quota(config, paths)
    if command == "dsw":
        return _dsw(config, paths, options)
    sdk = DLC(config, paths)
    return redact_response(_dlc_command(sdk, command, options), sdk.secrets)


def _dsw(config, paths, options):
    try:
        dsw = PAIDSW(config, paths)
    except ImportError as error:
        if is_missing_sdk_error(error, PAIDSW.PACKAGE):
            return failure(_missing_sdk_hint(PAIDSW.PACKAGE))
        raise
    if options.get("instance_id"):
        result = response(instance=_dsw_summary(dsw.get_instance(options["instance_id"])))
    else:
        result = response(instances=[_dsw_summary(row) for row in
                                     dsw.list_instances(workspace_id=config.get("workspace_id"),
                                                        status=options.get("status"))])
    return redact_response(result, dsw.secrets)


def _read_json(path):
    return object_value(json.loads(Path(path).read_text(encoding="utf-8"),
                                   parse_constant=reject_json_constant), "JSON file")


_SDK_COMMANDS = frozenset({"quota", "dsw", "jobs", "inspect", "update", "events", "logs", "triage",
                           "wait", "stop", "reconcile", "plan", "submit", "overview"})
_JOB_ID_COMMANDS = frozenset({"inspect", "update", "events", "logs", "stop", "wait", "triage"})
_RPC_TIMEOUT = 30.0


def _prepare_config(config, command, paths, *, profile_set=None, offline=False):
    config = dict(config)
    if profile_set is None:
        profile_set = load_profiles(profiles_file=config.get("profiles_file"), start_dir=config.get("workspace_dir"),
                                    agents_file=config.get("agents_file"))
    profiles, aliases = profile_set
    profile = config.get("profile")
    name = canonical_profile(profile, aliases) if profile is not None else None
    transport = {**profiles.get(name, {}), **config}
    gateway = transport.get("gateway_ssh_target")
    needs_sdk = command in _SDK_COMMANDS and not offline
    needs_gateway = False
    if not gateway and profile and not transport.get("sdk_paths"):
        if command == "host":
            needs_gateway = True
        elif needs_sdk and not transport.get("python_bin"):
            installed_sdk = importlib.util.find_spec(DLC.PACKAGE)
            path_sdk = paths and importlib.machinery.PathFinder.find_spec(DLC.PACKAGE, paths)
            needs_gateway = not (installed_sdk or path_sdk)
    detected = None
    if gateway == "auto" or needs_gateway:
        if not profile:
            raise ValueError("--gateway auto requires a PAI profile")
        detected = resolve_gateway_from_agents_md(profile, agents_file=transport.get("agents_file"),
                                                  profile_set=profile_set)
        if detected:
            config["gateway_ssh_target"] = detected["gateway_ssh_target"]
            config["agents_file"] = detected["agents_file"]
            if transport.get("gateway_ssh_port") is None:
                config["gateway_ssh_port"] = detected["gateway_ssh_port"]
        elif needs_sdk or gateway == "auto":
            raise ValueError(f"No AGENTS.md gateway entry for {name}. "
                             "Supply --gateway root@<IP> or --agents-file with a matching SSH entry.")
    config = resolve_config(config, profile_set=profile_set)
    config.pop("gateway_candidates", None)
    if detected:
        config["gateway_candidates"] = detected["gateway_candidates"]
    if paths:
        key = "gateway_sdk_paths" if config.get("gateway_ssh_target") else "sdk_paths"
        config[key] = paths
    return config


def _dispatch(config, command, options, timeout=None):
    if config.get("gateway_ssh_target"):
        # The worker receives the effective settings from the operator's machine.
        return run_ctl_gateway({**config, "profiles_file": ""}, command, options, timeout_s=timeout)
    if timeout is not None or config.get("python_bin"):
        return run_ctl_local(config, command, options, timeout_s=timeout)
    return execute(config, command, options, profile_resolved=True)


def _wait(config, options, timeout):
    deadline = time.monotonic() + (timeout if timeout is not None else 600.0)
    transitions, latest, last_error = [], {}, None
    job_id = options["job_id"]
    until = options["until"]
    while (remaining := deadline - time.monotonic()) > 0:
        poll = run_safely(config, lambda: _dispatch(config, "poll", {"job_id": job_id},
                                                    min(_RPC_TIMEOUT, remaining)))
        if poll.get("ok"):
            latest = {key: poll[key] for key in ("status", "state", "summary")}
            last_error = None
            if not transitions or transitions[-1]["status"] != poll["status"]:
                transitions.append({"at": datetime.now(timezone.utc).isoformat(),
                                    "status": poll["status"], "state": poll["state"]})
            if not poll["active"] or (until == "running" and poll["state"] == "running"):
                state = poll["state"]
                fields = dict(job_id=job_id, reached_state=state, transitions=transitions, **latest)
                if state in ("failed", "cancelled") and not options["no_fetch_on_fail"]:
                    remaining = deadline - time.monotonic()
                    if remaining > 0:
                        fields["diagnostics"] = run_safely(config, lambda: _dispatch(
                            config, "triage", {"job_id": job_id}, min(_RPC_TIMEOUT, remaining)))
                    else:
                        fields["diagnostics"] = failure("The wait deadline elapsed before diagnostics could run")
                if until == "terminal" or state in ("running", "succeeded"):
                    return response(**fields)
                return failure(f"Job reached {state} before reaching {until}", **fields)
        else:
            last_error = poll.get("error")
        time.sleep(max(0, min(options["interval"], deadline - time.monotonic())))
    return failure(f"Timed out waiting for job to reach {until}", job_id=job_id, timed_out=True,
                   transitions=transitions, status=latest.get("status"), state=latest.get("state"),
                   summary=latest.get("summary"), last_error=last_error)


def _overview(config, options, paths, timeout):
    profile_set = load_profiles(profiles_file=config.get("profiles_file"), start_dir=config.get("workspace_dir"),
                                    agents_file=config.get("agents_file"))
    defaults, aliases = profile_set
    names = options.get("profiles")
    if names is None:
        names = [name for name, profile in defaults.items() if profile.get("include_in_overview") is not False]
    else:
        names = names.split(",")
    profiles = {canonical_profile(name, aliases): name for name in names}
    if not profiles:
        return failure("No PAI profiles are enabled for overview", clusters=[])

    def cluster(profile):
        provenance = {"profile": profile, "gateway": None}

        def snapshot():
            effective = _prepare_config({**config, "profile": profiles[profile]}, "overview", paths,
                                        profile_set=profile_set)
            provenance["gateway"] = effective.get("gateway_ssh_target")
            provenance["gateway_port"] = effective.get("gateway_ssh_port", 22) if provenance["gateway"] else None
            return _dispatch(effective, "overview", options, timeout if timeout is not None else 60.0)

        result = run_safely(config, snapshot)
        return {**result, **provenance}

    with ThreadPoolExecutor(max_workers=len(profiles)) as executor:
        clusters = list(executor.map(cluster, profiles))
    if any(item.get("ok") for item in clusters):
        return response(clusters=clusters)
    return failure("No PAI cluster could be queried", clusters=clusters)


def _load_and_execute(args):
    options = vars(args).copy()
    command = options.pop("command")
    options.pop("format")
    config_path = options.pop("config")
    config = _read_json(config_path) if config_path else {}
    cli_config = {}
    for key, field in (("profile", "profile"), ("gateway", "gateway_ssh_target"),
                       ("gateway_port", "gateway_ssh_port"), ("gateway_python", "gateway_python"),
                       ("agents_file", "agents_file"), ("profiles_file", "profiles_file"),
                       ("use_vpc_endpoints", "use_vpc_endpoints")):
        value = options.pop(key)
        if value is not None:
            cli_config[field] = str(value) if isinstance(value, Path) else value
    paths = [*(options.pop("sdk_path") or []), *options.pop("sub_sdk_path", [])]
    timeout = options.pop("timeout")
    if command in _JOB_ID_COMMANDS:
        options["job_id"] = _resolve_job_id(options)
    if command == "update" and all(options[key] is None for key in ("priority", "accessibility", "description")):
        raise ValueError("At least one update option (--priority, --accessibility, --description) is required.")
    if command == "jobs":
        expand_statuses(options["status"])
        if options.get("since"):
            options["since"] = parse_since(options["since"])
    if command in ("plan", "submit"):
        job_file = options.get("job_file")
        options["job_file"], file_config = _job_file(_read_json(job_file) if job_file else None)
        config.update(file_config)
        if options.get("from_job"):
            options["job_config_overrides"] = {key: value for key, value in file_config.items()
                                               if key != "profiles_file"}
        cmd_file = options.pop("cmd_file")
        if cmd_file:
            options["cmd"] = sys.stdin.read() if cmd_file == "-" else Path(cmd_file).read_text(encoding="utf-8")
        if options.get("env"):
            options["env_overrides"] = parse_env_pairs(options.pop("env"))
        if timeout is not None:
            options["timeout_s"] = timeout
    config.update(cli_config)
    if command == "overview":
        return run_safely(config, lambda: _overview(config, options, paths, timeout))
    offline = command == "submit" and (options.get("dry_run") or config.get("dry_run")) and not options.get("server_dry_run")
    config = _prepare_config(config, command, paths, offline=offline)

    def operation():
        if command == "wait":
            return _wait(config, options, timeout)
        return _dispatch(config, command, options, timeout)

    return run_safely([config, options], operation)


_JOB_COLUMNS = ("JobId", "Status", "Priority", "DisplayName", "Pods", "GPU", "User", "Created", "ReasonCode")


def _table_rows(label, rows, columns=None):
    if not rows:
        return []
    columns = columns or list(dict.fromkeys(key for row in rows for key in row))
    return ["", label, "\t".join(columns),
            *("\t".join(_cell(row.get(key)) for key in columns) for row in rows)]


def _event_lines(label, events):
    if not events:
        return []
    return ["", label, *(" ".join(_cell(event).splitlines()) for event in events)]


def _log_lines(logs):
    return [line for row in logs for line in ("", f"=== pod: {row['pod_id']} ===", row["text"])]


def _kv_lines(mapping):
    return [f"{key}\t{_cell(value)}" for key, value in mapping.items() if value is not None]


def _host_lines(result):
    accel = result["accelerator"]
    lines = _kv_lines({key: result.get(key) for key in ("hostname", "time_utc", "uptime_s", "loadavg")})
    lines.append(f"accelerator\t{accel['type']}\t{accel['free_count']}/{accel['count']} free")
    if accel["error"]:
        lines.append(f"accelerator error\t{accel['error']}")
    lines.extend(_table_rows("devices", accel["devices"]))
    lines.extend(_table_rows("mounts", result["mounts"],
                             ("path", "writable", "total_gib", "used_gib", "free_gib", "used_pct", "mount_error",
                              "write_error")))
    lines.extend(_table_rows("processes", result["processes"]))
    lines.extend(_event_lines("tmux sessions", result["tmux_sessions"]))
    lines.extend(_table_rows("SDK Pythons", result["sdk_pythons"]))
    return lines


def _overview_lines(clusters):
    rows = []
    include_host = any(cluster.get("host") for cluster in clusters)
    for cluster in clusters:
        capacity = cluster.get("node_summary") or {}
        states = cluster.get("active_status_counts") or {}
        host = (cluster.get("host") or {}).get("accelerator") or {}
        free_gpus = capacity.get("available_gpu")
        free_nodes = capacity.get("gpu_empty_nodes")
        gateway = cluster.get("gateway")
        host_free = "-"
        if host and host["type"] != "none" and not host.get("error"):
            host_free = f"{host['free_count']}/{host['count']} {host['type']}"
        rows.append({
            "Profile": cluster["profile"], "Gateway": f"{gateway}:{cluster['gateway_port']}" if gateway else "local",
            "Status": "ok" if cluster.get("ok") else "error",
            "FreeGPUs/Nodes": f"{free_gpus if free_gpus is not None else '?'}/{free_nodes if free_nodes is not None else '?'}",
            **({"HostFree": host_free} if include_host else {}),
            "OccupiedPods": cluster.get("occupied_pods"), "RunningJobs": states.get("Running"),
            "QueuingJobs": states.get("Queuing"),
            "Warning/Error": " | ".join(filter(None, [cluster.get("error"), cluster.get("warning"),
                                                     *cluster.get("warnings", [])])),
        })
    lines = _table_rows("clusters", rows)
    for cluster in clusters:
        profile = cluster["profile"]
        lines.extend(_table_rows(f"{profile} active jobs", cluster.get("active_jobs"), _JOB_COLUMNS))
        if cluster.get("host"):
            lines.extend(["", f"{profile} host", *_host_lines(cluster["host"])])
        lines.extend(_table_rows(f"{profile} DSW instances", cluster.get("dsw")))
    return lines


def _table(result, command=None, full=False):
    lines = []
    dropped = set()
    if command == "jobs":
        dropped.add("summary" if full else "jobs")
    if command == "quota":
        dropped.add("quota_summary" if full else "quotas")
    if command == "triage":
        dropped.add("pod_id")
        if result.get("job_summary"):
            dropped.add("job_id")
    if command == "inspect" and full:
        dropped.update(("summary", "job_file"))
    if command == "update" and not full:
        dropped.add("job")
    if command == "inspect" and not full and "job" in result:
        job = result["job"]
        dropped.update(("job", "summary", "job_file"))
        lines.extend(_kv_lines(result["summary"]))
        lines.extend(_table_rows("Pods", summarize_pods(select_diagnostic_pods(job))))
        for key in ("DataSources", "UserVpc", "UserCommand"):
            if job.get(key) is not None:
                value = job[key] if key == "UserCommand" else _cell(job[key])
                lines.append(f"{key}\t{value}")
    if command == "host" and result.get("ok"):
        return "\n".join(["ok\ttrue", *_host_lines(result)])
    for label, value in result.items():
        if label in dropped:
            continue
        if value is None:
            if label == "occupied_pods":
                lines.append("occupied pods\tunknown")
            continue
        if label == "logs":
            lines.extend(_log_lines(value))
        elif label == "clusters":
            lines.extend(_overview_lines(value))
        elif label in ("job_events", "pod_events", "warnings"):
            if command == "triage" and label == "pod_events" and result.get("pod_id"):
                lines.extend(_kv_lines({"pod id": result["pod_id"]}))
            lines.extend(_event_lines(label.replace("_", " "), value))
        elif label in ("job_summary", "summary") and isinstance(value, dict):
            lines.extend(_kv_lines(value))
        elif label == "queue_status":
            lines.extend(["", "queue status", *_kv_lines(value)])
        elif label == "diagnostics":
            lines.extend(["", "diagnostics", _table(value, "triage")])
        elif isinstance(value, list) and value and all(isinstance(row, dict) for row in value):
            columns = _JOB_COLUMNS if command == "jobs" and label == "summary" else None
            lines.extend(_table_rows(label, value, columns))
        else:
            lines.append(f"{label.replace('_', ' ')}\t{_cell(value)}")
    return "\n".join(lines).lstrip("\n")


def _cell(value):
    if value is None:
        return ""
    if isinstance(value, str) and value.isprintable():
        return value
    return json.dumps(value, ensure_ascii=False)


def main(argv=None):
    args = parser().parse_args(argv)
    result = run_safely({}, lambda: _load_and_execute(args))
    if args.format == "json":
        print(json.dumps(result, ensure_ascii=False, allow_nan=False))
    else:
        print(_table(result, args.command, getattr(args, "full", False)))
    return 0 if result.get("ok") else 1
