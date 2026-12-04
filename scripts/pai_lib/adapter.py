import json
import math
import sys

from .client import DLC, PAIStudio, sdk_paths
from .common import (ACTIONS, TRANSFER_ACTIONS, integer, object_value, redact_secrets, reject_json_constant,
                     response, run_safely, string_list, string_value)
from .gateway import json_bytes, run_sdk_subprocess, run_transfer_gateway
from .jobs import reconcile, submit
from .ops import triage_job
from .probe import preflight, probe
from .profiles import load_profiles, resolve_config, resolve_gateway_from_agents_md, rewrite_vpc_endpoints
from .transfer import transfer_local, transfer_spec

def sdk_action(request):
    config = request["config"]
    action = request["action"]
    paths = sdk_paths(config)

    def sdk():
        return DLC(config, paths)

    if action == "preflight":
        return preflight(request, sdk)
    if action in ("submit", "server_dry_run"):
        return submit(request, sdk)
    if action == "probe":
        return probe(request, sdk, lambda: PAIStudio(config, paths))
    if action == "lookup":
        return reconcile(request, None if config.get("dry_run") else sdk())
    job_id = request.get("job_id") or request.get("external_job_id")
    if action == "triage":
        job_id = string_value(job_id, "job_id")
        if config.get("dry_run") or job_id.startswith(("dryrun-", "server-dryrun-")):
            return response(job_id=job_id, triage={"job_id": job_id, "dry_run": True, "pods": [], "events": []})
        max_events = integer(request.get("max_events", 30), "max_events", 1)
        max_lines = integer(request.get("max_lines", 120), "max_lines", 1)
        container = request.get("container")
        if container is not None:
            container = string_value(container, "container")
        return response(job_id=job_id, triage=triage_job(
            sdk(), job_id, max_events=max_events, max_lines=max_lines, containers=container))
    if config.get("dry_run"):
        return response()
    job_id = string_value(job_id, "job_id")
    if not job_id.startswith(("dryrun-", "server-dryrun-")):
        sdk().stop(job_id)
    return response()


def _submit_overrides(request, host_config):
    explicit = set(string_list(request.get("explicit_fields", []), "explicit_fields"))
    overrides = {}
    for key, field, minimum in (("nodes", "pod_count", 1), ("gpus", "pod_gpu", 0)):
        if request.get(key) is not None:
            value = integer(request[key], key, minimum)
            if (key != "gpus" or value > 0) and (
                    key in explicit or ((key != "nodes" or value > 1) and host_config.get(field) is None)):
                overrides[field] = value
    timeout = request.get("timeout_s")
    field = "job_max_running_time_minutes"
    if timeout is not None and ("timeout_s" in explicit or host_config.get(field) is None):
        overrides[field] = max(1, math.ceil(timeout / 60))
    priority = request.get("priority")
    if priority is not None:
        if type(priority) is not int:
            raise ValueError("priority must be an integer")
        if 1 <= priority <= 9 and ("priority" in explicit or host_config.get("priority") is None):
            overrides["priority"] = priority
    backend = object_value(request.get("backend_overrides", {}), "backend_overrides")
    if "priority" in backend:
        if integer(backend["priority"], "priority", 1) > 9:
            raise ValueError("priority must be between 1 and 9")
    return {**host_config, **overrides, **backend}


def dispatch(request, action):
    if request.get("protocol_version") != "1":
        raise ValueError("protocol_version must be '1'")
    if request.get("action") != action:
        raise ValueError("Request action must match the CLI action")
    timeout = request.get("timeout_s")
    if timeout is not None and (type(timeout) not in (int, float) or not 0 < timeout < math.inf):
        raise ValueError("timeout_s must be a finite positive number")
    raw_config = object_value(request.get("config", {}), "config")
    is_submit = action in ("submit", "server_dry_run")
    explicit = _submit_overrides(request, raw_config) if is_submit else raw_config
    if action == "server_dry_run":
        explicit = {**explicit, "server_dry_run": True}
    start_dir = request.get("workspace_dir") or explicit.get("workspace_dir")
    profile_set = load_profiles(profiles_file=explicit.get("profiles_file"), start_dir=start_dir,
                                agents_file=explicit.get("agents_file"))
    config = resolve_config(explicit, profile_set=profile_set)
    if is_submit:
        backend = request.get("backend_overrides", {})
        if "envs" in backend:
            host_envs = raw_config.get("envs", profile_set[0].get(config.get("profile"), {}).get("envs"))
            config["envs"] = {**object_value(host_envs if host_envs is not None else {}, "config.envs"),
                              **object_value(backend["envs"], "backend_overrides.envs")}
        request["_template_override_fields"] = list(explicit)
    for key in ("dry_run", "server_dry_run"):
        if key in config and type(config[key]) is not bool:
            raise ValueError(f"{key} must be a boolean")
    config.pop("gateway_candidates", None)
    target = config.get("gateway_ssh_target")
    auto = target is not None and string_value(target, "gateway_ssh_target").lower() == "auto"
    if auto or (target is None and not config.get("disable_agents_md_gateway")):
        profile = config.get("profile")
        detected = resolve_gateway_from_agents_md(
            profile, start_dir=start_dir or config.get("workspace_dir"), agents_file=config.get("agents_file"),
            profile_set=profile_set) if profile else None
        if detected:
            config["gateway_ssh_target"] = detected["gateway_ssh_target"]
            config["gateway_candidates"] = detected["gateway_candidates"]
            if "gateway_ssh_port" not in explicit:
                config["gateway_ssh_port"] = detected["gateway_ssh_port"]
            rewrite_vpc_endpoints(config, explicit)
        elif auto and not config.get("dry_run"):
            raise ValueError("gateway_ssh_target='auto' could not be resolved from AGENTS.md")
        else:
            config["gateway_ssh_target"] = None
    request["config"] = config
    if action in TRANSFER_ACTIONS:
        spec = transfer_spec(request)
        if config.get("gateway_ssh_target"):
            return run_transfer_gateway(config, spec, timeout_s=request.get("timeout_s"))
        return transfer_local(spec)
    return run_sdk_subprocess(request)


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    usage = f"Usage: pai_dlc_adapter.py <{'|'.join(sorted(ACTIONS))}>"
    if argv == ["--help"]:
        print(usage)
        return 0
    if len(argv) != 1 or argv[0] not in ACTIONS:
        print(usage, file=sys.stderr)
        return 2
    try:
        request = json.loads(sys.stdin.buffer.read().decode("utf-8"), parse_constant=reject_json_constant)
        object_value(request, "request")
    except (UnicodeError, ValueError, OSError) as error:
        print(redact_secrets(f"Invalid request framing: {error}"), file=sys.stderr)
        return 2
    sys.stdout.buffer.write(json_bytes(run_safely(request, lambda: dispatch(request, argv[0]))) + b"\n")
    return 0
