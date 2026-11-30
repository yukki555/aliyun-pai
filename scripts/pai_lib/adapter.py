import json
import math
import sys

from .client import DLC, PAIStudio, sdk_paths
from .common import (ACTIONS, TRANSFER_ACTIONS, object_value, redact_secrets, reject_json_constant,
                     response, run_safely, string_value)
from .gateway import json_bytes, run_sdk_subprocess, run_transfer_gateway
from .jobs import submit
from .probe import preflight, probe
from .profiles import resolve_config
from .transfer import transfer_local, transfer_spec

def sdk_action(request):
    config = request["config"]
    action = request["action"]
    paths = sdk_paths(config)

    def sdk():
        return DLC(config, paths)

    if action == "preflight":
        return preflight(request, sdk)
    if action == "submit":
        return submit(request, sdk)
    if action == "probe":
        return probe(request, sdk, lambda: PAIStudio(config, paths))
    job_id = request.get("job_id") or request.get("external_job_id")
    if config.get("dry_run"):
        return response()
    job_id = string_value(job_id, "job_id")
    if not job_id.startswith(("dryrun-", "server-dryrun-")):
        sdk().stop(job_id)
    return response()


def dispatch(request, action):
    if request.get("protocol_version") != "1":
        raise ValueError("protocol_version must be '1'")
    if request.get("action") != action:
        raise ValueError("Request action must match the CLI action")
    timeout = request.get("timeout_s")
    if timeout is not None and (type(timeout) not in (int, float) or not 0 < timeout < math.inf):
        raise ValueError("timeout_s must be a finite positive number")
    config = resolve_config(request.get("config", {}))
    request["config"] = config
    for key in ("dry_run", "server_dry_run"):
        if key in config and type(config[key]) is not bool:
            raise ValueError(f"{key} must be a boolean")
    if config.get("gateway_ssh_target") is not None:
        string_value(config["gateway_ssh_target"], "gateway_ssh_target")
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
