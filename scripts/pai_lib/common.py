import errno
import json
import os
from pathlib import Path
import re
import stat
import warnings

TRANSFER_ACTIONS = {"pull", "sync", "mirror", "relay_pull", "relay_push"}
ACTIONS = TRANSFER_ACTIONS | {"preflight", "probe", "submit", "server_dry_run", "cancel", "lookup", "triage"}
INTENT = "SUBMISSION_INTENT.json"
LOG_BYTES = 16384
ACTIVE_DLC_STATUSES = ("Running", "Queuing", "Creating", "Initializing", "Dequeuing")
ALL_DLC_STATUSES = (
    "Running", "Queuing", "Creating", "Initializing", "Dequeuing", "Pending", "Stopping",
    "Restarting", "Failover", "SanityChecking", "Succeeded", "Failed", "EnvFailed",
    "Preempted", "Timeout", "Stopped", "Terminated", "Deleted", "Cancelled", "Canceled",
)
SECRET_NAMES = (
    r"access[-_]?key(?:[-_]?(?:id|secret))?|secret[-_]?access[-_]?key|"
    r"security[-_]?token|sts[-_]?token|credentials[-_]?uri(?:[-_]?path)?|"
    r"session[-_]?token|authorization|(?:bearer|api|access|refresh)[-_]?token|"
    r"api[-_]?key|(?:client[-_]?)?secret|password|token"
)
SECRET_FIELD = re.compile(
    r"(?i)(?<![\w-])((?:(?:[a-z][a-z0-9]*)[-_])*(?:" + SECRET_NAMES + r""")["']?\s*[:=]\s*)"""
    r"""(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|"""
    r"""(?:Bearer|Basic)\s+[^\s,;]+|(?:ACS[0-9A-Z_-]+|AWS4-[A-Z0-9-]+)\s+[^\r\n]+|"""
    r"""[^\s"',;}]+)"""
)
SECRET_VALUE = re.compile(
    r"(?i)\b(?:Bearer[ \t]+[^\s\"',;]+|LTAI[A-Za-z0-9]+|"
    r"sk-[A-Za-z0-9_-]+|gh[pousr]_[A-Za-z0-9_]+|github_pat_[A-Za-z0-9_]+|"
    r"(?:AKIA|ASIA)[A-Z0-9]{12,}|eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+)\b"
)


def redact_secrets(text):
    text = SECRET_FIELD.sub(r"\1[REDACTED]", str(text))
    text = SECRET_VALUE.sub("[REDACTED]", text)
    provider_uri = os.environ.get("ALIBABA_CLOUD_CREDENTIALS_URI")
    return text.replace(provider_uri, "[REDACTED]") if provider_uri else text


def request_secrets(value):
    if isinstance(value, dict):
        for key, item in value.items():
            if isinstance(item, str) and item and re.search(
                r"(?:^|_)(?:" + SECRET_NAMES + r")$", key, re.IGNORECASE
            ):
                yield item
            else:
                yield from request_secrets(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from request_secrets(item)


def sanitize(value, secrets):
    if isinstance(value, str):
        value = redact_secrets(value)
        for secret in secrets:
            value = value.replace(secret, "[REDACTED]")
        return value
    if isinstance(value, list):
        return [sanitize(item, secrets) for item in value]
    if isinstance(value, dict):
        return {key: sanitize(item, secrets) for key, item in value.items()}
    return value


def redact_response(value, secrets):
    secrets = sorted(set(secrets) | set(request_secrets(value)), key=len, reverse=True)
    return sanitize(value, secrets)


def response(**fields):
    return {"ok": True, "error": None, **fields}


def failure(error, **fields):
    return {"ok": False, "error": redact_secrets(error), **fields}


STATUSES = {}
for states, result in (
    ("Queuing Creating Initializing Dequeuing Pending", ("queued", True, None)),
    ("Running Stopping Restarting Failover SanityChecking", ("running", True, None)),
    ("Succeeded", ("succeeded", False, 0)),
    ("Failed EnvFailed Preempted Timeout", ("failed", False, 1)),
    ("Stopped Terminated Deleted Cancelled Canceled", ("cancelled", False, 143)),
):
    STATUSES.update(dict.fromkeys(states.lower().split(), result))


def map_dlc_status(raw_status):
    status = STATUSES.get(str(raw_status).strip().lower())
    if status is None:
        warnings.warn("Unknown DLC status: " + redact_secrets(raw_status), RuntimeWarning)
    return status


def object_value(value, label):
    if not isinstance(value, dict):
        raise ValueError(f"{label} must be an object")
    return value


def string_value(value, label):
    if not isinstance(value, str) or not value.strip() or "\0" in value:
        raise ValueError(f"{label} must be a non-empty string")
    return value


def string_list(value, label):
    if not isinstance(value, list):
        raise ValueError(f"{label} must be a list")
    return [string_value(item, label) for item in value]


def integer(value, label, minimum=0):
    if type(value) is not int or value < minimum:
        raise ValueError(f"{label} must be an integer >= {minimum}")
    return value


def text_value(value, label):
    if value is None:
        return ""
    if not isinstance(value, str) or "\0" in value:
        raise ValueError(f"{label} must be a string")
    return value


def absolute_path(value, label):
    path = Path(string_value(value, label))
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError(f"{label} must be an absolute path without '..'")
    # POSIX permits implementation-defined semantics for a leading '//'.
    return Path("/" + str(path).lstrip("/"))


def under_root(root, value, label):
    value = Path(string_value(value, label))
    if ".." in value.parts:
        raise ValueError(f"{label} cannot contain '..'")
    path = root / value
    if not path.is_relative_to(root) or not path.resolve().is_relative_to(root.resolve()):
        raise ValueError(f"{label} escapes its root")
    return path


def validate_config(request):
    config = request["config"]
    for key in ("endpoint", "workspace_id", "resource_id", "image"):
        string_value(config.get(key), key)
    for key, default, minimum in (("pod_count", 1, 1), ("pod_cpu", 1, 1)):
        integer(config.get(key, default), key, minimum)
    if config.get("pod_gpu") is not None:
        integer(config["pod_gpu"], "pod_gpu")
    for key in ("region_id", "pod_shared_memory", "driver", "oversold_type", "ppu_envsetup"):
        if config.get(key) is not None:
            string_value(config[key], key)
    for key in ("job_type", "pod_type", "pod_memory", "display_name_prefix"):
        if key in config:
            string_value(config[key], key)
    if config.get("accessibility", "PUBLIC") not in ("PUBLIC", "PRIVATE"):
        raise ValueError("accessibility must be PUBLIC or PRIVATE")
    if "enable_rdma" in config and type(config["enable_rdma"]) is not bool:
        raise ValueError("enable_rdma must be a boolean")
    sources = config.get("data_sources", [])
    if not isinstance(sources, list):
        raise ValueError("data_sources must be a list")
    for source in sources:
        object_value(source, "data_sources entry")
    if config.get("user_vpc") is not None:
        object_value(config["user_vpc"], "user_vpc")
    if request.get("accelerator", "cpu") not in ("ppu", "nvidia", "cpu"):
        raise ValueError("accelerator must be ppu, nvidia or cpu")
    for mount in string_list(config.get("check_mounts", []), "check_mounts"):
        absolute_path(mount, "check_mounts entry")
    return absolute_path(request.get("work_root"), "work_root")


def mount_info(path, *, require_write=False):
    path = Path(path)
    try:
        info = os.statvfs(path)
        if not stat.S_ISDIR(path.stat().st_mode):
            raise NotADirectoryError(errno.ENOTDIR, "Not a directory", str(path))
        if not os.access(path, os.R_OK | os.X_OK):
            raise PermissionError(errno.EACCES, "Mount is not accessible", str(path))
        if require_write and not os.access(path, os.W_OK):
            raise PermissionError(errno.EACCES, "Mount is not writable", str(path))
        return {"disk_free_gb": info.f_bavail * info.f_frsize / (1024 ** 3), "mount_error": None}
    except OSError as error:
        code = errno.errorcode.get(error.errno, "OSERROR")
        message = f"{code}: {error}"
        return {"disk_free_gb": None, "mount_error": redact_secrets(message)}


def normalized_fields(data):
    return {key.replace("_", "").lower(): value for key, value in data.items()}


def optional_json(path):
    try:
        with path.open(encoding="utf-8") as stream:
            return json.load(stream)
    except FileNotFoundError:
        return None


def read_tail(stream):
    stream.seek(0, os.SEEK_END)
    stream.seek(max(0, stream.tell() - LOG_BYTES * 2))
    return stream.read().decode("utf-8", errors="replace")


def run_safely(request, operation):
    try:
        result = operation()
    except Exception as error:
        result = failure(error)
    return redact_response(result, sorted(set(request_secrets(request)), key=len, reverse=True))


def reject_json_constant(value):
    raise ValueError(f"Invalid JSON constant {value}")
