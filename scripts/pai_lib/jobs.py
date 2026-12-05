import contextlib
import ctypes
import errno
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shlex
import tempfile

from .client import validate_sdk_payload
from .common import (INTENT, STATUSES, absolute_path, integer, normalized_fields,
                     object_value, optional_json, redact_response, response, sanitize, string_list, string_value,
                     text_value, under_root, validate_config)
from .profiles import resolve_config
from .transfer import file_location, pack_tree, tree_at, unpack_tree


def task_environment(request):
    env = dict(object_value(request.get("env", {}), "env"))
    env.update(object_value(request.get("task_env", {}), "task_env"))
    for key, value in env.items():
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
            raise ValueError("Invalid shell environment variable name")
        if not isinstance(value, (str, int, float, bool)) or "\0" in str(value):
            raise ValueError(f"Invalid value for environment variable {key}")
    return {key: str(value) for key, value in env.items()}


_TELEMETRY_LOOP = r'''
_co_pause() {
    sleep "$1" &
    _co_sleep_pid=$!
    trap 'kill "$_co_sleep_pid" 2>/dev/null || true; wait "$_co_sleep_pid" 2>/dev/null; exit 0' TERM
    wait "$_co_sleep_pid"
    trap - TERM
}
_co_pause "$_co_initial_wait"
while kill -0 "$_co_parent_pid" 2>/dev/null; do
    _co_smi=
    if [ "$_co_accelerator" != cpu ]; then
        if [ "$_co_accelerator" = ppu ] || command -v ppu-smi >/dev/null 2>&1; then
            _co_smi=$(ppu-smi --query-ppu=utilization.ppu,memory.used,memory.total --format=csv,noheader,nounits) ||
            _co_smi=$(ppu-smi --query-gpu=utilization.gpu,memory.used,memory.total --format=csv,noheader,nounits) ||
            _co_smi=$(nvidia-smi --query-gpu=utilization.gpu,memory.used,memory.total --format=csv,noheader,nounits) ||
            _co_smi=
        else
            _co_smi=$(nvidia-smi --query-gpu=utilization.gpu,memory.used,memory.total --format=csv,noheader,nounits) ||
            _co_smi=
        fi
    fi
    _co_device_fields=$(printf '%s\n' "$_co_smi" | LC_ALL=C awk -F',' '
        function numeric(value) { return value ~ /^[[:space:]]*[0-9]+(\.[0-9]+)?[[:space:]]*$/ }
        NF == 3 {
            valid = 0
            if (numeric($1)) {
                value = $1 + 0
                if (value > max_util) max_util = value
                sum_util += value
                samples++
                valid = 1
            }
            if (numeric($2)) {
                if ($2 + 0 > max_used) max_used = $2 + 0
                used = valid = 1
            }
            if (numeric($3)) {
                if ($3 + 0 > max_total) max_total = $3 + 0
                total = valid = 1
            }
            devices += valid
        }
        END {
            printf "\"gpu_utilization_pct\":%s,\"gpu_utilization_avg_pct\":%s,",
                (samples ? sprintf("%.6f", max_util + 0) : "null"),
                (samples ? sprintf("%.6f", sum_util / samples) : "null")
            printf "\"gpu_memory_used_mb\":%s,\"gpu_memory_total_mb\":%s,\"device_count\":%d",
                (used ? sprintf("%.0f", int(max_used)) : "null"),
                (total ? sprintf("%.0f", int(max_total)) : "null"), devices
        }')
    _co_write_bytes=null
    if [ -d /proc ]; then
        _co_write_bytes=$(awk -v self="$_co_self_pid" -v parent="$_co_parent_pid" '
            BEGIN {
                for (i = 1; i < ARGC; i++) {
                    split(ARGV[i], parts, "/")
                    if (parts[3] == self || parts[3] == parent) continue
                    comm = "/proc/" parts[3] "/comm"
                    name = ""
                    getline name < comm
                    close(comm)
                    if (name == "tee") continue
                    io = ARGV[i]
                    while ((getline line < io) > 0) {
                        if (line ~ /^write_bytes:[[:space:]]+[0-9]+$/) {
                            sub(/^write_bytes:[[:space:]]+/, "", line)
                            bytes += line
                            found = 1
                            break
                        }
                    }
                    close(io)
                }
                printf "%s", (found ? sprintf("%.0f", bytes) : "null")
            }' /proc/[0-9]*/io) || _co_write_bytes=null
    fi
    _co_ts=$(date +%s) &&
        printf '{"ts":%s,%s,"storage_write_bytes":%s,"source":"pod_smi"}\n' \
            "$_co_ts" "$_co_device_fields" "$_co_write_bytes" > "$telemetry_file.tmp.$$" &&
        mv -f -- "$telemetry_file.tmp.$$" "$telemetry_file"
    _co_pause "$_co_interval"
done
'''


def wrapped_command(request, out_dir, attempt_dir):
    config = request["config"]
    rendered = string_value(request.get("rendered_cmd"), "rendered_cmd")
    setup = text_value(request.get("setup_cmd"), "setup_cmd")
    allow_errors = request.get("allow_shell_errors", False)
    if type(allow_errors) is not bool:
        raise ValueError("allow_shell_errors must be a boolean")
    interval = integer(config.get("telemetry_interval_s", 60), "telemetry_interval_s", 0)
    quote = shlex.quote
    lines = [
        f"mkdir -p -- {quote(str(out_dir))} {quote(str(attempt_dir))} || exit $?",
        'export NODE_RANK="${NODE_RANK:-${RANK:-0}}"',
        'export NNODES="${NNODES:-${WORLD_SIZE:-1}}"',
        f"run_file={quote(str(attempt_dir / 'run.log'))}",
        f"done_file={quote(str(attempt_dir / 'done.json'))}",
    ]
    if config.get("pod_count", 1) > 1:
        lines.extend((
            'case "$NODE_RANK" in *[!0-9]*) exit 2;; esac',
            'if [ "$NODE_RANK" != 0 ]; then',
            f"  run_file={quote(str(attempt_dir / 'run.rank-'))}" + '"${NODE_RANK}.log"',
            f"  done_file={quote(str(attempt_dir / 'done.rank-'))}" + '"${NODE_RANK}.json"',
            'fi',
        ))
    if interval:
        lines.extend((
            f"telemetry_file={quote(str(attempt_dir / 'telemetry.json'))}",
            "_co_telem_pid=",
            r'''_co_cleanup() {
    if [ -n "$_co_telem_pid" ]; then
        kill "$_co_telem_pid" 2>/dev/null || true
        wait "$_co_telem_pid" 2>/dev/null || true
        _co_telem_pid=
        rm -f -- "$telemetry_file.tmp.$$" >/dev/null 2>&1 || true
    fi
}''',
            "trap '_co_cleanup' EXIT",
            'if [ "$NODE_RANK" = 0 ]; then' if config.get("pod_count", 1) > 1 else "if true; then",
            '_co_parent_pid=${BASHPID:-$$}',
            "(",
            "set +e +u",
            '_co_self_pid=${BASHPID:-$$}',
            f"_co_accelerator={quote(request.get('accelerator') or '')}",
            f"_co_initial_wait={min(5, interval)}",
            f"_co_interval={interval}",
        ))
        if request.get("accelerator") == "ppu" and config.get("ppu_envsetup"):
            lines.append(f"source {quote(config['ppu_envsetup'])} cuda >/dev/null 2>&1")
        lines.extend((_TELEMETRY_LOOP, ") </dev/null >/dev/null 2>&1 &",
                      "_co_telem_pid=$!", "fi"))
    lines.extend(("(", "set +e" if allow_errors else "set -e"))
    if request.get("accelerator") == "ppu" and config.get("ppu_envsetup"):
        lines.extend(("set +u", f"source {quote(config['ppu_envsetup'])} cuda >/dev/null",
                      "export UMD_PLATFORM_TYPE=1 HGGC_DRIVER_CANDIDATE=UMD"))
        if not allow_errors:
            lines.append("set -e")
    if setup.strip():
        lines.extend(("set +u", setup))
    env = task_environment(request)
    env.update(PYTHONUNBUFFERED="1", OUT_DIR=str(out_dir), DISPATCH_OUT_DIR=str(out_dir),
               DISPATCH_ATTEMPT_DIR=str(attempt_dir))
    lines.extend(f"export {key}={quote(value)}" for key, value in env.items())
    if config.get("strip_distributed_env") is True:
        lines.append("unset RANK LOCAL_RANK WORLD_SIZE GROUP_WORLD_SIZE NODE_RANK MASTER_ADDR MASTER_PORT")
    lines.extend((
        rendered,
        ') 2>&1 | tee -- "$run_file"',
        'pipeline=( "${PIPESTATUS[@]}" )',
    ))
    if interval:
        lines.append("_co_cleanup")
    lines.extend((
        'rc=${pipeline[0]}',
        'if [ "$rc" = 0 ]; then rc=${pipeline[1]}; fi',
        'tmp="$done_file.tmp.$$"',
        """printf '{"exit_code":%d}\\n' "$rc" > "$tmp" && mv -f -- "$tmp" "$done_file" || exit 1""",
        'exit "$rc"',
    ))
    return shlex.join(["bash", "-c", "\n".join(lines)])


def api_fields(data, fields):
    names = normalized_fields(data)
    known = {key.lower() for key in fields}
    if names.keys() - known or len(names) != len(data):
        raise ValueError("Unknown or duplicate DLC configuration field")
    return {key: names[key.lower()] for key in fields if key.lower() in names}


@contextlib.contextmanager
def _synced_json(path, payload):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                     prefix=".submission-", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
            stream.close()
            yield temporary
        finally:
            temporary.unlink(missing_ok=True)


def _fsync_dir(directory):
    try:
        fd = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError as error:
        if error.errno not in (errno.EINVAL, errno.EBADF, errno.EROFS, errno.ENOTSUP,
                               errno.EOPNOTSUPP, errno.ENOSYS):
            raise


def write_json_exclusive(path, data, *, locked=False):
    payload = json.dumps(data)
    with _synced_json(path, payload) as temporary:
        try:
            os.link(temporary, path)
        except OSError as error:
            if error.errno not in (errno.ENOTSUP, errno.EOPNOTSUPP, errno.EXDEV, errno.ENOSYS, errno.EPERM):
                raise
            if not locked:
                raise OSError(error.errno, "Filesystem cannot atomically publish exclusive "
                              f"submission intent without hardlinks or flock: {path}") from error
            try:
                os.lstat(path)
            except FileNotFoundError:
                os.replace(temporary, path)
            else:
                raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), path)
        _fsync_dir(path.parent)


def _remove_intent(path):
    with contextlib.suppress(OSError):
        path.unlink(missing_ok=True)


def _replace_intent(path, data):
    with _synced_json(path, json.dumps(data)) as temporary:
        os.replace(temporary, path)
        _fsync_dir(path.parent)


def store_job_id(path, name, job_id):
    _replace_intent(path, {"display_name": name, "job_id": job_id})


SETTINGS = {
    "driver": "Driver", "enable_rdma": "EnableRDMA",
    "allocate_all_rdma_devices": "AllocateAllRDMADevices", "oversold_type": "OversoldType",
    "enable_error_monitoring_in_aimaster": "EnableErrorMonitoringInAIMaster",
    "error_monitoring_args": "ErrorMonitoringArgs", "enable_sanity_check": "EnableSanityCheck",
    "sanity_check_args": "SanityCheckArgs", "job_reserved_minutes": "JobReservedMinutes",
    "job_reserved_policy": "JobReservedPolicy", "shell": "Shell", "tags": "Tags",
}
SOURCE_FIELDS = ("AccessPointId", "DataSourceId", "DataSourceVersion", "EnableCache", "MountAccess",
                 "MountPath", "Options", "RoleArn", "RoleChain", "Uri")
VPC_FIELDS = ("VpcId", "SwitchId", "SecurityGroupId", "ExtendedCIDRs", "DefaultRoute")
RESOURCE_FIELDS = {"pod_gpu": "GPU", "pod_cpu": "CPU", "pod_memory": "Memory",
                   "pod_shared_memory": "SharedMemory", "pod_gpu_type": "GPUType"}


def _string_mapping(value, key):
    if not isinstance(value, dict) or any(not isinstance(k, str) or not isinstance(v, str)
                                          for k, v in value.items()):
        raise ValueError(f"{key} must be an object with string keys and values")
    return value


def _data_source(source):
    fields = api_fields(source, (*SOURCE_FIELDS, "DataSourceType"))
    if "DataSourceType" in fields:
        source_type = string_value(fields.pop("DataSourceType"), "DataSourceType")
        if source_type.lower() not in ("bmcpfs", "oss", "nas", "cpfs"):
            raise ValueError("Unsupported DataSourceType")
    return fields


def create_payload(request, out_dir, attempt_dir, name):
    config = request["config"]
    spec = {"Type": config.get("pod_type", "Worker"), "Image": config["image"],
            "PodCount": config.get("pod_count", 1)}
    for key, field in (("ecs_spec", "EcsSpec"), ("restart_policy", "RestartPolicy")):
        if config.get(key) is not None:
            spec[field] = string_value(config[key], key)
    if "EcsSpec" not in spec or any(config.get(key) is not None for key in RESOURCE_FIELDS):
        gpu = config.get("pod_gpu")
        if gpu is None:
            gpu = integer(request.get("gpus", 0), "gpus")
        resources = {"GPU": str(gpu), "CPU": str(config.get("pod_cpu", 1)),
                     "Memory": config.get("pod_memory", "1Gi")}
        for key in ("pod_shared_memory", "pod_gpu_type"):
            if config.get(key) is not None:
                resources[RESOURCE_FIELDS[key]] = string_value(config[key], key)
        spec["ResourceConfig"] = resources

    payload = {
        "Accessibility": config.get("accessibility", "PUBLIC"),
        "WorkspaceId": config["workspace_id"], "ResourceId": config["resource_id"],
        "DisplayName": name, "Description": text_value(config.get("description"), "description"),
        "JobType": config.get("job_type", "PyTorchJob"), "JobSpecs": [spec],
        "UserCommand": wrapped_command(request, out_dir, attempt_dir),
    }
    if config.get("priority") is not None:
        priority = integer(config["priority"], "priority", 1)
        if priority > 9:
            raise ValueError("priority must be between 1 and 9")
        payload["Priority"] = priority
    minutes = config.get("job_max_running_time_minutes")
    timeout = request.get("timeout_s")
    if minutes is None and type(timeout) in (int, float) and 0 < timeout < math.inf:
        minutes = max(1, math.ceil(timeout / 60))
    if minutes is not None:
        payload["JobMaxRunningTimeMinutes"] = integer(minutes, "job_max_running_time_minutes", 1)
    for key, field in (("scheduling_strategy", "SchedulingStrategy"), ("success_policy", "SuccessPolicy")):
        if config.get(key) is not None:
            payload[field] = string_value(config[key], key)
    if config.get("envs") is not None:
        payload["Envs"] = _string_mapping(config["envs"], "envs")
    settings = {field: config[key] for key, field in SETTINGS.items() if config.get(key) is not None}
    if "Tags" in settings:
        _string_mapping(settings["Tags"], "tags")
    if settings:
        payload["Settings"] = settings
    if config.get("data_sources"):
        payload["DataSources"] = [_data_source(source) for source in config["data_sources"]]
    if config.get("user_vpc") is not None:
        payload["UserVpc"] = api_fields(config["user_vpc"], VPC_FIELDS)
    if len(json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8")) >= 65536:
        raise ValueError("CreateJob payload exceeds the DLC size limit")
    return payload


def submission_payload(request):
    root = validate_config(request)
    out_dir = under_root(root, request.get("out_dir"), "out_dir")
    attempt_dir = under_root(root, request.get("attempt_dir"), "attempt_dir")
    run_id = string_value(request.get("run_id"), "run_id")
    task_id = string_value(request.get("task_id"), "task_id")
    identity = json.dumps([run_id, task_id, str(attempt_dir.relative_to(root))])
    digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:16]
    prefix = request["config"].get("display_name_prefix", "co-dlc")
    slug = re.sub(r"[^A-Za-z0-9_.-]", "-", f"{prefix}-{run_id}-{task_id}")[:100]
    name = request.get("display_name", f"{slug}-{digest}")
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,256}", name):
        raise ValueError("Invalid DLC display_name")
    return create_payload(request, out_dir, attempt_dir, name), attempt_dir / INTENT


def _display_name_jobs(sdk, name):
    for job in sdk.jobs(display_name=name, show_own=False, start_time="1970-01-01T00:00:00Z"):
        if job.get("DisplayName") != name:
            continue
        status = STATUSES.get(str(job.get("Status", "")).strip().lower())
        yield job.get("JobId"), status is None or status[1]


def _unique_job_id(matches, name):
    if len(matches) > 1:
        raise ValueError(f"Multiple DLC jobs match display name {name}")
    return next(iter(matches), None)


def matching_job(sdk, name, active_only, exclude_ids=()):
    excluded = set(exclude_ids)
    matches = {string_value(job_id, "DLC JobId") for job_id, active in _display_name_jobs(sdk, name)
               if (active or not active_only) and job_id not in excluded}
    return _unique_job_id(matches, name)


@contextlib.contextmanager
def _submission_lock(intent):
    fd = os.open(intent.with_name(".SUBMISSION_INTENT.lock"),
                 os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            if isinstance(error, BlockingIOError) or error.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                yield "busy"
            elif error.errno in (errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOSYS, errno.EINVAL):
                yield "unsupported"
            else:
                raise
        else:
            yield "acquired"
    finally:
        os.close(fd)


def _resolved_job_id(existing):
    if existing.get("job_id"):
        job_id = string_value(existing["job_id"], "job_id")
        if not job_id.startswith("dryrun-"):
            return job_id
    return None


_LOOKUP_TAGS = {"submission_key": "SubmissionKey", "attempt_id": "AttemptId",
                "task_id": "TaskId", "run_id": "RunId"}
_LOOKUP_TAG_KEYS = tuple(tag.lower() for tag in _LOOKUP_TAGS.values())


def _lookup_identity(request):
    return {tag: string_value(request[key], key) for key, tag in _LOOKUP_TAGS.items()
            if request.get(key) is not None}


def apply_from_job_template(request, sdk=None, *, overrides=(), inherit_display_name=True):
    from .ops import export_job_template, template_to_job_request

    config = dict(request["config"])
    source = string_value(config.pop("from_job"), "from_job")
    cloned = template_to_job_request(export_job_template(sdk.get(source, need_detail=True))) if sdk is not None else {}
    inherited = cloned.pop("config", {})
    if not inherit_display_name:
        cloned.pop("display_name", None)
    inherited_tags = inherited.pop("tags", None) or {}
    tags = {key: value for key, value in inherited_tags.items()
            if key.replace("_", "").lower() not in _LOOKUP_TAG_KEYS}
    tags.update(CloneFromJobID=source)
    for key, defaults in (("tags", tags), ("envs", inherited.pop("envs", None) or {})):
        if config.get(key) is not None:
            defaults.update(_string_mapping(config[key], key))
        if defaults or sdk is not None:
            config[key] = defaults
    config.update({key: value for key, value in inherited.items() if key not in overrides})
    return {**cloned, **request, "config": resolve_config(config, profile_resolved=True)}


def submit(request, sdk_factory, *, template_sdk=None):
    config = request["config"]
    if config.get("from_job") is not None:
        if template_sdk is None and not config.get("dry_run"):
            template_sdk = sdk_factory()
            sdk_factory = lambda: template_sdk
        overrides = request.get("_template_override_fields", config)
        request = apply_from_job_template(request, template_sdk, overrides=overrides, inherit_display_name=False)
        config = request["config"]
    if request.get("protocol_version") == "1":
        supplied_tags = config.get("tags")
        supplied_tags = _string_mapping(supplied_tags, "tags") if supplied_tags is not None else {}
        lookup_tags = _lookup_identity(request)
        managed_keys = normalized_fields(lookup_tags)
        tags = {key: value for key, value in supplied_tags.items()
                if key.replace("_", "").lower() not in managed_keys}
        tags.update(lookup_tags)
        config = {**config, "tags": tags}
        request = {**request, "config": config}
    # Validate and construct the same payload for all three modes.
    payload, intent = submission_payload(request)
    name = payload["DisplayName"]
    config = request["config"]
    suffix = f"{request['run_id']}-{request['task_id']}"
    if config.get("dry_run"):
        validate_sdk_payload(config, payload)
        return redact_response(response(job_id=f"dryrun-{suffix}", dry_run=True, request_preview=payload),
                               getattr(template_sdk, "secrets", ()))
    if config.get("server_dry_run"):
        sdk = sdk_factory()
        result = sdk.create(payload, dry_run=True)
        return redact_response(response(job_id=f"server-dryrun-{suffix}", dry_run=True, server_dry_run=True,
                                        request_preview=payload, server_response=result), getattr(sdk, "secrets", ()))

    intent.parent.mkdir(parents=True, exist_ok=True)
    with _submission_lock(intent) as lock:
        return _submit_live(payload, intent, sdk_factory, lock)


def _submit_live(payload, intent, sdk_factory, lock):
    name = payload["DisplayName"]
    unresolved = f"Submission intent for {name} is unresolved. No CreateJob call was made."
    read_path = under_root(intent.parent, INTENT, INTENT)
    if lock == "busy":
        try:
            existing = optional_json(read_path)
        except json.JSONDecodeError:
            # Older clients could expose a partial intent during publication.
            existing = None
        job_id = _resolved_job_id(object_value(existing, INTENT)) if existing is not None else None
        if job_id is not None:
            return response(job_id=job_id)
        raise ValueError(unresolved)

    existing = optional_json(read_path)
    claimed = False
    if existing is None:
        try:
            write_json_exclusive(intent, {"display_name": name, "job_id": None, "state": "preparing"},
                                 locked=lock == "acquired")
            claimed = True
        except FileExistsError:
            existing = optional_json(under_root(intent.parent, INTENT, INTENT))
    if not claimed:
        existing = object_value(existing, INTENT)
        previous_name = string_value(existing.get("display_name"), "intent display_name")
        previous_id = _resolved_job_id(existing)
        if previous_id is not None:
            return response(job_id=previous_id)
        if existing.get("job_id"):
            raise ValueError("Attempt directory already contains a legacy dry-run intent")
        claimed = existing.get("state") == "preparing" and lock == "acquired"
        if not claimed:
            if existing.get("state") != "creating" or "excluded_job_ids" not in existing:
                raise ValueError(unresolved)
            try:
                excluded_job_ids = string_list(existing["excluded_job_ids"], "excluded_job_ids")
            except ValueError:
                raise ValueError(unresolved) from None
            name = previous_name

    verify_accessibility = False
    if claimed:
        try:
            sdk = sdk_factory()
            all_ids, active_ids = set(), set()
            for job_id, active in _display_name_jobs(sdk, name):
                job_id = string_value(job_id, "DLC JobId")
                all_ids.add(job_id)
                if active:
                    active_ids.add(job_id)
            job_id = _unique_job_id(active_ids, name)
            if job_id is None:
                create = sdk.create
                excluded_job_ids = sorted(all_ids)
                _replace_intent(intent, {"display_name": name, "job_id": None, "state": "creating",
                                         "excluded_job_ids": excluded_job_ids})
        except BaseException:
            _remove_intent(intent)
            raise
        if job_id is None:
            try:
                job_id = string_value(create(payload), "DLC JobId")
            except Exception as error:
                try:
                    job_id = matching_job(sdk, name, active_only=False, exclude_ids=excluded_job_ids)
                except Exception as reconciliation_error:
                    raise RuntimeError(f"CreateJob outcome is unknown: {error}. "
                                       f"Reconciliation failed: {reconciliation_error}") from None
                if job_id is None:
                    raise RuntimeError(f"CreateJob outcome is unknown: {error}") from None
            verify_accessibility = True
    else:
        sdk = sdk_factory()
        job_id = matching_job(sdk, name, active_only=False, exclude_ids=excluded_job_ids)
        if job_id is None:
            raise ValueError(unresolved)
        verify_accessibility = True

    warnings = []
    try:
        store_job_id(intent, name, job_id)
    except OSError as error:
        warnings.append(f"Could not update submission intent: {error}")
    if verify_accessibility:
        try:
            actual = sdk.get(job_id, need_detail=True).get("Accessibility")
            if actual != payload["Accessibility"]:
                warnings.append(f"DLC Accessibility is {actual!r}, expected {payload['Accessibility']!r}")
        except Exception as error:
            warnings.append(f"Could not verify DLC Accessibility: {error}")
    return response(job_id=job_id, **({"warning": sanitize(" | ".join(warnings), getattr(sdk, "secrets", []))}
                                      if warnings else {}))


def reconcile(request, sdk, legacy_sdk=None):
    if legacy_sdk is not None:
        return _reconcile_intent(request, sdk, legacy_sdk)

    identity = normalized_fields(_lookup_identity(request))
    if sdk is None:
        return response(found=False, external_job_id=None, job_state=None, state_reason=None, raw_status=None)
    job_id = request.get("external_job_id") or request.get("job_id")
    job = None
    metadata = {}
    if job_id is not None:
        job_id = string_value(job_id, "job_id")
    elif request.get("attempt_dir"):
        root = request.get("work_root")
        attempt = request["attempt_dir"]
        directory = under_root(absolute_path(root, "work_root"), attempt, "attempt_dir") if root else (
            absolute_path(attempt, "attempt_dir"))
        path = under_root(directory, INTENT, INTENT)
        existing = optional_json(path)
        if existing is not None:
            existing = object_value(existing, "intent")
            name = request.get("display_name", existing.get("display_name"))
            result = _reconcile_intent(name, path, sdk)
            job_id = result["job_id"]
            metadata = {"display_name": result["display_name"], "job_id": job_id}
            # Preserve the existing intent's exclusion and concurrency checks.
            identity = {}
    if not job_id and identity:
        job = _job_with_tags(sdk, identity)
        job_id = job["JobId"] if job else None
    if job_id and job is None:
        job = sdk.get(job_id, need_detail=True)
    job = job or {}
    status = job.get("Status")
    mapped = STATUSES.get(str(status).strip().lower())
    return response(found=job_id is not None, external_job_id=job_id, job_state=mapped[0] if mapped else None,
                    state_reason=job.get("ReasonMessage") or job.get("ReasonCode"), raw_status=status, **metadata)


def _job_with_tags(sdk, identity):
    matches = {}
    best = 0
    for job in sdk.jobs(show_own=False, start_time="1970-01-01T00:00:00Z"):
        if not isinstance(job, dict) or not job.get("JobId"):
            continue
        settings = job.get("Settings")
        tags = job.get("Tags") or (settings.get("Tags") if isinstance(settings, dict) else None)
        if isinstance(tags, dict) and isinstance(tags.get("Tag"), list):
            tags = tags["Tag"]
        if isinstance(tags, list):
            tags = {tag["Key"]: tag.get("Value") for tag in tags if isinstance(tag, dict)
                    and isinstance(tag.get("Key"), str)}
        if not isinstance(tags, dict):
            continue
        tags = normalized_fields(tags)
        common = identity.keys() & tags.keys()
        if not common or any(tags[key] != identity[key] for key in common):
            continue
        score = sum(1 << index for index, key in enumerate(reversed(_LOOKUP_TAG_KEYS)) if key in common)
        if score > best:
            matches.clear()
            best = score
        if score == best:
            matches[job["JobId"]] = job
    if len(matches) > 1:
        raise ValueError("Multiple DLC jobs match the lookup tags")
    return next(iter(matches.values()), None)


def _reconcile_intent(display_name, intent_path, sdk):
    name = string_value(display_name, "display_name")
    path = absolute_path(str(intent_path), "intent_path")
    path.parent.mkdir(parents=True, exist_ok=True)
    with _submission_lock(path) as lock:
        existing = optional_json(path)
        if existing is not None:
            existing = object_value(existing, "intent")
            resolved = _resolved_job_id(existing)
            if (lock != "busy" or resolved is not None) and existing.get("display_name") != name:
                raise ValueError("Intent display_name does not match")
            if resolved is not None:
                return response(display_name=name, job_id=resolved, found=True)
        if lock == "busy":
            raise ValueError(f"Submission intent for {name} is unresolved. Another submission is in progress.")
        if existing is None:
            job_id = matching_job(sdk, name, active_only=False)
        else:
            if existing.get("job_id"):
                raise ValueError("Attempt directory already contains a legacy dry-run intent")
            if existing.get("state") != "creating" or "excluded_job_ids" not in existing:
                return response(display_name=name, job_id=None, found=False)
            excluded_job_ids = string_list(existing["excluded_job_ids"], "excluded_job_ids")
            job_id = matching_job(sdk, name, active_only=False, exclude_ids=excluded_job_ids)
        if job_id is not None:
            store_job_id(path, name, job_id)
        return response(display_name=name, job_id=job_id, found=job_id is not None)


def _rename_snapshot(source, target, *, overwrite):
    """Publish atomically, including when replacing an existing nonempty directory."""
    libc = ctypes.CDLL(None, use_errno=True)
    if hasattr(libc, "renameat2"):
        rename = libc.renameat2
        args = (-100, os.fsencode(source), -100, os.fsencode(target), 2 if overwrite else 1)
    elif hasattr(libc, "renamex_np"):
        rename = libc.renamex_np
        args = (os.fsencode(source), os.fsencode(target), 2 if overwrite else 4)
    else:
        raise OSError("Atomic directory publication is unsupported on this platform")
    if rename(*args):
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code), str(target))


def snapshot_tree(src_dir, dst_dir, excludes=(".git", "__pycache__", "*.pyc"), *, overwrite=False):
    src = absolute_path(str(src_dir), "src_dir")
    dst = absolute_path(str(dst_dir), "dst_dir")
    if src.is_symlink() or dst.is_symlink():
        raise ValueError("Snapshot endpoints must be directories")
    resolved_src, resolved_dst = src.resolve(), dst.resolve()
    if resolved_dst.is_relative_to(resolved_src) or resolved_src.is_relative_to(resolved_dst):
        raise ValueError("Snapshot source and destination overlap")
    if dst.exists() and (not overwrite or not dst.is_dir()):
        raise FileExistsError(str(dst))
    source_root, _ = file_location(src)
    destination_root, _ = file_location(dst)
    with tree_at(destination_root, dst.parent, create=True):
        pass
    with tempfile.TemporaryDirectory(prefix=".pai-snapshot-", dir=dst.parent) as temporary:
        stage = Path(temporary) / "tree"
        stage.mkdir()
        spec = {"max_bytes": None, "excludes": excludes}
        with tempfile.TemporaryFile(dir=temporary) as archive:
            pack_tree(archive, source_root, src, spec)
            archive.seek(0)
            result = unpack_tree(archive, stage, spec)
        try:
            _rename_snapshot(stage, dst, overwrite=False)
        except FileExistsError:
            if not overwrite or dst.is_symlink() or not dst.is_dir():
                raise
            _rename_snapshot(stage, dst, overwrite=True)
    return response(**result, source=str(src), destination=str(dst))
