from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shlex
import signal
import stat
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import zipfile

from .common import (LOG_BYTES, integer, object_value, read_tail, redact_response, redact_secrets, response,
                     run_safely, string_list, string_value)


_TRANSIENT_SSH_255_MARKERS = (
    "connection closed by", "connection reset by peer", "kex_exchange_identification",
    "controlsocket", "mux_client", "broken pipe", "connection timed out",
)
_SSH_255_REJECTION_MARKERS = (
    "host key verification failed", "remote host identification has changed", "permission denied",
    "authentication failed",
)
_SSH_CONNECTION_ERROR = re.compile(
    r"^(?:ssh: (?:connect to host .+ port \d+:|could not resolve hostname )"
    r"|(?:kex|ssh)_exchange_identification:|banner exchange:|connection timed out during banner exchange"
    r"|unable to negotiate with .+ port \d+:)",
    re.I | re.M,
)
_SSH_RETRY_DELAYS = (0.3, 0.8)
_MUX_RESET_TIMEOUT = 3


class _GatewayConnectionError(RuntimeError):
    pass


def gateway_address(config):
    target = string_value(config.get("gateway_ssh_target"), "gateway_ssh_target")
    if not re.fullmatch(r"(?:[A-Za-z0-9_.][A-Za-z0-9_.-]*@)?(?:[A-Za-z0-9_][A-Za-z0-9_.-]*|\[?[0-9A-Fa-f:]+\]?)", target):
        raise ValueError("Invalid gateway_ssh_target")
    port = integer(config.get("gateway_ssh_port", 22), "gateway_ssh_port", 1)
    if port > 65535:
        raise ValueError("gateway_ssh_port exceeds 65535")
    return target, port


def _remote_python(config, python_args, require_sdk):
    python = config.get("gateway_python")
    candidates = config.get("gateway_python_candidates") or []
    if python == "auto" or (python is None and candidates):
        candidates = string_list(candidates, "gateway_python_candidates") or ["python3"]
        check = ""
        if require_sdk and not config.get("gateway_sdk_paths"):
            probe = ('import importlib.util, sys; '
                     'sys.exit(0 if importlib.util.find_spec("alibabacloud_pai_dlc20201203") else 1)')
            check = (f'    PYTHONDONTWRITEBYTECODE=1 "$p" -c {shlex.quote(probe)} '
                     '</dev/null >/dev/null 2>&1 || continue\n')
        script = (
            'first=\n'
            + "for p in " + shlex.join(candidates) + "; do\n"
            + '    case "$p" in\n'
              '        */*) [ -x "$p" ] && [ -f "$p" ] || continue ;;\n'
              '        *) p=$(command -v "$p") || continue ;;\n'
              '    esac\n'
              '    [ -n "$first" ] || first="$p"\n'
            + check
            + '    exec "$p" "$@"\n'
              'done\n'
              'if [ -n "$first" ]; then exec "$first" "$@"; fi\n'
              'echo "No executable gateway Python candidate found" >&2\n'
              'exit 127'
        )
        return ["/bin/sh", "-c", script, "pai-gw", *python_args]
    return [string_value("python3" if python is None else python, "gateway_python"), *python_args]


def _mux_socket_path(target, port) -> Path | None:
    if os.environ.get("PAI_SSH_MUX", "1").strip().lower() in ("0", "false", "no", "off"):
        return None
    uid = os.geteuid()
    directory = Path(f"/tmp/pai-gw-{uid}")
    try:
        directory.mkdir(mode=0o700, exist_ok=True)
        info = directory.lstat()
    except OSError:
        return None
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != uid or stat.S_IMODE(info.st_mode) != 0o700:
        return None
    socket_name = hashlib.sha256(f"{target}:{port}".encode("utf-8")).hexdigest()[:16]
    return directory / socket_name


def ssh_command(config, *python_args, require_sdk=True):
    command, _ = _ssh_command(config, *python_args, require_sdk=require_sdk)
    return command


def _ssh_command(config, *python_args, require_sdk=True, connect_timeout=10):
    target, port = gateway_address(config)
    options = string_list(config.get("gateway_ssh_options", []), "gateway_ssh_options")
    safe_options = {
        "addressfamily", "compression", "connecttimeout", "controlmaster", "controlpath", "controlpersist",
        "hostkeyalias", "identitiesonly", "identityagent", "identityfile", "loglevel",
        "serveralivecountmax", "serveraliveinterval", "stricthostkeychecking",
        "userknownhostsfile", "globalknownhostsfile",
    }
    parsed = []
    option_names = set()
    iterator = iter(options)
    for option in iterator:
        if option == "-i":
            parsed.extend(("-i", string_value(next(iterator, None), "SSH identity path")))
            continue
        if option == "-o":
            option = string_value(next(iterator, None), "SSH option")
        elif option.startswith("-o"):
            option = option[2:].lstrip()
        else:
            raise ValueError("gateway_ssh_options accepts -i and supported -o options")
        key, separator, value = option.partition("=")
        key = key.lower()
        if not separator or key not in safe_options or not value:
            raise ValueError("Unsupported gateway SSH option")
        if key == "connecttimeout":
            if not re.fullmatch(r"[1-9][0-9]*", value):
                raise ValueError("SSH ConnectTimeout must be a positive integer in seconds")
            if key not in option_names:
                connect_timeout = int(value)
        else:
            parsed.extend(("-o", option))
        option_names.add(key)
    if "serveraliveinterval" not in option_names:
        parsed.extend(("-o", "ServerAliveInterval=30"))
    if "serveralivecountmax" not in option_names:
        parsed.extend(("-o", "ServerAliveCountMax=3"))
    mux_socket = None
    if not option_names.intersection(("controlmaster", "controlpath")):
        mux_socket = _mux_socket_path(target, port)
    if mux_socket is not None:
        parsed.extend(("-o", "ControlMaster=auto"))
        if "controlpersist" not in option_names:
            parsed.extend(("-o", "ControlPersist=120s"))
        parsed.extend(("-o", f"ControlPath={mux_socket}"))
    # OpenSSH sends a single remote shell command. Quote each remote argv word.
    command = ["ssh", "-o", "BatchMode=yes", "-o", f"ConnectTimeout={connect_timeout}", "-p", str(port),
               *parsed, "--", target, shlex.join(_remote_python(config, python_args, require_sdk))]
    return command, mux_socket


def json_bytes(value):
    return json.dumps(value, ensure_ascii=True, allow_nan=False).encode("utf-8")


def worker_result(output, errors, code, *, failover=False, read_only=False):
    if code:
        stderr = errors.decode("utf-8", errors="replace")
        error_type = RuntimeError
        if failover and code == 255 and not output and (
            (read_only and not stderr)
            or (_SSH_CONNECTION_ERROR.search(stderr)
                and not any(marker in stderr.lower() for marker in _SSH_255_REJECTION_MARKERS))
        ):
            error_type = _GatewayConnectionError
        message = redact_secrets(stderr)[-LOG_BYTES:]
        raise error_type(f"Worker exited with {code}" + (f": {message}" if message else ""))
    text = output.decode("utf-8", errors="replace")
    try:
        result = object_value(json.loads(text), "worker response")
    except ValueError:
        for line in reversed(text.splitlines()):
            line = line.lstrip()
            if not line.startswith("{"):
                continue
            try:
                result = json.loads(line)
            except ValueError:
                continue
            if isinstance(result, dict) and "ok" in result:
                break
        else:
            stdout = redact_secrets(text)[-512:]
            stderr = redact_secrets(errors.decode("utf-8", errors="replace"))[-512:]
            raise RuntimeError(f"Worker did not return a JSON response. stdout: {stdout!r}. stderr: {stderr!r}") from None
    return redact_response(result, ())


BOOTSTRAP = """import json, pathlib, sys, tempfile
sys.dont_write_bytecode = True
stream = sys.stdin.buffer
with tempfile.TemporaryDirectory(prefix="pai-gw-") as directory:
    bundle = pathlib.Path(directory) / "pai_lib.zip"
    size = int(stream.readline())
    data = stream.read(size)
    if len(data) != size:
        raise ValueError("Incomplete gateway bundle")
    bundle.write_bytes(data)
    sys.path.insert(0, str(bundle))
    from pai_lib.gateway import _worker
    _worker(sys.argv[1], json.loads(stream.readline()), stream)
"""


def build_bundle_bytes():
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as bundle:
        for path in sorted(Path(__file__).parent.glob("*.py")):
            entry = zipfile.ZipInfo(f"pai_lib/{path.name}")
            entry.compress_type = zipfile.ZIP_DEFLATED
            bundle.writestr(entry, path.read_bytes())
    return buffer.getvalue()


def _frame(payload):
    bundle = build_bundle_bytes()
    return str(len(bundle)).encode("ascii") + b"\n" + bundle + json_bytes(payload) + b"\n"


def _timeout_error(timeout):
    return TimeoutError(f"PAI subprocess timed out after {timeout} seconds")


def _is_transient_ssh_255(code, stderr_bytes):
    if code != 255:
        return False
    message = stderr_bytes.decode("utf-8", errors="replace").lower()
    return (any(marker in message for marker in _TRANSIENT_SSH_255_MARKERS)
            and not any(marker in message for marker in _SSH_255_REJECTION_MARKERS))


def _reset_mux_socket(target, port, socket_path):
    if socket_path is None:
        return
    try:
        if not socket_path.exists():
            return
        original = socket_path.lstat()
    except OSError:
        return
    with contextlib.suppress(OSError, subprocess.TimeoutExpired):
        subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", f"ControlPath={socket_path}",
                        "-O", "exit", "--", target], stdin=subprocess.DEVNULL, capture_output=True,
                       timeout=_MUX_RESET_TIMEOUT, check=False)
    with contextlib.suppress(OSError):
        # Another gateway call may have started a new master during cleanup.
        if os.path.samestat(original, socket_path.lstat()):
            socket_path.unlink(missing_ok=True)


def _run_request(command, frame, timeout, *, env=None, retry_ssh=False, failover=False,
                 mux_target=None, mux_socket=None):
    deadline = None if timeout is None else time.monotonic() + timeout
    retry_delays = iter(_SSH_RETRY_DELAYS if retry_ssh and not failover else ())
    while True:
        remaining = None if deadline is None else deadline - time.monotonic()
        if remaining is not None and remaining <= 0:
            raise _timeout_error(timeout)
        try:
            completed = subprocess.run(command, input=frame, capture_output=True, check=False,
                                       timeout=remaining, shell=False, env=env)
        except subprocess.TimeoutExpired:
            # This deadline covers the whole worker. OpenSSH reports connection setup failures separately.
            raise _timeout_error(timeout) from None
        delay = next(retry_delays, None)
        if delay is None or completed.stdout or not _is_transient_ssh_255(completed.returncode, completed.stderr):
            break
        if deadline is not None:
            # The control command has its own timeout. Leave room for cleanup and backoff.
            reset_budget = _MUX_RESET_TIMEOUT if mux_socket is not None and mux_socket.exists() else 0
            if deadline - time.monotonic() <= delay + reset_budget:
                break
        if mux_socket is not None:
            _reset_mux_socket(mux_target, None, mux_socket)
        if deadline is not None and deadline - time.monotonic() <= delay:
            break
        time.sleep(delay)
    return worker_result(completed.stdout, completed.stderr, completed.returncode,
                         failover=failover, read_only=retry_ssh)


def _run_gateway(config, timeout, attempt):
    # The configured primary address can include an explicit port override.
    candidates = config.get("gateway_candidates", [])[1:]
    addresses = list(dict.fromkeys(gateway_address(candidate) for candidate in (config, *candidates)))
    if len(addresses) == 1:
        return attempt(config, timeout, 10, False)

    deadline = None if timeout is None else time.monotonic() + timeout
    remaining = timeout
    for index, (target, port) in enumerate(addresses):
        selected = {**config, "gateway_ssh_target": target, "gateway_ssh_port": port}
        try:
            return attempt(selected, remaining, 5, index < len(addresses) - 1)
        except _GatewayConnectionError:
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise


def _run_gateway_request(config, frame, timeout, kind, *, require_sdk=True, retry_ssh=False):
    def attempt(selected, remaining, connect_timeout, failover):
        command, mux_socket = _ssh_command(selected, "-c", BOOTSTRAP, kind, require_sdk=require_sdk,
                                           connect_timeout=connect_timeout)
        return _run_request(command, frame, remaining, retry_ssh=retry_ssh, failover=failover,
                            mux_target=command[-2], mux_socket=mux_socket)

    return _run_gateway(config, timeout, attempt)


def run_sdk_subprocess(request):
    config = request["config"]
    timeout = request.get("timeout_s")
    if config.get("gateway_ssh_target"):
        retry_ssh = request.get("action") in ("preflight", "probe", "lookup", "triage", "server_dry_run")
        return _run_gateway_request(config, _frame(request), timeout, "sdk", retry_ssh=retry_ssh)
    return _run_local(config, "_sdk_worker", request, timeout)


def _run_local(config, worker, payload, timeout):
    python = string_value(config.get("python_bin") or sys.executable, "python_bin")
    scripts = str(Path(__file__).resolve().parents[1])
    pythonpath = os.pathsep.join(filter(None, (scripts, os.environ.get("PYTHONPATH"))))
    source = f"import sys; from pai_lib.gateway import {worker}; {worker}(sys.stdin.buffer.read())"
    return _run_request([python, "-B", "-c", source], json_bytes(payload), timeout,
                        env=dict(os.environ, PYTHONPATH=pythonpath))


def run_ctl_local(config, command, payload, *, timeout_s=None):
    return _run_local(config, "_ctl_worker", [config, command, payload], timeout_s)


def run_ctl_gateway(config, command, payload, *, timeout_s=None):
    require_sdk = command not in ("host", "mounts", "snapshot")
    retry_ssh = command in ("quota", "jobs", "inspect", "events", "logs", "triage", "dsw", "host",
                            "mounts", "snapshot", "overview", "plan")
    return _run_gateway_request(config, _frame([config, command, payload]), timeout_s, "ctl",
                                require_sdk=require_sdk, retry_ssh=retry_ssh)


def run_transfer_gateway(config, spec, *, timeout_s=None):
    frame = _frame(spec)
    if spec.get("mirror"):
        return _run_gateway_request(config, frame, timeout_s, "transfer")

    def attempt(selected, remaining, connect_timeout, failover):
        command, _ = _ssh_command(selected, "-c", BOOTSTRAP, "transfer", connect_timeout=connect_timeout)
        return _run_transfer(command, frame, spec, remaining, failover=failover)

    return _run_gateway(config, timeout_s, attempt)


def _run_transfer(command, frame, spec, timeout_s, *, failover):
    from .transfer import install_transfer, pack_tree, transfer_locations, unpack_tree

    _, local = transfer_locations(spec)
    with tempfile.TemporaryFile() as errors, subprocess.Popen(
        command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors,
        shell=False, start_new_session=True,
    ) as process:
        timed_out = threading.Event()

        def kill():
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)

        def expire():
            timed_out.set()
            kill()

        timer = None
        if timeout_s is not None:
            timer = threading.Timer(timeout_s, expire)
            timer.start()
        try:
            process.stdin.write(frame)
            if spec["direction"] == "push":
                pack_tree(process.stdin, *local, spec)
                process.stdin.close()
                output = process.stdout.read()
                return worker_result(output, read_tail_after_wait(process, errors), process.returncode,
                                     failover=failover)

            process.stdin.close()
            with tempfile.TemporaryDirectory() as temporary:
                stage = Path(temporary)
                result = unpack_tree(process.stdout, stage, spec)
                while process.stdout.read(64 * 1024):
                    pass
                stderr = read_tail_after_wait(process, errors)
                if process.returncode:
                    return worker_result(b"", stderr, process.returncode)
                if timer is not None:
                    timer.cancel()
                    timer.join()
                if timed_out.is_set():
                    raise _timeout_error(timeout_s)
                install_transfer(stage, local, spec)
                return response(**result)
        except (BrokenPipeError, tarfile.TarError) as error:
            with contextlib.suppress(BrokenPipeError):
                process.stdin.close()
            if spec["direction"] == "push":
                output = process.stdout.read()
            else:
                process.stdout.close()
                output = b""
            stderr = read_tail_after_wait(process, errors)
            if process.returncode or output:
                return worker_result(output, stderr, process.returncode, failover=failover)
            raise ValueError(f"Transfer stream failed: {error}") from None
        except BaseException:
            kill()
            raise
        finally:
            if timer is not None:
                timer.cancel()
                timer.join()
            if timed_out.is_set():
                raise _timeout_error(timeout_s) from None


def read_tail_after_wait(process, errors):
    process.wait()
    return read_tail(errors).encode("utf-8")


def _emit(result):
    sys.stdout.buffer.write(json_bytes(result) + b"\n")


def _sdk_worker(request):
    from .adapter import sdk_action

    if isinstance(request, bytes):
        request = json.loads(request)
    _emit(run_safely(request, lambda: sdk_action(request)))


def _worker(kind, payload, stream):
    if kind == "sdk":
        _sdk_worker(payload)
    elif kind == "transfer":
        from .transfer import transfer_worker

        try:
            result = transfer_worker(payload, stream)
        except Exception as error:
            print(redact_secrets(error), file=sys.stderr)
            raise SystemExit(1) from None
        if result is not None:
            _emit(result)
    elif kind == "ctl":
        _ctl_worker(payload)
    else:
        raise ValueError("Unknown gateway worker")


def _ctl_worker(payload):
    from .cli import execute

    if isinstance(payload, bytes):
        payload = json.loads(payload)
    _emit(run_safely(payload, lambda: execute(*payload, profile_resolved=True)))
