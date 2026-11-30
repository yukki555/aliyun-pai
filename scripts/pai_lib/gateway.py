import contextlib
import io
import json
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import zipfile

from .common import (LOG_BYTES, integer, object_value, read_tail, redact_response, redact_secrets, response,
                     run_safely, string_list, string_value)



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


def ssh_command(config, *python_args, require_sdk=True):
    target, port = gateway_address(config)
    options = string_list(config.get("gateway_ssh_options", []), "gateway_ssh_options")
    safe_options = {
        "addressfamily", "compression", "hostkeyalias", "identitiesonly", "identityagent",
        "identityfile", "loglevel", "serveralivecountmax", "serveraliveinterval",
        "stricthostkeychecking", "userknownhostsfile", "globalknownhostsfile",
    }
    parsed = []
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
        if not separator or key.lower() not in safe_options or not value:
            raise ValueError("Unsupported gateway SSH option")
        parsed.extend(("-o", option))
    # OpenSSH sends a single remote shell command. Quote each remote argv word.
    return ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-p", str(port),
            *parsed, "--", target, shlex.join(_remote_python(config, python_args, require_sdk))]


def json_bytes(value):
    return json.dumps(value, ensure_ascii=True, allow_nan=False).encode("utf-8")


def worker_result(output, errors, code):
    if code:
        message = redact_secrets(errors.decode("utf-8", errors="replace"))[-LOG_BYTES:]
        raise RuntimeError(f"Worker exited with {code}" + (f": {message}" if message else ""))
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


def _run_request(command, frame, timeout, *, env=None):
    try:
        completed = subprocess.run(command, input=frame, capture_output=True, check=False,
                                   timeout=timeout, shell=False, env=env)
    except subprocess.TimeoutExpired:
        raise _timeout_error(timeout) from None
    return worker_result(completed.stdout, completed.stderr, completed.returncode)


def run_sdk_subprocess(request):
    config = request["config"]
    timeout = request.get("timeout_s")
    if config.get("gateway_ssh_target"):
        return _run_request(ssh_command(config, "-c", BOOTSTRAP, "sdk"), _frame(request), timeout)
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
    return _run_request(ssh_command(config, "-c", BOOTSTRAP, "ctl", require_sdk=require_sdk),
                        _frame([config, command, payload]), timeout_s)


def run_transfer_gateway(config, spec, *, timeout_s=None):
    from .transfer import install_transfer, pack_tree, transfer_locations, unpack_tree

    command = ssh_command(config, "-c", BOOTSTRAP, "transfer")
    frame = _frame(spec)
    if spec.get("mirror"):
        return _run_request(command, frame, timeout_s)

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
                return worker_result(output, read_tail_after_wait(process, errors), process.returncode)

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
                return worker_result(output, stderr, process.returncode)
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
