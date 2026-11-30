"""Read-only DSW host diagnostics."""

import csv
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys

from .common import absolute_path, mount_info, redact_response, redact_secrets, string_list

_PPU_BINS = ("/usr/local/PPU_SDK/ppu-smi/bin/ppu-smi", "/usr/bin/ppu-smi")
_GPU_BINS = ("/usr/bin/nvidia-smi", "/usr/local/PPU_SDK/CUDA_SDK/bin/nvidia-smi")
_TMUX_BINS = ("/usr/bin/tmux", "/usr/local/bin/tmux", "/etc/dsw/runtime/tmux/bin/tmux")
_SDKS = ("alibabacloud_pai_dlc20201203", "alibabacloud_paistudio20220112",
         "alibabacloud_pai_dsw20220101", "alibabacloud_credentials")
_COMPUTE = re.compile(r"(?:^|[\s/])(?:python(?:\d+(?:\.\d+)*)?|torchrun|deepspeed|"
                      r"accelerate|vllm|sglang|ray|train[\w.-]*)(?=\s|$)", re.I)
_DAEMON = re.compile(r"dsw-nohang|supervisord|vscode|compile_worker|pai-gw-|"
                     r"jupyter|ipykernel|(?:^|[\s/])(?:grep|ps)(?=\s|$)", re.I)


def _capture(argv, timeout=5):
    try:
        result = subprocess.run(argv, capture_output=True, text=True, errors="replace", timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as error:
        return "", redact_secrets(error)
    if result.returncode:
        return "", redact_secrets(result.stderr.strip() or f"{argv[0]} exited with {result.returncode}")
    return result.stdout, None


def _smi(name, paths):
    return shutil.which(name) or next((path for path in paths if shutil.which(path)), None)


def _optional_int(value):
    try:
        return int(value)
    except ValueError:
        return None


def _device(index, name, util, used, total):
    return {"index": index, "name": name, "util_pct": util, "mem_used_mb": used,
            "mem_total_mb": total, "free": used is not None and used < 1024 and (util is None or util <= 5)}


def _csv_devices(output):
    devices = []
    for row in csv.reader(output.splitlines(), skipinitialspace=True):
        if len(row) != 5:
            continue
        index, name, util, used, total = map(str.strip, row)
        index = _optional_int(index)
        if index is not None:
            devices.append(_device(index, name, *map(_optional_int, (util, used, total))))
    return devices


def _ppu_devices(output):
    devices = []
    pending = None
    for line in output.splitlines():
        header = re.search(r"\|\s*(\d+)\s+(PPU[^\s|]+)", line)
        if header:
            pending = (int(header[1]), header[2])
        metrics = re.search(r"(\d+)\s*MiB\s*/\s*(\d+)\s*MiB\s*\|\s*(\d+)\s*%", line)
        if pending is not None and metrics:
            used, total, util = map(int, metrics.groups())
            devices.append(_device(*pending, util, used, total))
            pending = None
    return devices


def _accelerators():
    binary = _smi("ppu-smi", _PPU_BINS)
    kind, query, utilization = "PPU", "ppu", "ppu"
    if not binary:
        binary = _smi("nvidia-smi", _GPU_BINS)
        kind, query, utilization = ("GPU" if binary else "none"), "gpu", "gpu"
    devices, error = [], None
    if binary:
        output, error = _capture([binary, f"--query-{query}=index,name,utilization.{utilization},memory.used,memory.total",
                                  "--format=csv,noheader,nounits"])
        devices = _csv_devices(output)
        if kind == "PPU" and not devices:
            output, error = _capture([binary])
            devices = _ppu_devices(output)
        if not devices:
            error = error or "No accelerator readings returned"
    free = [device["index"] for device in devices if device["free"]]
    return {"type": kind, "smi_bin": binary, "count": len(devices), "free_count": len(free),
            "free_indices": free, "devices": devices, "error": error}


def _mounts(paths):
    rows = []
    for value in paths:
        path = absolute_path(value, "mount path")
        health = mount_info(path)
        write = mount_info(path, require_write=True) if health["mount_error"] is None else health
        stats = dict(total_gib=None, used_gib=None, free_gib=None, used_pct=None)
        if health["mount_error"] is None:
            try:
                info = os.statvfs(path)
                used = info.f_blocks - info.f_bfree
                scale = info.f_frsize / (1024 ** 3)
                stats.update(total_gib=round(info.f_blocks * scale, 2), used_gib=round(used * scale, 2),
                             free_gib=round(info.f_bavail * scale, 2),
                             used_pct=round(100 * used / info.f_blocks, 1) if info.f_blocks else None)
            except OSError as error:
                health["mount_error"] = str(error)
        rows.append({"path": str(path), **health, **stats, "writable": write["mount_error"] is None,
                     "write_error": write["mount_error"]})
    return rows


def _processes():
    output, _ = _capture(["ps", "-eo", "pid,ppid,etime,pcpu,pmem,args"])
    processes = []
    for line in output.splitlines():
        fields = line.split(None, 5)
        if len(fields) != 6 or not fields[0].isdigit() or not fields[1].isdigit():
            continue
        pid, ppid, elapsed, cpu, memory, command = fields
        if int(pid) == os.getpid() or not _COMPUTE.search(command) or _DAEMON.search(command):
            continue
        processes.append({"pid": int(pid), "ppid": int(ppid), "etime": elapsed,
                          "cpu_pct": cpu, "mem_pct": memory, "cmd": redact_secrets(command)[:180]})
        if len(processes) == 40:
            break
    return processes


def _sdk_pythons(candidates):
    probe = ("import importlib.util, json, sys; "
             "print(json.dumps({p: importlib.util.find_spec(p) is not None for p in sys.argv[1:]}))")
    rows = []
    binaries = (shutil.which(path) for path in string_list(candidates, "python_candidates"))
    for binary in dict.fromkeys(filter(None, binaries)):
        output, error = _capture([binary, "-B", "-c", probe, *_SDKS])
        try:
            packages = json.loads(output.splitlines()[-1]) if not error else {}
        except (ValueError, IndexError):
            packages, error = {}, "Python did not return SDK discovery results"
        rows.append({"python": binary, "packages": packages, "error": error})
    return rows


def probe_host(paths=None, *, check_sdks=False, python_candidates=None):
    try:
        uptime = float(Path("/proc/uptime").read_text().split()[0])
    except (OSError, ValueError, IndexError):
        uptime = None
    try:
        loadavg = list(os.getloadavg())
    except (AttributeError, OSError):
        loadavg = None
    tmux = _smi("tmux", _TMUX_BINS)
    sessions = _capture([tmux, "ls"])[0].splitlines() if tmux else []
    return redact_response({
        "hostname": socket.gethostname(), "time_utc": datetime.now(timezone.utc).isoformat(),
        "uptime_s": uptime, "loadavg": loadavg, "accelerator": _accelerators(),
        "mounts": _mounts(paths or []), "processes": _processes(), "tmux_sessions": sessions,
        "sdk_pythons": _sdk_pythons(python_candidates or [sys.executable, "python3"]) if check_sdks else [],
    }, ())
