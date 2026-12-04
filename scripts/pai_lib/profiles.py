"""Regional defaults applied only when explicitly selected."""

from copy import deepcopy
import json
import os
from pathlib import Path
import re
import shlex

from .common import normalized_fields, object_value, reject_json_constant, string_list, string_value


def _regional(region, **defaults):
    return {
        "region_id": region,
        "endpoint": f"pai-dlc.{region}.aliyuncs.com",
        "paistudio_endpoint": f"pai.{region}.aliyuncs.com",
        "dsw_endpoint": f"pai-dsw.{region}.aliyuncs.com",
        "job_type": "PyTorchJob",
        "accessibility": "PUBLIC",
        "oversold_type": "ForbiddenQuotaOverSold",
        **defaults,
    }


DEFAULT_LOCAL_PROFILES_PATH = Path("~/.config/aliyun-pai/profiles.json")
_SYSTEM_PYTHONS = ("/usr/local/bin/python3", "/opt/conda/bin/python", "/usr/bin/python3", "python3")


def _gateway_defaults(label, paths):
    return {
        "agents_md_label": label,
        "gateway_python": "auto",
        "gateway_python_candidates": list(_SYSTEM_PYTHONS),
        "default_host_paths": paths,
    }


PROFILES = {
    "hangzhou-ppu": _regional(
        "cn-hangzhou",
        pod_count=1, pod_gpu=16, pod_cpu=176, pod_memory="1600Gi", pod_shared_memory="1600Gi",
        driver="2.0.0", enable_rdma=True, priority=6, job_max_running_time_minutes=60,
        off_limits_labels=[],
        **_gateway_defaults(["Hangzhou-Primary", "Hangzhou-8PPU", "Hangzhou"],
                            ["/mnt/cpfs", "/mnt/data", "/mnt/workspace"]),
    ),
    "ulanqab-a100": _regional(
        "cn-wulanchabu",
        enable_error_monitoring_in_aimaster=False,
        **_gateway_defaults("Ulanqab", ["/mnt/cpfs", "/mnt/workspace", "/mnt/data"]),
    ),
    "shanghai-l20z": _regional(
        "cn-shanghai",
        **_gateway_defaults("Shanghai", ["/mnt/data", "/mnt/workspace"]),
    ),
}


PROFILE_ALIASES = {
    "hz": "hangzhou-ppu", "hangzhou": "hangzhou-ppu", "hangzhou-ppu": "hangzhou-ppu",
    "wlcb": "ulanqab-a100", "ulanqab": "ulanqab-a100", "ulanqab-a100": "ulanqab-a100",
    "sh": "shanghai-l20z", "shanghai": "shanghai-l20z", "shanghai-l20z": "shanghai-l20z",
}
_ENDPOINT_FIELDS = ("endpoint", "paistudio_endpoint", "dsw_endpoint")
_PUBLIC_ENDPOINT = re.compile(r"^(pai-dlc|pai-dsw|pai)\.([a-z0-9-]+)\.aliyuncs\.com$")
_REGION = re.compile(r"\b(?:cn|ap|us|eu|me)-[a-z0-9-]+")


def _overlay_paths(profiles_file, start_dir, agents_file):
    if profiles_file is None and "PAI_PROFILES_FILE" in os.environ:
        value = os.environ["PAI_PROFILES_FILE"]
        profiles_file = value if value.strip() else ""
    if profiles_file is not None:
        if profiles_file != "":
            yield Path(profiles_file).expanduser()
        return
    user_path = DEFAULT_LOCAL_PROFILES_PATH.expanduser()
    if user_path.exists():
        yield user_path
    agents_path = find_agents_md(agents_file=agents_file, start_dir=start_dir)
    if agents_path is not None:
        workspace_path = agents_path.parent / "aliyun-pai.local.json"
        if workspace_path.exists():
            yield workspace_path


def _agents_labels(value):
    if isinstance(value, str):
        return [string_value(value, "agents_md_label")]
    labels = string_list(value, "agents_md_label")
    if not labels:
        raise ValueError("agents_md_label must be a non-empty list")
    return labels


def load_profiles(profiles_file=None, start_dir=None, *, agents_file=None):
    aliases = dict(PROFILE_ALIASES)
    layers = {name: [] for name in PROFILES}
    parents = {}
    for path in _overlay_paths(profiles_file, start_dir, agents_file):
        try:
            overlay = object_value(json.loads(path.read_text(encoding="utf-8"),
                                              parse_constant=reject_json_constant), "profile overlay")
            entries = overlay["profiles"] if "profiles" in overlay else {
                key: value for key, value in overlay.items() if key != "aliases"
            }
            for name, entry in object_value(entries, "profiles").items():
                string_value(name, "profile name")
                entry = object_value(entry, f"profile {name!r}")
                if name not in layers:
                    layers[name] = []
                    aliases[name.lower()] = name
                if "extends" in entry:
                    parents[name] = (string_value(entry["extends"], "extends"), path)
                if "agents_md_label" in entry:
                    _agents_labels(entry["agents_md_label"])
                if "off_limits_labels" in entry:
                    string_list(entry["off_limits_labels"], "off_limits_labels")
                if "gateway_python_candidates" in entry:
                    string_list(entry["gateway_python_candidates"], "gateway_python_candidates")
                layers[name].append(entry)
            for alias, target in object_value(overlay.get("aliases", {}), "aliases").items():
                aliases[string_value(alias, "profile alias").strip().lower()] = string_value(target, "alias target")
        except ValueError as error:
            raise ValueError(f"Invalid PAI profiles file {path}: {error}") from None

    resolved = {}

    def resolve(name, stack):
        if name in resolved:
            return resolved[name]
        if name in stack:
            raise ValueError("PAI profile inheritance cycle: " + " -> ".join((*stack, name)))
        if name in parents:
            parent_ref, path = parents[name]
            parent = aliases.get(parent_ref.strip().lower())
            if parent not in layers:
                raise ValueError(f"Invalid PAI profiles file {path}: profile {name!r} has unknown parent {parent_ref!r}")
            base = deepcopy(resolve(parent, (*stack, name)))
        else:
            base = deepcopy(PROFILES.get(name, {"gateway_python": "auto"}))
        for entry in layers[name]:
            if "gateway_python_candidates" in entry:
                base["gateway_python_candidates"] = list(dict.fromkeys(
                    [*entry["gateway_python_candidates"], *base.get("gateway_python_candidates", [])]
                ))
            else:
                base.setdefault("gateway_python_candidates", list(_SYSTEM_PYTHONS))
            base.update({key: deepcopy(value) for key, value in entry.items()
                         if value is not None and key not in ("extends", "gateway_python_candidates")})
        resolved[name] = base
        return base

    return {name: resolve(name, ()) for name in layers}, aliases


def canonical_profile(name, aliases=None, profiles_file=None):
    if aliases is None:
        _, aliases = load_profiles(profiles_file=profiles_file)
    if isinstance(name, str) and name.strip().lower() in aliases:
        return aliases[name.strip().lower()]
    raise ValueError(f"Unknown PAI profile {name!r}")


def vpc_endpoint_for(endpoint):
    if isinstance(endpoint, str):
        return _PUBLIC_ENDPOINT.sub(r"\1-vpc.\2.aliyuncs.com", endpoint)
    return endpoint


def rewrite_vpc_endpoints(resolved, explicit):
    gateway = resolved.get("gateway_ssh_target")
    use_vpc = resolved.get("use_vpc_endpoints")
    endpoint = resolved.get("endpoint") or ""
    if use_vpc is True or (use_vpc is not False and gateway and isinstance(gateway, str) and gateway.lower() != "auto"
                           and isinstance(endpoint, str) and _PUBLIC_ENDPOINT.fullmatch(endpoint)):
        for field in _ENDPOINT_FIELDS:
            if field in resolved and (use_vpc is True or field not in explicit):
                resolved[field] = vpc_endpoint_for(resolved[field])


def resolve_config(config, *, profile_set=None, profile_resolved=False):
    config = object_value(config, "config")
    defaults = {}
    if not profile_resolved:
        if profile_set is None:
            profile_set = load_profiles(profiles_file=config.get("profiles_file"), start_dir=config.get("workspace_dir"),
                                        agents_file=config.get("agents_file"))
        profiles, aliases = profile_set
        if config.get("profile") is not None:
            name = canonical_profile(config["profile"], aliases)
            if name not in profiles:
                raise ValueError(f"Unknown PAI profile {name!r}")
            defaults = deepcopy(profiles[name])
            config = {**config, "profile": name}
    resolved = {**defaults, **config}
    if resolved.get("gateway_python") is None:
        resolved.pop("gateway_python", None)
        if "gateway_python" in defaults:
            resolved["gateway_python"] = defaults["gateway_python"]
    if "data_sources" in resolved and resolved["data_sources"] is None:
        resolved["data_sources"] = []
    rewrite_vpc_endpoints(resolved, config)
    if "data_sources" not in resolved and "default_data_sources" in resolved:
        resolved["data_sources"] = resolved["default_data_sources"]
    if resolved.get("with_all_mounts") is True and resolved.get("extra_ro_mounts"):
        sources = list(resolved.get("data_sources") or [])

        def mount_path(source):
            return normalized_fields(source).get("mountpath", "").rstrip("/")

        paths = {mount_path(source) for source in sources}
        for source in resolved["extra_ro_mounts"]:
            path = mount_path(source)
            if path not in paths:
                sources.append(source)
                paths.add(path)
        resolved["data_sources"] = sources
    return resolved


def infer_region_id(config):
    if config.get("region_id"):
        return config["region_id"]
    for field in _ENDPOINT_FIELDS:
        matches = _REGION.findall(config.get(field) or "")
        if matches:
            return next((region for region in matches if region.startswith("cn-")), matches[0])
    return None


def _agents_files(agents_file, start_dir):
    explicit = agents_file or os.environ.get("PAI_AGENTS_MD")
    if explicit:
        yield Path(explicit).expanduser().absolute()
    else:
        start = Path(start_dir or Path.cwd()).resolve()
        for directory in (start, *start.parents):
            yield directory / "AGENTS.md"


def find_agents_md(agents_file=None, start_dir=None):
    return next((path for path in _agents_files(agents_file, start_dir) if path.is_file()), None)


def resolve_gateway_from_agents_md(profile, agents_file=None, start_dir=None, *, profiles_file=None, profile_set=None):
    from .gateway import gateway_address

    if profile_set is None:
        profile_set = load_profiles(profiles_file=profiles_file, start_dir=start_dir, agents_file=agents_file)
    profiles, aliases = profile_set
    name = canonical_profile(profile, aliases)
    local_labels = {"hangzhou-ppu": "杭州", "ulanqab-a100": "乌兰察布", "shanghai-l20z": "上海"}
    settings = profiles.get(name, {})
    label = settings.get("agents_md_label")
    off_limits = {label.casefold() for label in settings.get("off_limits_labels", [])}
    labels = {}
    for candidate in [*(_agents_labels(label) if label is not None else []), name, local_labels.get(name)]:
        if candidate and candidate.casefold() not in off_limits:
            labels.setdefault(candidate.casefold(), candidate)
    files = [(path, path.read_text(encoding="utf-8").splitlines())
             for path in _agents_files(agents_file, start_dir) if path.is_file()]
    invalid = None
    candidates = []
    seen = set()
    for label in labels.values():
        pattern = re.compile(r"^\s*(?:[-*]\s+)?(" + re.escape(label) + r")\s*[:：]\s*ssh\s+(.+)$", re.I)
        for path, lines in files:
            for line in lines:
                match = pattern.match(line)
                if match is None:
                    continue
                try:
                    words = shlex.split(match[2], comments=True)
                    if "-p" in words:
                        index = words.index("-p")
                        port = int(words.pop(index + 1))
                        words.pop(index)
                    else:
                        port = 22
                    if len(words) != 1:
                        raise ValueError("expected one SSH target and an optional -p port")
                    target, port = gateway_address({"gateway_ssh_target": words[0], "gateway_ssh_port": port})
                    if target.lower() == "auto":
                        raise ValueError("expected an SSH host in place of auto")
                except (IndexError, ValueError) as error:
                    if invalid is None:
                        invalid = ValueError(f"Invalid SSH entry for {name} in {path}: {error}")
                    continue
                if (target, port) not in seen:
                    seen.add((target, port))
                    candidates.append({"gateway_ssh_target": target, "gateway_ssh_port": port,
                                       "label": match[1], "agents_file": str(path)})
    if candidates:
        primary = {key: candidates[0][key] for key in ("gateway_ssh_target", "gateway_ssh_port", "agents_file")}
        return {**primary, "gateway_candidates": candidates}
    if invalid is not None:
        raise invalid
    return None
