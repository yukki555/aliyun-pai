"""Payload and diagnostic helpers shared by Aliyun PAI CLI commands."""

from datetime import datetime, timedelta, timezone
from itertools import islice
import re

from .client import _extract_pod_count
from .common import ACTIVE_DLC_STATUSES, ALL_DLC_STATUSES, object_value, redact_response, response
from .host import probe_host
from .jobs import RESOURCE_FIELDS, SETTINGS, SOURCE_FIELDS, VPC_FIELDS
from .probe import (_gpu_count, _number, _quota_headroom, analyze_quota_queue, list_quota_queue,
                    select_diagnostic_pods)


def expand_statuses(raw):
    known = {status.lower(): status for status in ALL_DLC_STATUSES}
    value = raw.strip().lower()
    if value == "all":
        return None
    if value == "active":
        return list(ACTIVE_DLC_STATUSES)
    statuses = {}
    for token in raw.split(","):
        status = known.get(token.strip().lower())
        if status is None:
            raise ValueError(f"Invalid DLC status {token.strip()!r}. Use All, Active, or {', '.join(ALL_DLC_STATUSES)}.")
        statuses[status] = None
    return list(statuses)


def _utc(value):
    parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith(("Z", "z")) else value)
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)


def parse_since(value, now=None):
    try:
        duration = re.fullmatch(r"(\d+)([mhd])", value.strip(), re.I)
        if duration:
            units = {"m": "minutes", "h": "hours", "d": "days"}
            now = now or datetime.now(timezone.utc)
            if now.tzinfo is None:
                now = now.replace(tzinfo=timezone.utc)
            parsed = now.astimezone(timezone.utc) - timedelta(**{units[duration[2].lower()]: int(duration[1])})
        else:
            parsed = _utc(value.strip())
        return parsed.strftime("%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, OverflowError) as error:
        raise ValueError(f"Invalid --since value {value!r}. Use a duration such as 30m, 2h, 7d or an ISO-8601 date.") from error


def _first(*values):
    return next((value for value in values if value is not None and value != ""), None)


def summarize_job(job):
    spec = (job.get("JobSpecs") or [{}])[0]
    resources = spec.get("ResourceConfig") or {}
    count = _extract_pod_count(job)
    pods = job.get("Pods") or job.get("JobPods") or []
    if isinstance(pods, dict):
        pods = pods.get("Pod") or []
    command_lines = (job.get("UserCommand") or "").splitlines()
    command_preview = " ; ".join(line.strip() for line in command_lines if line.strip())[:120]
    return {
        **{key: job.get(key) for key in ("JobId", "Status", "Priority", "DisplayName")},
        "Pods": count if count is not None else len(pods),
        **{key: _first(job.get("Request" + key), resources.get(key)) for key in ("GPU", "CPU", "Memory")},
        "User": _first(job.get("Username"), job.get("UserId")),
        **{key: job.get(key) for key in ("WorkspaceId", "ResourceId")},
        "Created": job.get("GmtCreateTime"), "Running": job.get("GmtRunningTime"),
        "Duration": _first(job.get("Duration"), job.get("DurationSeconds"), job.get("RunningTime")),
        **{key: job.get(key) for key in ("ReasonCode", "ReasonMessage")},
        "Image": spec.get("Image"), "CommandPreview": command_preview,
    }


def summarize_quota_row(quota):
    details = quota.get("QuotaDetails") or {}
    nodes = details.get("NodeStatistics") or quota.get("NodeStatistics") or {}
    total = _first(quota.get("TotalQuota"), details.get("TotalQuota"), details.get("ActualMinQuota"))
    allocated = _first(quota.get("AllocatedQuota"), details.get("AllocatedQuota"))
    return {
        "QuotaId": _first(quota.get("QuotaId"), quota.get("ResourceId")),
        "QuotaName": _first(quota.get("QuotaName"), quota.get("DisplayName"), quota.get("Name")),
        "GPUType": _first(quota.get("GPUType"), details.get("GPUType")),
        "Status": _first(quota.get("Status"), quota.get("QuotaStatus")),
        "TotalGPU": _first(quota.get("TotalGPU"), _gpu_count(total)),
        "AllocatedGPU": _first(quota.get("AllocatedGPU"), _gpu_count(allocated)),
        "EmptyNodes": _first(quota.get("EmptyNodes"), nodes.get("EmptyNodeNum")),
        "AllocatedNodes": _first(quota.get("AllocatedNodes"), nodes.get("AllocatedNodeNum")),
    }


def quota_queue_status(sdk, config, quotas, node_summary):
    free_pods = node_summary.get("schedulable_pods")
    pod_gpu = _number(config.get("pod_gpu")) or 0
    if free_pods is None and quotas:
        free_pods = _quota_headroom(quotas[0], pod_gpu)
    return analyze_quota_queue(list_quota_queue(sdk), resource_id=config.get("resource_id"),
                               physical_free_pods=free_pods, our_priority=config.get("priority"))


_JOB_FIELDS = {
    "accessibility": "Accessibility", "workspace_id": "WorkspaceId", "resource_id": "ResourceId",
    "job_type": "JobType", "description": "Description", "priority": "Priority",
    "job_max_running_time_minutes": "JobMaxRunningTimeMinutes", "scheduling_strategy": "SchedulingStrategy",
    "success_policy": "SuccessPolicy", "envs": "Envs", "data_sources": "DataSources", "user_vpc": "UserVpc",
}


_OPTIONAL_COLLECTIONS = {"Envs", "Tags", "DataSources"}


def _mapped(row, fields):
    result = {}
    for key, field in fields.items():
        value = row.get(field)
        if value is None or (isinstance(value, str) and not value.strip()):
            continue
        if field in _OPTIONAL_COLLECTIONS and isinstance(value, (dict, list)) and not value:
            continue
        result[key] = value
    return result


def _select(row, fields):
    return _mapped(row, {key: key for key in fields})


def export_job_template(job):
    template = _select(job, ("Accessibility", "WorkspaceId", "ResourceId", "DisplayName", "Description",
                             "JobType", "UserCommand", "Priority", "JobMaxRunningTimeMinutes",
                             "SchedulingStrategy", "SuccessPolicy", "Envs", "DataSources"))
    if "JobSpecs" in job:
        template["JobSpecs"] = []
        for spec in job["JobSpecs"]:
            clean = _select(spec, ("Type", "Image", "PodCount", "EcsSpec", "RestartPolicy"))
            if "ResourceConfig" in spec:
                clean["ResourceConfig"] = _select(spec["ResourceConfig"], ("GPU", "CPU", "Memory", "SharedMemory", "GPUType"))
            template["JobSpecs"].append(clean)
    if isinstance(job.get("Settings"), dict):
        template["Settings"] = _select(job["Settings"], SETTINGS.values())
    sources = [_select(source, SOURCE_FIELDS) for source in template.pop("DataSources", [])]
    sources = [source for source in sources if source]
    if sources:
        template["DataSources"] = sources
    if isinstance(job.get("UserVpc"), dict):
        vpc = _select(job["UserVpc"], (*VPC_FIELDS, "ExtendedCidrs"))
        if "ExtendedCidrs" in vpc:
            extended_cidrs = vpc.pop("ExtendedCidrs")
            vpc.setdefault("ExtendedCIDRs", extended_cidrs)
        template["UserVpc"] = vpc
    return template


def template_to_job_request(data):
    template = object_value(data.get("template", data), "CreateJob template")
    config = _mapped(template, _JOB_FIELDS)
    spec = (template.get("JobSpecs") or [{}])[0]
    config.update(_mapped(spec, {"pod_type": "Type", "image": "Image", "pod_count": "PodCount",
                                 "ecs_spec": "EcsSpec", "restart_policy": "RestartPolicy"}))
    config.update(_mapped(spec.get("ResourceConfig") or {}, RESOURCE_FIELDS))
    config.update(_mapped(template.get("Settings") or {}, SETTINGS))
    for key in ("workspace_id", "resource_id"):
        if key in config:
            config[key] = str(config[key])
    for key in ("pod_count", "pod_gpu", "pod_cpu", "priority", "job_max_running_time_minutes"):
        if isinstance(config.get(key), str):
            config[key] = int(config[key])
    if isinstance(config.get("data_sources"), list):
        sources = [_mapped(source, {key: key for key in source}) if isinstance(source, dict) else source
                   for source in config.pop("data_sources")]
        sources = [source for source in sources if source != {}]
        if sources:
            config["data_sources"] = sources
    if "user_vpc" in config:
        vpc = dict(config["user_vpc"])
        vpc = _mapped(vpc, {key: key for key in vpc})
        if "ExtendedCIDRs" not in vpc and "ExtendedCidrs" in vpc:
            vpc["ExtendedCIDRs"] = vpc["ExtendedCidrs"]
        vpc.pop("ExtendedCidrs", None)
        config["user_vpc"] = vpc
    return {"config": config, **_mapped(template, {"display_name": "DisplayName", "rendered_cmd": "UserCommand"})}


def parse_env_pairs(pairs):
    env = {}
    for pair in pairs or []:
        key, separator, value = pair.partition("=")
        if not separator or not key.strip() or "\0" in pair:
            raise ValueError("Expected --env KEY=VALUE with a non-empty key")
        env[key] = value
    return env


def _job_time(job):
    try:
        return _utc(job.get("GmtCreateTime") or "")
    except (TypeError, ValueError, AttributeError):
        return datetime.min.replace(tzinfo=timezone.utc)


def _gpu_number(job):
    return _number(summarize_job(job)["GPU"]) or 0


def filter_jobs(jobs, *, name=None, user=None, gpu_min=None, since_iso=None):
    since = _utc(since_iso) if since_iso else None
    for job in jobs:
        if not isinstance(job, dict):
            continue
        if name and name.casefold() not in str(job.get("DisplayName") or "").casefold():
            continue
        if user and not any(user.casefold() in str(job.get(key) or "").casefold() for key in ("Username", "UserId")):
            continue
        if gpu_min is not None and not _gpu_number(job) >= gpu_min:
            continue
        if since is not None and _job_time(job) < since:
            continue
        yield job


def list_jobs(sdk, statuses, *, show_own=False, limit=None, **filters):
    if limit == 0:
        return []
    if not statuses or len(statuses) == 1:
        rows = sdk.jobs(status=statuses[0] if statuses else None, show_own=show_own)
    else:
        seen = set()
        unique = []
        for status in statuses:
            for row in sdk.jobs(status=status, show_own=show_own):
                if not isinstance(row, dict):
                    continue
                job_id = row.get("JobId")
                if job_id and job_id in seen:
                    continue
                if job_id:
                    seen.add(job_id)
                unique.append(row)
        rows = sorted(unique, key=_job_time, reverse=True)
    filtered = filter_jobs(rows, **filters)
    return list(filtered if limit is None else islice(filtered, limit))


POD_FIELDS = ("PodId", "PodUid", "Status", "Ip", "NodeName", "GmtCreateTime", "GmtStartTime",
              "GmtFinishTime", "ReasonCode", "ReasonMessage")


def summarize_pods(pods):
    return [{key: pod[key] for key in POD_FIELDS if pod.get(key) is not None} for pod in pods]


def triage_job(sdk, job_id, *, pod_id=None, max_events=30, max_lines=120, max_pods=4, containers=None):
    job = sdk.get(job_id, need_detail=True)
    pods = select_diagnostic_pods(job)
    selected = pods[:max_pods]
    if pod_id:
        selected = [next((pod for pod in pods if pod["PodId"] == pod_id), {"PodId": pod_id})]
    result = response(job_id=job_id, job_summary=summarize_job(job), pods=summarize_pods(pods),
                      job_events=[], pod_events=[], logs=[], warnings=[])
    try:
        result["job_events"] = sdk.job_events(job_id, max_events_num=max_events)
    except Exception as error:
        result["warnings"].append(f"GetJobEvents failed: {error}")
    if selected:
        pod = selected[0]
        result["pod_id"] = pod["PodId"]
        try:
            result["pod_events"] = sdk.pod_events(job_id, pod["PodId"], pod_uid=pod.get("PodUid"),
                                                   max_events_num=max_events)
        except Exception as error:
            result["warnings"].append(f"GetPodEvents failed for {pod['PodId']}: {error}")
    for pod in selected:
        try:
            output = sdk.logs(job_id, pod["PodId"], pod.get("PodUid"), max_lines=max_lines,
                              containers=containers)
            result["logs"].append({"pod_id": pod["PodId"], "text": output})
        except Exception as error:
            result["warnings"].append(f"GetPodLogs failed for {pod['PodId']}: {error}")
    return redact_response(result, getattr(sdk, "secrets", ()))


def cluster_snapshot(config, paths, *, include_host=False, include_dsw=False, active_limit=30):
    from .cli import DLC, _dsw, _quota
    from .client import occupied_pods

    sdk = DLC(config, paths)
    inventory = {}
    for status in ACTIVE_DLC_STATUSES:
        inventory[status] = list(sdk.jobs(status=status, show_own=False))
    active = list_jobs(_ActiveJobs(inventory), ACTIVE_DLC_STATUSES)
    pods = occupied_pods(_ActiveJobs(inventory, sdk))

    warnings = []
    try:
        result = _quota(config, paths, active_pods=pods)
    except Exception as error:
        result = response(occupied_pods=pods)
        warnings.append(f"Quota probe failed: {error}")
    counts = dict.fromkeys(ACTIVE_DLC_STATUSES, 0)
    sources = {row.get("JobId"): status for status in reversed(ACTIVE_DLC_STATUSES)
               for row in inventory[status] if isinstance(row, dict)}
    summaries = []
    for job in active:
        status = job.get("Status") or sources.get(job.get("JobId"), "Unknown")
        counts[status] = counts.get(status, 0) + 1
        if len(summaries) < active_limit:
            summaries.append({**summarize_job(job), "Status": status})
    result.update(active_jobs=summaries, active_job_count=len(active), active_status_counts=counts,
                  active_pods=pods, active_gpus=sum(_allocated_gpus(job) for job in active))
    if include_host:
        try:
            result["host"] = probe_host(config.get("default_host_paths"))
        except Exception as error:
            warnings.append(f"Host probe failed: {error}")
    if include_dsw:
        try:
            dsw = _dsw(config, paths, {})
            if not dsw["ok"]:
                warnings.append(dsw["error"])
            else:
                result["dsw"] = dsw["instances"]
        except Exception as error:
            warnings.append(f"DSW probe failed: {error}")
    result["warnings"] = warnings
    return redact_response(result, getattr(sdk, "secrets", ()))


def _allocated_gpus(job):
    request = _number(job.get("RequestGPU"))
    if request is not None:
        return request
    return sum((_number(spec.get("PodCount")) or 0) * (_number((spec.get("ResourceConfig") or {}).get("GPU")) or 0)
               for spec in job.get("JobSpecs") or [])


class _ActiveJobs:
    def __init__(self, inventory, sdk=None):
        self.inventory = inventory
        self.sdk = sdk

    def jobs(self, *, status, show_own):
        return self.inventory[status]

    def get(self, job_id, *, need_detail):
        return self.sdk.get(job_id, need_detail=need_detail)
