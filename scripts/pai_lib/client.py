from contextlib import contextmanager
import importlib
import inspect
import os
from pathlib import Path
import re
import sys
from threading import RLock

from .common import ACTIVE_DLC_STATUSES, normalized_fields, object_value, optional_json, sanitize, string_list
from .profiles import infer_region_id, vpc_endpoint_for


_PROXY_KEYS = ("http_proxy", "https_proxy", "all_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY")
_PROXY_LOCK = RLock()


@contextmanager
def _clean_proxy_env(respect_proxy=False):
    with _PROXY_LOCK:
        if respect_proxy:
            yield
            return
        original = {key: os.environ.pop(key) for key in _PROXY_KEYS if key in os.environ}
        try:
            yield
        finally:
            for key in _PROXY_KEYS:
                os.environ.pop(key, None)
            os.environ.update(original)


def credential_spec(env, profile_path, sts_path):
    """Return the highest-priority configured credentials provider."""
    def from_fields(data, require_token=False):
        fields = normalized_fields(object_value(data, "credential profile"))
        uri = fields.get("credentialsuri") or fields.get("credentialsuripath")
        if uri and not require_token:
            return {"type": "credentials_uri", "credentials_uri": uri}
        key_id, secret = fields.get("accesskeyid"), fields.get("accesskeysecret")
        token = fields.get("ststoken") or fields.get("securitytoken")
        if key_id and secret and (token or not require_token):
            values = {"type": "sts" if token else "access_key",
                      "access_key_id": key_id, "access_key_secret": secret}
            if token:
                values["security_token"] = token
            return values
        return None

    if env.get("ALIBABA_CLOUD_CREDENTIALS_URI"):
        return {"type": "credentials_uri", "credentials_uri": env["ALIBABA_CLOUD_CREDENTIALS_URI"]}
    profile = optional_json(profile_path)
    if profile is not None:
        profile = object_value(profile, "Aliyun CLI configuration")
        current = profile.get("current") or profile.get("current_profile") or "default"
        profiles = profile.get("profiles", [])
        if isinstance(profiles, dict):
            active = profiles.get(current, {})
        else:
            active = next((row for row in profiles if row.get("name") == current), {})
        spec = from_fields(active)
        if spec:
            return spec
    sts = optional_json(sts_path)
    if sts is not None:
        spec = from_fields(sts, require_token=True)
        if spec:
            return spec
    raise ValueError("No Aliyun credentials provider is configured")


def sdk_paths(config):
    key = "gateway_sdk_paths" if config.get("gateway_ssh_target") else "sdk_paths"
    return string_list(config.get(key, config.get("sdk_paths", [])), key)


def add_sdk_paths(paths):
    sys.path[:0] = [path for path in dict.fromkeys(paths) if path not in sys.path]


def _model(factory, **kwargs):
    """Skip fields absent from older generated models and strict test doubles."""
    try:
        parameters = inspect.signature(factory).parameters
    except (TypeError, ValueError):
        return factory(**kwargs)
    if not any(p.kind == inspect.Parameter.VAR_KEYWORD for p in parameters.values()):
        kwargs = {key: value for key, value in kwargs.items() if key in parameters}
    return factory(**kwargs)


def _body(result):
    body = result.body
    return body if isinstance(body, dict) else body.to_map() if body is not None else {}


def _rows(body, key, singular):
    rows = body.get(key) or []
    if isinstance(rows, dict):
        rows = rows.get(singular) or []
    return rows if isinstance(rows, list) else []


def extract_jobs(body):
    return _rows(body, "Jobs", "Job")


def _more_pages(body, rows, number, size):
    total = body.get("TotalCount", body.get("Total"))
    return bool(rows) and (len(rows) >= size if total is None else number * size < int(total))


class _SDK:
    def __init__(self, config, paths, package, endpoint):
        self.config = config
        if config.get("use_vpc_endpoints") is True:
            endpoint = vpc_endpoint_for(endpoint)
        add_sdk_paths(paths)
        client = importlib.import_module(package + ".client")
        self.models = importlib.import_module(package + ".models")
        from alibabacloud_credentials.client import Client as CredentialClient
        from alibabacloud_credentials.models import Config as CredentialConfig
        if hasattr(client, "open_api_util_models") and hasattr(client, "RuntimeOptions"):
            Config = client.open_api_util_models.Config
            RuntimeOptions = client.RuntimeOptions
        else:
            from alibabacloud_tea_openapi.models import Config
            from alibabacloud_tea_util.models import RuntimeOptions

        self.runtime = RuntimeOptions(autoretry=False, max_attempts=1)
        spec = credential_spec(os.environ, Path.home() / ".aliyun/config.json",
                               Path("/mnt/.alibabacloud/credentials"))
        self.secrets = sorted({value for key, value in spec.items() if key != "type"},
                              key=len, reverse=True)
        try:
            with _clean_proxy_env(bool(config.get("respect_proxy"))):
                credential = CredentialClient(CredentialConfig(**spec))
                fields = {"endpoint": endpoint, "region_id": infer_region_id(config), "credential": credential}
                try:
                    connection = Config(**fields, connect_timeout=10000, read_timeout=30000)
                except TypeError:
                    connection = Config(**fields)
                self.client = client.Client(connection)
        except Exception as error:
            raise RuntimeError(sanitize(str(error), self.secrets)) from None

    def call(self, operation, *args):
        try:
            with _clean_proxy_env(bool(getattr(self, "config", {}).get("respect_proxy"))):
                result = getattr(self.client, operation + "_with_options")(*args, {}, self.runtime)
            return _body(result)
        except Exception as error:
            raise RuntimeError(sanitize(str(error), self.secrets)) from None


class DLC(_SDK):
    PACKAGE = "alibabacloud_pai_dlc20201203"

    def __init__(self, config, sdk_paths=()):
        region = infer_region_id(config)
        endpoint = config.get("endpoint") or (f"pai-dlc.{region}.aliyuncs.com" if region else None)
        if not endpoint:
            raise ValueError("DLC requires endpoint or region_id")
        super().__init__(config, sdk_paths, self.PACKAGE, endpoint)

    def list_page(self, page_size=50, page_number=1, show_own=False, **filters):
        fields = {key: filters[key] for key in ("start_time", "display_name", "status")
                  if filters.get(key) is not None}
        fields.update({key: self.config[key] for key in ("workspace_id", "resource_id")
                       if self.config.get(key) is not None})
        request = _model(self.models.ListJobsRequest, page_size=page_size,
                         page_number=page_number, show_own=show_own, **fields)
        return self.call("list_jobs", request)

    def jobs(self, show_own=False, **filters):
        size = filters.pop("page_size", 50)
        number = 1
        scope = {field: str(self.config[key]) for field, key in
                 (("WorkspaceId", "workspace_id"), ("ResourceId", "resource_id"))
                 if self.config.get(key) is not None}
        while True:
            body = self.list_page(size, number, show_own=show_own, **filters)
            rows = extract_jobs(body)
            for row in rows:
                # Pass malformed rows through so quota calculations can report unknown occupancy.
                if not isinstance(row, dict) or all(str(row.get(field, value)) == value
                                                   for field, value in scope.items()):
                    yield row
            if not _more_pages(body, rows, number, size):
                return
            number += 1

    @staticmethod
    def _create_request(models, payload):
        request = models.CreateJobRequest().from_map(payload)
        if hasattr(request, "validate"):
            request.validate()
        return request

    @classmethod
    def validate_payload(cls, payload):
        models = importlib.import_module(cls.PACKAGE + ".models")
        request = cls._create_request(models, payload)
        return request.to_map() if hasattr(request, "to_map") else payload

    def create(self, payload, *, dry_run=False):
        fields = {**payload, "DryRun": True} if dry_run else dict(payload)
        request = self._create_request(self.models, fields)
        body = self.call("create_job", request)
        return body if dry_run else body["JobId"]

    def update(self, job_id, *, priority=None, accessibility=None, description=None, user_command=None):
        if all(value is None for value in (priority, accessibility, description, user_command)):
            raise ValueError("At least one update field is required.")
        if priority is not None and (type(priority) is not int or not 1 <= priority <= 9):
            raise ValueError("Priority must be an integer from 1 to 9.")
        if accessibility is not None:
            accessibility = accessibility.strip().upper() if isinstance(accessibility, str) else None
            if accessibility not in ("PUBLIC", "PRIVATE"):
                raise ValueError("Accessibility must be PUBLIC or PRIVATE.")
        if description is not None and not isinstance(description, str):
            raise ValueError("Description must be a string.")
        if user_command is not None and not isinstance(user_command, str):
            raise ValueError("User command must be a string.")

        model = getattr(self.models, "UpdateJobRequest", None)
        if model is None or not hasattr(self.client, "update_job_with_options"):
            raise ImportError("UpdateJobRequest is unavailable in alibabacloud_pai_dlc20201203")
        fields = {"priority": priority, "accessibility": accessibility,
                  "description": description, "user_command": user_command}
        request = model(**{key: value for key, value in fields.items() if value is not None})
        if hasattr(request, "validate"):
            request.validate()
        return self.call("update_job", job_id, request)

    def get(self, job_id, *, need_detail=True):
        body = self.call("get_job", job_id, _model(self.models.GetJobRequest, need_detail=need_detail))
        return body.get("Job", body)

    def job_events(self, job_id, *, max_events_num=100, start_time=None, end_time=None):
        request = _model(self.models.GetJobEventsRequest, max_events_num=max_events_num,
                         start_time=start_time, end_time=end_time)
        return _rows(self.call("get_job_events", job_id, request), "Events", "Event")

    def pod_events(self, job_id, pod_id, *, pod_uid=None, max_events_num=100):
        request = _model(self.models.GetPodEventsRequest, pod_uid=pod_uid, max_events_num=max_events_num)
        return _rows(self.call("get_pod_events", job_id, pod_id, request), "Events", "Event")

    def logs(self, job_id, pod_id, pod_uid=None, *, max_lines=200, containers=None, download_to_file=False):
        fields = {"max_lines": max_lines}
        if pod_uid is not None:
            fields["pod_uid"] = pod_uid
        if containers is not None:
            fields["containers"] = containers if isinstance(containers, str) else ",".join(containers)
        if download_to_file:
            fields["download_to_file"] = True
        request = _model(self.models.GetPodLogsRequest, **fields)
        logs = self.call("get_pod_logs", job_id, pod_id, request).get("Logs") or ""
        if isinstance(logs, list):
            logs = "\n".join(map(str, logs))
        return sanitize(str(logs), self.secrets)

    def sanity_check_results(self, job_id):
        model = getattr(self.models, "ListJobSanityCheckResultsRequest", None)
        args = (model(),) if model else ()
        return self.call("list_job_sanity_check_results", job_id, *args)

    def stop(self, job_id):
        self.call("stop_job", job_id)


def validate_sdk_payload(config, payload):
    add_sdk_paths(sdk_paths(config))
    try:
        return DLC.validate_payload(payload)
    except ImportError:
        return payload


class PAIStudio(_SDK):
    PACKAGE = "alibabacloud_paistudio20220112"

    def __init__(self, config, sdk_paths=()):
        region = infer_region_id(config)
        endpoint = config.get("paistudio_endpoint") or (f"pai.{region}.aliyuncs.com" if region else None)
        if not endpoint:
            raise ValueError("PAI Studio requires paistudio_endpoint or region_id")
        super().__init__(config, sdk_paths, self.PACKAGE, endpoint)

    def list_quotas(self, workspace_id=None, quota_id=None, verbose=True):
        number, size = 1, 50
        result = []
        while True:
            scopes = {}
            if workspace_id is not None:
                scopes["workspace_ids"] = str(workspace_id)
            if quota_id is not None:
                scopes["quota_ids"] = str(quota_id)
            request = _model(self.models.ListQuotasRequest, verbose=verbose, page_number=number,
                             page_size=size, **scopes)
            body = self.call("list_quotas", request)
            rows = _rows(body, "Quotas", "Quota")
            result.extend(row for row in rows if quota_id is None or
                          str(row.get("QuotaId", row.get("ResourceId"))) == str(quota_id))
            if not _more_pages(body, rows, number, size):
                return result
            number += 1

    def list_nodes(self, quota_id=None, verbose=True):
        model = getattr(self.models, "ListNodesRequest", None)
        if model is None or not hasattr(self.client, "list_nodes_with_options"):
            raise ImportError("ListNodesRequest is unavailable in alibabacloud_paistudio20220112")
        number, size = 1, 100
        result = []
        scope = {"quota_id": str(quota_id)} if quota_id else {}
        while True:
            request = _model(model, verbose=verbose, page_number=number, page_size=size, **scope)
            body = self.call("list_nodes", request)
            batch = _rows(body, "Nodes", "Node")
            result.extend(batch)
            if not _more_pages(body, batch, number, size):
                return result
            number += 1


class PAIDSW(_SDK):
    PACKAGE = "alibabacloud_pai_dsw20220101"

    def __init__(self, config, sdk_paths=()):
        region = infer_region_id(config)
        endpoint = config.get("dsw_endpoint") or (f"pai-dsw.{region}.aliyuncs.com" if region else None)
        if not endpoint:
            raise ValueError("PAI DSW requires dsw_endpoint or region_id")
        super().__init__(config, sdk_paths, self.PACKAGE, endpoint)

    def list_instances(self, workspace_id=None, status=None, page_size=50):
        number = 1
        result = []
        while True:
            request = _model(self.models.ListInstancesRequest, workspace_id=workspace_id, status=status,
                             page_number=number, page_size=page_size)
            body = self.call("list_instances", request)
            rows = _rows(body, "Instances", "Instance")
            result.extend(rows)
            if not _more_pages(body, rows, number, page_size):
                return result
            number += 1

    def get_instance(self, instance_id):
        model = getattr(self.models, "GetInstanceRequest", None)
        body = self.call("get_instance", instance_id, *((model(),) if model else ()))
        return body.get("Instance", body)


def quota_unavailable(error):
    text = str(error)
    return (isinstance(error, ImportError)
            or bool(re.search(r"No module named|RAMForbidden|AccessDenied|NoPermission|Forbidden", text, re.I))
            or bool(re.search(r"\b(?:http\s*code|status\s*code|code)\s*[:=]?\s*403\b"
                              r"|(?:^|[\s:(])403(?:\s|$|:)", text, re.I)))


def is_missing_sdk_error(error, package=None):
    if isinstance(error, ModuleNotFoundError) and error.name:
        return package is None or error.name.split(".")[0] == package
    message = str(error)
    if "No module named" not in message:
        return False
    return package is None or bool(re.search(r"\b" + re.escape(package) + r"\b", message))


def _pod_count_value(value):
    if type(value) is int and value >= 0:
        return value
    if isinstance(value, str) and re.fullmatch(r"\d+", value.strip()):
        try:
            return int(value)
        except ValueError:
            return None
    return None


def _extract_pod_count(job):
    if not isinstance(job, dict):
        return None
    count = _pod_count_value(job.get("PodCount"))
    if count is not None:
        return count
    specs = job.get("JobSpecs")
    if not isinstance(specs, list) or not specs:
        return None
    total = 0
    for spec in specs:
        count = _pod_count_value(spec.get("PodCount")) if isinstance(spec, dict) else None
        if count is None:
            return None
        total += count
    return total


def occupied_pods(sdk, statuses=ACTIVE_DLC_STATUSES):
    seen = set()
    total = 0
    for status in statuses:
        for job in sdk.jobs(show_own=False, status=status):
            if not isinstance(job, dict):
                return None
            job_id = job.get("JobId")
            if not isinstance(job_id, str) or not job_id.strip():
                return None
            if job_id in seen:
                continue
            seen.add(job_id)
            count = _extract_pod_count(job)
            if count is None:
                try:
                    count = _extract_pod_count(sdk.get(job_id, need_detail=True))
                except Exception:
                    return None
                if count is None:
                    return None
            total += count
    return total
