"""Protocol and failure-path tests for the standalone DLC adapter."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
import errno
import fcntl
import io
import json
import os
from pathlib import Path
import shlex
import stat
import subprocess
import sys
import tarfile
import tempfile
from time import monotonic
from threading import Event, local
import unittest
from unittest.mock import Mock, call, patch

import pai_dlc_adapter
from types import SimpleNamespace

from pai_lib.client import DLC, PAIStudio, _extract_pod_count, credential_spec, occupied_pods
from pai_lib.common import INTENT, map_dlc_status, redact_secrets, run_safely
from pai_lib.gateway import build_bundle_bytes, ssh_command
from pai_lib.jobs import _submission_lock, reconcile, submit, wrapped_command, write_json_exclusive
from pai_lib.probe import (_quota_headroom, analyze_quota_queue, compute_slot_occupancy, preflight, probe,
                           probe_attempt, summarize_node_capacity)
from pai_lib.transfer import (TRANSFER_END, TRANSFER_END_TYPE, directory_at,
                              install_transfer, install_tree, unpack_tree)


MOCK_SDK = '''
import json
import os

from pathlib import Path
from types import SimpleNamespace


class Model:
    def __init__(self, **kwargs):
        self.fields = kwargs

    def from_map(self, data):
        self.fields = data
        return self

    def to_map(self):
        return self.fields

    def validate(self):
        assert self.fields["DisplayName"] and self.fields["UserCommand"]


class UpdateJobRequest:
    def __init__(self, *, accessibility=None, description=None, priority=None, user_command=None):
        fields = {"accessibility": accessibility, "description": description,
                  "priority": priority, "user_command": user_command}
        self.fields = {key: value for key, value in fields.items() if value is not None}
        self.validated = False

    def validate(self):
        self.validated = True


class RuntimeOptions:
    def __init__(self, *, autoretry, max_attempts):
        assert autoretry is False and max_attempts == 1
        self.settings = [autoretry, max_attempts]


class Client:
    def __init__(self, config):
        self.config = config
        assert config.fields["connect_timeout"] == 10000 and config.fields["read_timeout"] == 30000
        assert config.fields["credential"].config.fields["type"] == "credentials_uri"

    def reply(self, operation, fields, headers, runtime, result):
        assert headers == {}
        with open(os.environ["MOCK_CALLS"], "a") as stream:
            stream.write(json.dumps([operation, fields, runtime.settings]) + "\\n")
        return SimpleNamespace(body=Model().from_map(result))

    def scenario(self):
        return json.loads(Path(os.environ["MOCK_SCENARIO"]).read_text())

    def list_jobs_with_options(self, request, headers, runtime):
        scenario = self.scenario()
        fields = request.fields
        assert fields["workspace_id"] == "workspace"
        assert fields["resource_id"] == "resource"
        status = fields.get("status")
        rows = scenario.get("inventory", {}).get(status, scenario.get("running", []) if status else scenario.get("jobs", []))
        if fields.get("display_name") and scenario.get("recover") and not rows:
            if '"create_job"' in Path(os.environ["MOCK_CALLS"]).read_text():
                rows = [{"DisplayName": fields["display_name"], "JobId": "dlc-recovered",
                         "Status": "Succeeded"}]
        total = scenario.get("total_count", len(rows))
        return self.reply("list_jobs", fields, headers, runtime, {"Jobs": {"Job": rows} if scenario.get("legacy_rows") else rows, "TotalCount": total})

    def create_job_with_options(self, request, headers, runtime):
        result = self.reply("create_job", request.fields, headers, runtime,
                            {"JobId": "dlc-new", "AccessKeySecret": "server-fixture-secret"})
        if self.scenario().get("ambiguous"):
            raise ConnectionError('AccessKeySecret="opaque-fixture"; response lost')
        return result

    def update_job_with_options(self, job_id, request, headers, runtime):
        assert request.validated
        result = self.reply("update_job", [job_id, request.fields], headers, runtime,
                            {"RequestId": "request-update"})
        scenario = self.scenario()
        job = scenario.setdefault("job_details", {}).setdefault(job_id, {})
        fields = {"accessibility": "Accessibility", "description": "Description",
                  "priority": "Priority", "user_command": "UserCommand"}
        for key, value in request.fields.items():
            if fields[key] != scenario.get("update_mismatch"):
                job[fields[key]] = value
        Path(os.environ["MOCK_SCENARIO"]).write_text(json.dumps(scenario))
        return result

    def get_job_with_options(self, job_id, request, headers, runtime):
        assert type(request.fields.get("need_detail")) is bool
        scenario = self.scenario()
        result = {"Status": scenario.get("status", "Succeeded"), "Accessibility": "PUBLIC",
                  "Pods": [{"PodId": "pod-1", "PodUid": "uid-1"}], **scenario.get("job", {}),
                  **scenario.get("job_details", {}).get(job_id, {})}
        reply = self.reply("get_job", job_id, headers, runtime, result)
        if job_id in scenario.get("job_details", {}) and scenario.get("post_update_get_error"):
            assert request.fields["need_detail"] is True
            raise RuntimeError(scenario["post_update_get_error"])
        return reply

    def get_pod_logs_with_options(self, job_id, pod_id, request, headers, runtime):
        result = self.reply("get_pod_logs", [job_id, pod_id, request.fields],
                            headers, runtime, {"Logs": [] if self.scenario().get("empty_logs") else ["pod log", "Bearer opaque-fixture"]})
        if self.scenario().get("log_error"):
            raise RuntimeError("pod log unavailable")
        return result

    def get_job_events_with_options(self, job_id, request, headers, runtime):
        return self.reply("get_job_events", [job_id, request.fields], headers, runtime,
                          {"Events": self.scenario().get("job_events", [])})

    def get_pod_events_with_options(self, job_id, pod_id, request, headers, runtime):
        return self.reply("get_pod_events", [job_id, pod_id, request.fields], headers, runtime,
                          {"Events": self.scenario().get("pod_events", [])})

    def list_job_sanity_check_results_with_options(self, job_id, headers, runtime):
        return self.reply("list_job_sanity_check_results", job_id, headers, runtime, {"Results": []})

    def stop_job_with_options(self, job_id, headers, runtime):
        return self.reply("stop_job", job_id, headers, runtime, {})
'''

FAKE_SSH = '''#!{python}
import os
import shlex
import sys

command = shlex.split(sys.argv[-1])
if "MOCK_REMOTE_PROFILES_FILE" in os.environ:
    os.environ["PAI_PROFILES_FILE"] = os.environ["MOCK_REMOTE_PROFILES_FILE"]
os.execv(command[0], command)
'''


def hangzhou_nodes():
    requests = [0] * 3 + [6, 10, 13.5] + [16] * 37
    return [{"GPU": "16", "RequestGPU": str(used), "NodeStatus": "Ready", "AncestorQuotaWorkloadNum": 1}
            for used in requests] + [{"GPU": "16", "RequestGPU": "0", "NodeStatus": "NotReady"}]


class AdapterTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.base = Path(temporary.name).resolve()
        self.root = self.base / "work"
        self.root.mkdir()
        self.config = {
            "endpoint": "pai-dlc.example.invalid", "workspace_id": "workspace",
            "resource_id": "resource", "image": "training:fixture", "dry_run": True,
        }
        self.environ = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", PAI_PROFILES_FILE="")

    def request(self, action, **fields):
        return {"protocol_version": "1", "action": action, "work_root": str(self.root),
                "host_id": "test-dlc", "config": self.config.copy(), **fields}

    def invoke(self, action, **fields):
        return self.invoke_request(action, self.request(action, **fields))

    def invoke_request(self, action, request):
        result = subprocess.run([sys.executable, "-B", pai_dlc_adapter.__file__, action],
                                input=json.dumps(request).encode(), capture_output=True,
                                env=self.environ, check=False, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        self.assertEqual(len(result.stdout.splitlines()), 1, result.stdout)
        return json.loads(result.stdout)

    def enable_sdk(self, *, legacy=False, gateway=False, **scenario):
        sdk_dir = self.base / "sdk"
        packages = {
            "alibabacloud_credentials": {
                "models": 'from mock_sdk import Model as Config\n',
                "client": 'class Client:\n    def __init__(self, config):\n        self.config = config\n',
            },
            "alibabacloud_pai_dlc20201203": {
                "models": ('from mock_sdk import Model, UpdateJobRequest\nListJobsRequest = CreateJobRequest = '
                           'GetJobRequest = GetPodLogsRequest = GetJobEventsRequest = GetPodEventsRequest = Model\n'),
                "client": 'from mock_sdk import Client\n',
            },
        }
        if legacy:
            packages["alibabacloud_tea_openapi"] = {"models": "from mock_sdk import Model as Config\n"}
            packages["alibabacloud_tea_util"] = {"models": "from mock_sdk import RuntimeOptions\n"}
        else:
            packages["alibabacloud_pai_dlc20201203"]["client"] += (
                "from mock_sdk import RuntimeOptions, Model, SimpleNamespace\n"
                "open_api_util_models = SimpleNamespace(Config=Model)\n"
            )
        for package, modules in packages.items():
            directory = sdk_dir / package
            directory.mkdir(parents=True)
            (directory / "__init__.py").touch()
            for module, source in modules.items():
                (directory / (module + ".py")).write_text(source)
        (sdk_dir / "mock_sdk.py").write_text(MOCK_SDK)
        self.call_file = self.base / "calls"
        self.call_file.touch()
        self.scenario_file = self.base / "scenario"
        self.scenario_file.write_text(json.dumps(scenario))
        self.environ.update(ALIBABA_CLOUD_CREDENTIALS_URI="https://credentials.example.invalid/provider",
                            MOCK_CALLS=str(self.call_file), MOCK_SCENARIO=str(self.scenario_file))
        sdk_paths_key = "gateway_sdk_paths" if gateway else "sdk_paths"
        self.config.update(dry_run=False, **{sdk_paths_key: [str(sdk_dir)]})

    def calls(self):
        return [json.loads(line) for line in self.call_file.read_text().splitlines()]

    def enable_gateway(self):
        fake_ssh = self.base / "ssh"
        fake_ssh.write_text(FAKE_SSH.format(python=sys.executable))
        fake_ssh.chmod(0o755)
        self.environ["PATH"] = str(self.base) + os.pathsep + os.environ["PATH"]
        self.config.update(gateway_ssh_target="operator@fixture.invalid", gateway_ssh_port=2222,
                           gateway_python=sys.executable)

    def submission(self, **fields):
        return dict(run_id="run", task_id="task", attempt_dir="attempt", out_dir="output",
                    rendered_cmd="printf 'training complete\\n'", **fields)

    def test_cli_bad_framing_and_protocol_error(self):
        for argv, payload in [([], b"{}"), (["preflight"], b"[]"), (["preflight"], b"\xff")]:
            with self.subTest(argv=argv, payload=payload):
                result = subprocess.run([sys.executable, pai_dlc_adapter.__file__, *argv], input=payload,
                                        capture_output=True, env=self.environ, timeout=15)
                self.assertEqual(result.returncode, 2)
                self.assertEqual(result.stdout, b"")
        result = self.invoke("preflight", protocol_version="2")
        self.assertFalse(result["ok"])
        self.assertIn("protocol_version", result["error"])
        request = {**self.request("preflight"), "action": "probe"}
        self.assertFalse(self.invoke_request("preflight", request)["ok"])

    def test_all_status_mappings(self):
        cases = [
            ("Queuing Creating Initializing Dequeuing Pending", ("queued", True, None)),
            ("Running Stopping", ("running", True, None)),
            ("Succeeded", ("succeeded", False, 0)),
            ("Failed EnvFailed", ("failed", False, 1)),
            ("Stopped Terminated Deleted", ("cancelled", False, 143)),
        ]
        for names, expected in cases:
            for name in names.split():
                with self.subTest(name=name):
                    self.assertEqual(map_dlc_status(name), expected)
        with self.assertWarnsRegex(RuntimeWarning, "Unknown DLC status"):
            self.assertIsNone(map_dlc_status("BeingRescheduled"))

    def test_redaction(self):
        values = ["secret fixture", "opaque-sts", "opaque-bearer", "opaque-basic",
                  "LTAIfixture123", "sk-fixture", "ghp_fixture", "AKIA0123456789ABCDEF",
                  "github_pat_fixture", "opaque-session", "opaque-signature", "opaque-cloud",
                  "opaque-aws"]
        log = (f'AccessKeySecret="{values[0]}" SecurityToken={values[1]} '
               f'Authorization: Bearer {values[2]}\nAuthorization: Basic {values[3]}\n'
               + " ".join(values[4:9])
               + f'\nx-acs-security-token: {values[9]}\nAuthorization: ACS3-HMAC-SHA256 {values[10]}'
               + f'\nALIBABA_CLOUD_ACCESS_KEY_SECRET={values[11]}\nAWS_SECRET_ACCESS_KEY={values[12]}')
        redacted = redact_secrets(log)
        for value in values:
            self.assertNotIn(value, redacted)
        self.assertGreaterEqual(redacted.count("[REDACTED]"), len(values))

    def test_auth_chain_order_and_profile_spellings(self):
        profile = self.base / "profile"
        sts = self.base / "sts"
        sts.write_text(json.dumps({"AccessKeyId": "fixture-id", "AccessKeySecret": "fixture-secret",
                                   "SecurityToken": "fixture-sts"}))
        for name in ("credentials_uri", "credentialsURI", "credentials_uri_path"):
            profile.write_text(json.dumps({
                "current": "active", "profiles": [{"name": "other", name: "ignored"},
                                                 {"name": "active", name: "profile-uri"}],
            }))
            self.assertEqual(credential_spec({}, profile, sts)["credentials_uri"], "profile-uri")
            self.assertEqual(credential_spec({"ALIBABA_CLOUD_CREDENTIALS_URI": "env-uri"},
                                                     profile, sts)["credentials_uri"], "env-uri")
        profile.write_text(json.dumps({"profiles": {"default": {"access_key_id": "fixture-id",
                                                                 "access_key_secret": "fixture-secret",
                                                                 "sts_token": "profile-sts"}}}))
        self.assertEqual(credential_spec({}, profile, sts)["security_token"], "profile-sts")
        profile.unlink()
        self.assertEqual(credential_spec({}, profile, sts)["security_token"], "fixture-sts")

    def test_preflight_dry_run_and_invalid_config(self):
        self.assertEqual(self.invoke("preflight"), {"ok": True, "error": None, "dry_run": True})
        result = self.invoke("preflight", rendered_cmd="exit 7")
        self.assertFalse(result["ok"])
        self.assertIn("exited with 7", result["error"])
        self.assertFalse(self.invoke("preflight", work_root="relative")["ok"])
        result = self.invoke("preflight", config={**self.config, "image": ""})
        self.assertIn("image", result["error"])
        self.config["python_bin"] = str(self.base / "missing-executable")
        self.assertFalse(self.invoke("preflight")["ok"])

    def test_live_preflight_checks_mount_and_lists_one_job(self):
        self.enable_sdk(legacy=True)
        mount = self.root / "checked"
        mount.mkdir()
        self.config["check_mounts"] = [str(mount)]
        result = self.invoke("preflight", rendered_cmd='test -z "$UNSET_FIXTURE"; test "$READY" = yes',
                             setup_cmd='export READY=yes')
        self.assertTrue(result["ok"], result)
        self.assertGreaterEqual(result["disk_free_gb"], 0)
        self.assertEqual([(item[0], item[1]["page_size"], item[2]) for item in self.calls()],
                         [("list_jobs", 1, [False, 1])])
        result = self.invoke("preflight", rendered_cmd="printf 'Bearer opaque-fixture'; exit 7")
        self.assertFalse(result["ok"])
        self.assertIn("exited with 7", result["error"])
        self.assertNotIn("opaque-fixture", result["error"])

    def test_mount_disconnection_and_stale_handle(self):
        for code in (errno.ENOTCONN, errno.ESTALE):
            with self.subTest(code=code), patch.object(os, "statvfs",
                                                       side_effect=OSError(code, "fixture error")):
                result = probe(self.request("probe"), lambda: self.fail("SDK call"))
                self.assertFalse(result["ok"])
                self.assertIn(errno.errorcode[code], result["mount_error"])
                self.assertIsNone(result["disk_free_gb"])
                request = self.request("preflight", config={**self.config, "dry_run": False})
                result = preflight(request, lambda: self.fail("SDK call"))
                self.assertIn(errno.errorcode[code], result["mount_error"])

    def test_adapter_discovers_gateway_from_workspace_and_rewrites_endpoints(self):
        from pai_lib import adapter

        workspace = self.base / "workspace"
        workspace.mkdir()
        agents = workspace / "AGENTS.md"
        agents.write_text("Hangzhou: ssh root@generic.invalid\n"
                          "Hangzhou-Serving: ssh operator@excluded.invalid -p 2222\n"
                          "Hangzhou-Secondary: ssh operator@gateway.invalid -p 2222\n")
        (workspace / "aliyun-pai.local.json").write_text(json.dumps({"profiles": {
            "task-pool": {
                "extends": "hz",
                "agents_md_label": ["Hangzhou-Serving", "Hangzhou-Secondary", "Hangzhou"],
                "off_limits_labels": ["Hangzhou-Serving"],
            },
        }}))
        cfg = {"profile": "task-pool", "gateway_ssh_target": "AUTO"}
        with patch.object(adapter, "run_sdk_subprocess", side_effect=lambda request: request["config"]):
            with patch.dict(os.environ):
                os.environ.pop("PAI_PROFILES_FILE", None)
                os.environ.pop("PAI_AGENTS_MD", None)
                effective = adapter.dispatch(self.request("probe", config=cfg, workspace_dir=str(workspace)), "probe")
                self.assertEqual(effective["gateway_ssh_target"], "operator@gateway.invalid")
                self.assertEqual(effective["gateway_ssh_port"], 2222)
                self.assertEqual([entry["gateway_ssh_target"] for entry in effective["gateway_candidates"]],
                                 ["operator@gateway.invalid", "root@generic.invalid"])
                self.assertEqual(effective["endpoint"], "pai-dlc-vpc.cn-hangzhou.aliyuncs.com")
                self.assertEqual(effective["paistudio_endpoint"], "pai-vpc.cn-hangzhou.aliyuncs.com")
                self.assertEqual(effective["dsw_endpoint"], "pai-dsw-vpc.cn-hangzhou.aliyuncs.com")
                effective = adapter.dispatch(self.request("probe", config={
                    "profile": "task-pool", "workspace_dir": str(workspace),
                    "gateway_ssh_port": 2201, "use_vpc_endpoints": False,
                }), "probe")
                self.assertEqual(effective["gateway_ssh_port"], 2201)
                self.assertEqual(effective["gateway_ssh_target"], "operator@gateway.invalid")
                self.assertEqual(effective["endpoint"], "pai-dlc.cn-hangzhou.aliyuncs.com")
                effective = adapter.dispatch(self.request("probe", config={
                    "profile": "task-pool", "workspace_dir": str(workspace), "disable_agents_md_gateway": True,
                }), "probe")
                self.assertIsNone(effective.get("gateway_ssh_target"))
                effective = adapter.dispatch(self.request("probe", config={
                    **cfg, "gateway_ssh_target": "pinned.invalid", "workspace_dir": str(workspace),
                    "gateway_candidates": [{"gateway_ssh_target": "stale.invalid"}],
                }), "probe")
                self.assertEqual(effective["gateway_ssh_target"], "pinned.invalid")
                self.assertNotIn("gateway_candidates", effective)

    def test_adapter_missing_auto_gateway_errors_or_falls_back_locally(self):
        missing = str(self.base / "missing.md")
        config = {**self.config, "profile": "hz", "agents_file": missing}
        result = self.invoke("probe", config={**config, "gateway_ssh_target": "auto", "dry_run": False})
        self.assertFalse(result["ok"])
        self.assertIn("gateway_ssh_target='auto' could not be resolved from AGENTS.md", result["error"])
        self.assertTrue(self.invoke("probe", config={**config, "gateway_ssh_target": "auto"})["ok"])
        self.enable_sdk()
        self.assertTrue(self.invoke("probe", config={**self.config, "profile": "hz", "agents_file": missing})["ok"])

    def test_lookup_matches_tags_without_an_intent_and_reports_job_state(self):
        self.enable_sdk(jobs=[
            {"JobId": "other", "Status": "Failed", "Tags": {"SubmissionKey": "different", "RunId": "run"}},
            {"JobId": "target", "Status": "Running", "ReasonMessage": "training",
             "Settings": {"Tags": [{"Key": "submission_key", "Value": "submit-key"},
                                   {"Key": "RunId", "Value": "run"}]}},
        ])
        for attempt in ({}, {"attempt_dir": "no-intent"}):
            result = self.invoke("lookup", submission_key="submit-key", run_id="run", **attempt)
            self.assertEqual(result, {"ok": True, "error": None, "found": True, "external_job_id": "target",
                                      "job_state": "running", "state_reason": "training", "raw_status": "Running"})
        self.assertFalse((self.root / "no-intent").exists())
        result = self.invoke("lookup", submission_key="unmatched")
        self.assertEqual(result, {"ok": True, "error": None, "found": False, "external_job_id": None,
                                  "job_state": None, "state_reason": None, "raw_status": None})
        self.assertEqual([action for action, _, _ in self.calls()], ["list_jobs"] * 3)

    def test_lookup_identity_tags_on_submit_and_existing_intent(self):
        self.enable_sdk(job_details={"dlc-new": {"Status": "Failed", "ReasonCode": "WorkerFailed"}})
        result = self.invoke("submit", run_id="run", task_id="task", attempt_id="attempt",
                             submission_key="key", out_dir="output", attempt_dir="attempt", rendered_cmd="true")
        self.assertTrue(result["ok"], result)
        payload = next(fields for name, fields, _ in self.calls() if name == "create_job")
        self.assertEqual(payload["Settings"]["Tags"],
                         {"RunId": "run", "TaskId": "task", "AttemptId": "attempt", "SubmissionKey": "key"})
        result = self.invoke("lookup", attempt_dir="attempt", submission_key="key")
        self.assertTrue(result["found"], result)
        self.assertEqual((result["external_job_id"], result["job_state"], result["state_reason"]),
                         ("dlc-new", "failed", "WorkerFailed"))

    def test_triage_live_and_dry_run_via_adapter(self):
        self.enable_sdk()
        result = self.invoke("triage", external_job_id="dlc-existing", max_events=3, max_lines=7, container="worker")
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["job_id"], "dlc-existing")
        self.assertEqual(result["triage"]["pods"][0]["PodId"], "pod-1")
        self.assertIn("pod log", result["triage"]["logs"][0]["text"])
        for event_action in ("get_job_events", "get_pod_events"):
            event_fields = next(fields[-1] for action, fields, _ in self.calls() if action == event_action)
            self.assertEqual(event_fields["max_events_num"], 3)
        logs = next(fields for action, fields, _ in self.calls() if action == "get_pod_logs")
        self.assertEqual(logs[2], {"pod_uid": "uid-1", "max_lines": 7, "containers": "worker"})
        before = self.calls()
        for job_id, cfg in (("dryrun-run-task", self.config), ("server-dryrun-run-task", self.config),
                            ("dlc-existing", {**self.config, "dry_run": True})):
            result = self.invoke("triage", job_id=job_id, config=cfg)
            self.assertEqual(result["triage"], {"job_id": job_id, "dry_run": True, "pods": [], "events": []})
        self.assertEqual(self.calls(), before)

    def test_task_overrides_beat_profile_and_explicit_host_configuration(self):
        host = {**self.config, "profile": "hangzhou-ppu", "agents_file": str(self.base / "missing"),
                "envs": {"HOST": "kept", "BOTH": "host"}}
        fields = {"run_id": "run", "task_id": "task", "out_dir": "output", "attempt_dir": "attempt",
                  "rendered_cmd": "true"}

        def preview(config, **task):
            result = self.invoke("submit", config=config, **fields, **task)
            self.assertTrue(result["ok"], result)
            payload = result["request_preview"]
            spec = payload["JobSpecs"][0]
            return payload, (spec["PodCount"], int(spec["ResourceConfig"]["GPU"]),
                             payload["JobMaxRunningTimeMinutes"], payload["Priority"])

        task = {"nodes": 4, "gpus": 8, "timeout_s": 7200, "priority": 4}
        all_explicit = list(task)
        self.assertEqual(preview(host, **task, explicit_fields=all_explicit)[1], (4, 8, 120, 4))
        self.assertEqual(preview(host, **task)[1], (4, 8, 120, 4))
        pinned = {**host, "pod_count": 2, "pod_gpu": 12, "job_max_running_time_minutes": 25, "priority": 3}
        self.assertEqual(preview(pinned, **task)[1], (2, 12, 25, 3))
        self.assertEqual(preview(pinned, **task, explicit_fields=all_explicit)[1], (4, 8, 120, 4))
        payload, values = preview(pinned, **task, explicit_fields=all_explicit, backend_overrides={
            "pod_count": 5, "pod_gpu": 4, "job_max_running_time_minutes": 15,
            "priority": 9, "envs": {"TASK": "added", "BOTH": "task"},
        })
        self.assertEqual(values, (5, 4, 15, 9))
        self.assertEqual(payload["Envs"], {"HOST": "kept", "TASK": "added", "BOTH": "task"})
        self.assertEqual(preview(host, nodes=1, gpus=0, timeout_s=61, priority=100,
                                 explicit_fields=["priority"])[1], (1, 16, 2, 6))
        for task in ({"nodes": True}, {"gpus": -1}, {"timeout_s": 0}, {"priority": "4"},
                     {"explicit_fields": ["nodes", 4]}, {"backend_overrides": []},
                     {"backend_overrides": {"priority": 10}}, {"backend_overrides": {"envs": {"TASK": False}}},
                     {"backend_overrides": {"pod_count": 0}}):
            with self.subTest(task=task):
                self.assertFalse(self.invoke("submit", config=host, **fields, **task)["ok"])

    def test_from_job_live_and_offline_apply_the_same_explicit_overrides(self):
        cfg = {**self.config, "profile": "hz", "from_job": "dlc-source",
               "agents_file": str(self.base / "missing"), "envs": {"HOST": "kept"},
               "with_all_mounts": True, "extra_ro_mounts": [{"DataSourceId": "extra", "MountPath": "/extra"}]}
        task = {"run_id": "run", "task_id": "task", "out_dir": "output", "attempt_dir": "attempt",
                "rendered_cmd": "echo task", "nodes": 4, "gpus": 8, "timeout_s": 7200,
                "backend_overrides": {"pod_gpu": 6, "envs": {"TASK": "kept"}}}
        offline = self.invoke("submit", config=cfg, **task)
        self.assertTrue(offline["ok"], offline)
        self.assertEqual(offline["request_preview"]["Settings"]["Tags"]["CloneFromJobID"], "dlc-source")
        self.enable_sdk(job={"DisplayName": "source-name", "Envs": {"CLONED": "kept"}, "JobMaxRunningTimeMinutes": 240,
                             "Settings": {"Tags": {"SubmissionKey": "source-key", "Keep": "tag"}},
                             "DataSources": [{"DataSourceId": "source", "MountPath": "/source"}],
                             "JobSpecs": [{"Type": "Worker", "Image": "source-image", "PodCount": 2,
                                           "ResourceConfig": {"GPU": "2", "SharedMemory": "42Gi"}}]})
        live = self.invoke("submit", config={**cfg, **self.config, "server_dry_run": True}, **task)
        self.assertTrue(live["ok"], live)
        payload = live["request_preview"]
        self.assertEqual(payload["JobSpecs"][0]["PodCount"], 4)
        self.assertEqual(payload["JobSpecs"][0]["Image"], cfg["image"])
        self.assertEqual(payload["JobSpecs"][0]["ResourceConfig"]["GPU"], "6")
        self.assertEqual(payload["JobSpecs"][0]["ResourceConfig"]["SharedMemory"], "42Gi")
        self.assertEqual(payload["JobMaxRunningTimeMinutes"], 120)
        self.assertEqual(payload["Envs"], {"HOST": "kept", "CLONED": "kept", "TASK": "kept"})
        self.assertEqual(payload["DataSources"], [{"DataSourceId": "source", "MountPath": "/source"},
                                                  {"DataSourceId": "extra", "MountPath": "/extra"}])
        self.assertEqual(payload["Settings"]["Tags"],
                         {"CloneFromJobID": "dlc-source", "Keep": "tag", "RunId": "run", "TaskId": "task"})
        self.assertTrue(payload["DisplayName"].startswith("co-dlc-run-task-"))
        self.assertIn("echo task", payload["UserCommand"])
        self.assertEqual([action for action, _, _ in self.calls()], ["get_job", "create_job"])

    def test_offline_submit_can_use_an_injected_template_sdk(self):
        template = Mock(secrets=["opaque-fixture-secret"])
        template.get.return_value = {"UserCommand": "echo opaque-fixture-secret",
                                     "Settings": {"EnableRDMA": True}}
        cfg = {**self.config, "from_job": "dlc-source"}
        request = self.request("submit", config=cfg, run_id="run", task_id="task",
                               out_dir="output", attempt_dir="attempt")
        unused_factory = Mock(side_effect=AssertionError("offline submit loaded SDK"))
        result = submit(request, unused_factory, template_sdk=template)
        self.assertEqual(result["request_preview"]["Settings"]["Tags"]["CloneFromJobID"], "dlc-source")
        self.assertIn("[REDACTED]", result["request_preview"]["UserCommand"])
        self.assertNotIn("opaque-fixture-secret", result["request_preview"]["UserCommand"])
        unused_factory.assert_not_called()
        template.get.assert_called_once_with("dlc-source", need_detail=True)

    def test_probe_managed_job_union_and_cluster_capacity(self):
        self.enable_sdk(job_details={"local": {"Status": "Running"},
                                     "foreign": {"Status": "Queuing"}, "finished": {"Status": "Succeeded"}})
        gpu_ids = [4, 8, 9]
        local = {"task_id": "task", "external_job_id": "local", "gpu_ids": [4]}
        config = {**self.config, "max_concurrent_jobs": 9, "pod_gpu": 16, "max_queued_jobs": 1}
        result = self.invoke("probe", config=config, gpu_ids=gpu_ids, active_attempts=[local],
                             max_concurrent_jobs=2, all_managed_job_ids=["local", "foreign", "foreign", "finished"])
        self.assertTrue(result["ok"], result)
        clear_queue = {"queue_head_blocked": False, "queue_head_job_id": None, "queue_head_pods": None,
                       "queue_head_priority": None, "queue_head_created_at": None, "queue_warning": None,
                       "external_queued_jobs": 0, "external_queued_pods": 0}
        self.assertEqual(result["cluster_capacity"], {
            "free_pods": None, "max_pods_per_job": 1, "pod_gpu": 16, "capacity_source": "max_concurrent_jobs",
            "total_gpus": None, "free_gpus": None, "total_pods": None,
            "node_gpu_histogram": {}, "active_managed_jobs": 2, "queued_managed_jobs": 1,
            "physical_free_pods": None, "effective_free_pods": None, "queue_headroom_jobs": None, **clear_queue,
        })
        self.assertEqual([gpu["external_busy"] for gpu in result["gpus"]], [False, True, True])
        self.assertTrue(all(gpu["utilization_pct"] is None for gpu in result["gpus"]))
        self.assertEqual([fields for name, fields, _ in self.calls() if name == "get_job"],
                         ["local", "foreign", "finished"])

        sdk = Mock()
        sdk.jobs.return_value = []
        studio = Mock()
        studio.list_nodes.return_value = hangzhou_nodes()
        request = self.request("probe", config=config, max_concurrent_jobs=2)
        result = probe(request, lambda: sdk, studio)
        self.assertEqual(result["cluster_capacity"], {
            "free_pods": 3, "max_pods_per_job": 3, "pod_gpu": 16, "capacity_source": "nodes",
            "total_gpus": 688, "free_gpus": 66, "total_pods": 43,
            "node_gpu_histogram": {"16": 3, "10": 1, "6": 1, "2": 1, "0": 37},
            "active_managed_jobs": 0, "queued_managed_jobs": 0,
            "physical_free_pods": 3, "effective_free_pods": 3, "queue_headroom_jobs": 1, **clear_queue,
        })
        self.assertEqual(len(result["gpus"]), request["max_concurrent_jobs"])
        self.assertEqual([gpu["external_busy"] for gpu in result["gpus"]], [False, False])

        studio.list_nodes.return_value = []
        studio.list_quotas.return_value = [{"QuotaDetails": {
            "NodeStatistics": {"EmptyNodeNum": 2}, "ActualMinQuota": {"GPU": "688.75"},
            "AllocatedQuota": {"GPU": "622.25"},
        }}]
        result = probe(request, lambda: sdk, studio)
        self.assertEqual(result["cluster_capacity"], {
            "free_pods": 2, "max_pods_per_job": 2, "pod_gpu": 16, "capacity_source": "quotas",
            "total_gpus": 688, "free_gpus": 66, "total_pods": 43,
            "node_gpu_histogram": {}, "active_managed_jobs": 0, "queued_managed_jobs": 0,
            "physical_free_pods": 2, "effective_free_pods": 2, "queue_headroom_jobs": 1, **clear_queue,
        })

        studio.list_quotas.return_value[0]["QuotaDetails"]["ActualMinQuota"]["GPU"] = "nan"
        capacity = probe(request, lambda: sdk, studio)["cluster_capacity"]
        self.assertEqual(capacity["capacity_source"], "quotas")
        self.assertEqual(capacity["free_pods"], 2)
        for key in ("total_gpus", "free_gpus", "total_pods"):
            self.assertIsNone(capacity[key])

        request["config"]["quota_total_pods"] = 5
        sdk.jobs.return_value = [{"JobId": "occupied", "PodCount": 2}]
        self.assertEqual(probe(request, lambda: sdk)["cluster_capacity"], {
            "free_pods": 3, "max_pods_per_job": 3, "pod_gpu": 16, "capacity_source": "quota_total_pods",
            "total_gpus": 80, "free_gpus": 48, "total_pods": 5,
            "node_gpu_histogram": {}, "active_managed_jobs": 0, "queued_managed_jobs": 0,
            "physical_free_pods": 3, "effective_free_pods": 3, "queue_headroom_jobs": 1, **clear_queue,
        })
        sdk.jobs.return_value = [{"JobId": "occupied"}]
        capacity = probe(request, lambda: sdk)["cluster_capacity"]
        self.assertEqual(capacity["capacity_source"], "quota_total_pods")
        self.assertEqual(capacity["total_gpus"], 80)
        self.assertEqual(capacity["total_pods"], 5)
        self.assertIsNone(capacity["free_gpus"])

    def test_probe_falls_back_to_failed_rank_and_rank_zero_logs_when_sdk_logs_are_empty(self):
        self.enable_sdk(empty_logs=True, job={"Status": "Failed", "PodCount": 3})
        attempt = self.root / "attempt"
        attempt.mkdir()
        (attempt / "run.rank-0.log").write_text("rank zero fallback")
        (attempt / "run.rank-1.log").write_text("unrelated rank")
        (attempt / "run.rank-2.log").write_text("failed worker fallback")
        (attempt / "done.rank-2.json").write_text('{"exit_code":2}')
        item = {"task_id": "task", "external_job_id": "dlc-existing", "attempt_dir": "attempt"}
        result = self.invoke("probe", active_attempts=[item])
        self.assertIn("failed worker fallback", result["attempts"]["task"]["log_tail"])
        (attempt / "run.rank-2.log").write_text("")
        result = self.invoke("probe", active_attempts=[item])
        self.assertIn("rank zero fallback", result["attempts"]["task"]["log_tail"])

    def test_probe_keeps_sdk_log_tail_with_rank_zero_file_metadata(self):
        sdk = Mock(secrets=())
        sdk.get.return_value = {"Status": "Running", "PodCount": 2, "Pods": [{"PodId": "master-0"}]}
        sdk.logs.return_value = "SDK log"
        attempt = self.root / "attempt"
        attempt.mkdir()
        (attempt / "run.rank-0.log").write_text("local log")
        observation, warning = probe_attempt(
            self.root, {"job_id": "job", "attempt_dir": "attempt"}, sdk, False)
        self.assertIsNone(warning)
        self.assertEqual(observation["log_tail"], "SDK log")
        self.assertEqual(observation["log_size"], len("local log"))

    def test_probe_combines_fresh_telemetry_and_bounded_file_progress(self):
        sdk = Mock(secrets=())
        started = "2026-12-05T04:01:29Z"
        now = datetime(2026, 12, 5, 4, 2, tzinfo=timezone.utc).timestamp()
        sdk.get.return_value = {"Status": "Running", "GmtRunningTime": started}
        attempt = self.root / "attempt"
        output = self.root / "output"
        nested = output / "checkpoints"
        for path in (attempt, output, nested):
            path.mkdir()
        metrics = output / "metrics.jsonl"
        metrics.write_bytes(b"12345")
        os.utime(metrics, (now, now + 0.1256))
        for n in range(66):
            path = nested / str(n)
            path.write_bytes(b"abc")
            os.utime(path, (now, now))
        (output / "outside").symlink_to(self.base)
        external_metrics = self.base / "external_metrics.jsonl"
        external_metrics.write_bytes(b"99")
        os.utime(external_metrics, (now, now))
        telemetry = attempt / "telemetry.json"
        item = {"job_id": "job", "out_dir": str(output), "attempt_dir": "attempt",
                "progress_paths": ["metrics.jsonl", str(nested), str(external_metrics), "missing", "outside"]}
        sample = {"ts": now - 300, "gpu_utilization_pct": 58.5, "gpu_memory_used_mb": 65536,
                  "storage_write_bytes": 4096}
        file_bytes = 5 + 64 * 3 + 2
        for contents, fresh in (
            (json.dumps(sample), True),
            (json.dumps({**sample, "ts": now - 301}), False),
            (json.dumps({**sample, "ts": float("inf")}), False),
            (json.dumps({**sample, "ts": str(now)}), False),
            ("{broken", False),
            (None, False),
        ):
            with self.subTest(contents=contents):
                if contents is None:
                    telemetry.unlink()
                else:
                    telemetry.write_text(contents)
                obs, _ = probe_attempt(self.root, item, sdk, False, now=now)
                self.assertEqual(obs["running_started_at"], now - 31)
                self.assertEqual(obs["progress_mtime"], round(now + 0.1256, 3))
                self.assertEqual(obs["progress_bytes"], file_bytes + (4096 if fresh else 0))
                self.assertEqual(obs.get("telemetry_at"), sample["ts"] if fresh else None)
                self.assertEqual(obs.get("gpu_utilization_pct"), 58.5 if fresh else None)
                self.assertEqual(obs.get("gpu_memory_used_mb"), 65536 if fresh else None)

        telemetry.write_text(json.dumps({**sample, "ts": now - 301, "gpu_memory_used_mb": -1,
                                        "gpu_utilization_pct": float("nan")}))
        sdk.get.return_value["Status"] = "Queuing"
        obs, _ = probe_attempt(self.root, {"job_id": "job", "attempt_dir": "attempt", "out_dir": str(attempt)},
                               sdk, False, now=now, telemetry_max_age_s=302)
        self.assertEqual(obs["telemetry_at"], now - 301)
        self.assertEqual(obs["progress_bytes"], 4096)
        for field in ("running_started_at", "progress_mtime", "gpu_utilization_pct", "gpu_memory_used_mb"):
            self.assertNotIn(field, obs)
        sdk.get.return_value.update(Status="Running", GmtRunningTime="invalid")
        obs, _ = probe_attempt(self.root, {"job_id": "legacy"}, sdk, False, now=now)
        self.assertNotIn("running_started_at", obs)
        self.assertNotIn("progress_bytes", obs)

    def test_submit_dry_run_and_probe_local_state(self):
        result = self.invoke("submit", **self.submission())
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["job_id"], "dryrun-run-task")
        self.assertTrue(result["dry_run"])
        self.assertEqual(result["request_preview"]["Accessibility"], "PUBLIC")
        attempt_dir = self.root / "attempt"
        self.assertFalse(attempt_dir.exists())
        attempt_dir.mkdir()
        (self.root / "output").mkdir()
        attempt = {"attempt_dir": "attempt", "out_dir": "output", "done_markers": ["done"], "attempt": 2,
                   "task_id": "task", "external_job_id": result["job_id"]}
        result = self.invoke("probe", active_attempts=[attempt], gpu_ids=[4, 8], marker_checks=[attempt], max_concurrent_jobs=2)
        self.assertEqual(result["attempts"], {"task": {"job_state": "running", "attempt": 2,
                                                      "done_markers_present": False, "log_tail": ""}})
        self.assertEqual(result["existing_done_tasks"], [])
        self.assertEqual(result["gpus"], [
            {"index": 4, "memory_total_mb": 0, "memory_used_mb": 0, "utilization_pct": None,
             "external_pids": [], "external_busy": False},
            {"index": 8, "memory_total_mb": 0, "memory_used_mb": 0, "utilization_pct": None,
             "external_pids": [], "external_busy": True},
        ])
        for gpu in result["gpus"]:
            for key in ("index", "memory_total_mb", "memory_used_mb"):
                self.assertIs(type(gpu[key]), int)
                self.assertGreaterEqual(gpu[key], 0)
            self.assertIs(type(gpu["external_busy"]), bool)
        (attempt_dir / "done.json").write_text('{"exit_code":0}')
        (self.root / "output/done").touch()
        result = self.invoke("probe", active_attempts=[attempt], marker_checks=[attempt], max_concurrent_jobs=2)
        self.assertEqual(result["attempts"]["task"]["job_state"], "succeeded")
        self.assertEqual(result["existing_done_tasks"], ["task"])
        self.assertEqual([gpu["index"] for gpu in result["gpus"]], [0, 1])

    def test_submit_gpu_count_fallback(self):
        for config, fields, expected in [
            ({}, {"gpus": 3}, "3"),
            ({"pod_gpu": None}, {"gpus": 3}, "3"),
            ({"pod_gpu": 0}, {"gpus": 3}, "0"),
            ({}, {}, "0"),
        ]:
            with self.subTest(config=config, fields=fields):
                result = self.invoke("submit", config={**self.config, **config}, **self.submission(**fields))
                self.assertTrue(result["ok"], result)
                resource = result["request_preview"]["JobSpecs"][0]["ResourceConfig"]
                self.assertEqual(resource["GPU"], expected)

    def test_ppu_wrapper_order_and_exit_code_capture(self):
        ppu = self.root / "setup 'ppu'.sh"
        ppu.write_text('test "$1" = cuda || return 9\ntest -z "$UNSET_FIXTURE" || return 10\n')
        request = self.request("submit", accelerator="ppu",
                               config={**self.config, "ppu_envsetup": str(ppu), "telemetry_interval_s": 0},
                               **self.submission(setup_cmd='test "$UMD_PLATFORM_TYPE" = 1',
                                                 task_env={"FIXTURE": "value ; ' literal"}))
        request["rendered_cmd"] = 'printf "%s\\n" "$FIXTURE"; exit 7'
        result = self.invoke_request("submit", request)
        self.assertTrue(result["ok"], result)
        argv = shlex.split(result["request_preview"]["UserCommand"])
        wrapper = argv[2]
        self.assertLess(wrapper.index("set +u"), wrapper.index("source"))
        self.assertLess(wrapper.index("source"), wrapper.index("HGGC_DRIVER_CANDIDATE"))
        self.assertLess(wrapper.index("HGGC_DRIVER_CANDIDATE"), wrapper.index("export FIXTURE"))
        completed = subprocess.run(argv, capture_output=True, env=self.environ, check=False, timeout=15)
        self.assertEqual(completed.returncode, 7)
        self.assertEqual((self.root / "attempt/run.log").read_text(), "value ; ' literal\n")
        self.assertEqual(json.loads((self.root / "attempt/done.json").read_text()), {"exit_code": 7})

    def test_wrapper_shell_errors_option(self):
        for allow, expected in ((False, 1), (True, 0)):
            with self.subTest(allow=allow):
                request = self.request("submit", **self.submission(setup_cmd="false",
                                                                    allow_shell_errors=allow))
                argv = shlex.split(wrapped_command(request, self.root / "output",
                                                           self.root / "attempt"))
                result = subprocess.run(argv, capture_output=True, check=False, timeout=15)
                self.assertEqual(result.returncode, expected)
                self.assertEqual(json.loads((self.root / "attempt/done.json").read_text())["exit_code"],
                                 expected)

    def test_sdk_submit_payload_and_idempotent_retry(self):
        self.enable_sdk()
        self.config.update(pod_count=1, pod_cpu=176, pod_gpu=16, pod_memory="1600Gi",
                           pod_shared_memory="1600Gi", driver="2.0.0", enable_rdma=True,
                           oversold_type="ForbiddenQuotaOverSold",
                           data_sources=[{"data_source_id": "mount", "mount_path": "/data"}],
                           user_vpc={"vpc_id": "vpc-fixture", "extended_cidrs": ["10.0.0.0/8"]})
        first = self.invoke("submit", **self.submission())
        second = self.invoke("submit", **self.submission())
        self.assertEqual(first, {"ok": True, "error": None, "job_id": "dlc-new"})
        self.assertEqual(first, second)
        calls = self.calls()
        self.assertEqual([call[0] for call in calls], ["list_jobs", "create_job", "get_job"])
        _, create, runtime = calls[1]
        self.assertEqual(create["Accessibility"], "PUBLIC")
        self.assertEqual(runtime, [False, 1])
        self.assertEqual(create["JobSpecs"][0]["ResourceConfig"],
                         {"CPU": "176", "GPU": "16", "Memory": "1600Gi", "SharedMemory": "1600Gi"})
        self.assertEqual(create["Settings"], {"Driver": "2.0.0", "EnableRDMA": True,
                                              "OversoldType": "ForbiddenQuotaOverSold",
                                              "Tags": {"RunId": "run", "TaskId": "task"}})
        self.assertEqual(create["DataSources"], [{"DataSourceId": "mount", "MountPath": "/data"}])
        self.assertEqual(create["UserVpc"]["ExtendedCIDRs"], ["10.0.0.0/8"])

    def test_duplicate_active_display_name_reuses_job(self):
        jobs = [{"DisplayName": "exact-but-different", "JobId": "dlc-other", "Status": "Running"},
                {"DisplayName": "exact", "JobId": "dlc-wrong", "Status": "Running", "ResourceId": "other"},
                {"DisplayName": "exact", "JobId": "dlc-existing", "Status": "Running"}]
        self.enable_sdk(jobs=jobs)
        result = self.invoke("submit", **self.submission(display_name="exact"))
        self.assertEqual(result["job_id"], "dlc-existing")
        self.assertEqual([call[0] for call in self.calls()], ["list_jobs"])

    def test_ambiguous_create_reconciles_existing_intent_without_second_create(self):
        self.enable_sdk(ambiguous=True)
        result = self.invoke("submit", **self.submission(display_name="known"))
        self.assertFalse(result["ok"])
        self.assertNotIn("opaque-fixture", result["error"])
        self.assertFalse(self.invoke("submit", **self.submission(display_name="known"))["ok"])
        calls = self.calls()
        self.assertEqual(sum(item[0] == "create_job" for item in calls), 1)
        self.scenario_file.write_text(json.dumps({"jobs": [
            {"DisplayName": "known", "JobId": "dlc-recovered", "Status": "Succeeded"},
        ]}))
        result = self.invoke("submit", **self.submission(display_name="known"))
        self.assertEqual(result["job_id"], "dlc-recovered")
        self.assertEqual(sum(item[0] == "create_job" for item in self.calls()), 1)

    def test_ambiguous_create_can_reconcile_in_same_call(self):
        self.enable_sdk(ambiguous=True, recover=True)
        result = self.invoke("submit", **self.submission())
        self.assertEqual(result["job_id"], "dlc-recovered")
        self.assertEqual([item[0] for item in self.calls()], ["list_jobs", "create_job", "list_jobs", "get_job"])

    def test_recovered_job_reports_accessibility_mismatch_in_same_call_and_on_retry(self):
        self.enable_sdk()
        for immediate in (True, False):
            with self.subTest(immediate=immediate):
                scenario = {"ambiguous": True, "recover": immediate, "job": {"Accessibility": "PRIVATE"}}
                self.scenario_file.write_text(json.dumps(scenario))
                submission = self.submission(display_name=f"recovery-{immediate}")
                submission["attempt_dir"] = f"recovery-{immediate}"
                result = self.invoke("submit", **submission)
                if not immediate:
                    self.assertFalse(result["ok"])
                    self.scenario_file.write_text(json.dumps({**scenario, "recover": True}))
                    result = self.invoke("submit", **submission)
                self.assertEqual(result["job_id"], "dlc-recovered")
                self.assertIn("DLC Accessibility is 'PRIVATE', expected 'PUBLIC'", result["warning"])
                self.assertEqual(self.calls()[-1][:2], ["get_job", "dlc-recovered"])

    def test_historical_jobs_are_excluded_after_create_error_and_on_retry(self):
        request = self.request("submit", config={**self.config, "dry_run": False},
                               **self.submission(display_name="known"))
        intent = self.root / "attempt" / INTENT
        old = {"DisplayName": "known", "JobId": "old", "Status": "Failed"}
        older = {"DisplayName": "known", "JobId": "earlier", "Status": "Succeeded"}
        new = {"DisplayName": "known", "JobId": "dlc-new", "Status": "Succeeded"}
        sdk = Mock()
        sdk.jobs.return_value = [old, older]
        sdk.get.return_value = {"Accessibility": "PUBLIC"}
        expected = {"display_name": "known", "job_id": None, "state": "creating",
                    "excluded_job_ids": ["earlier", "old"]}

        def timeout(payload):
            self.assertEqual(json.loads(intent.read_text()), expected)
            raise TimeoutError("response lost")

        sdk.create.side_effect = timeout
        with self.assertRaisesRegex(RuntimeError, "CreateJob outcome is unknown: response lost"):
            submit(request, lambda: sdk)
        self.assertEqual([entry[0] for entry in sdk.method_calls], ["jobs", "create", "jobs"])
        self.assertEqual(json.loads(intent.read_text()), expected)
        with self.assertRaisesRegex(ValueError, "unresolved"):
            submit(request, lambda: sdk)
        self.assertEqual(json.loads(intent.read_text()), expected)
        sdk.jobs.return_value = [old, new, older]
        self.assertEqual(submit(request, lambda: sdk)["job_id"], "dlc-new")
        self.assertEqual(json.loads(intent.read_text()), {"display_name": "known", "job_id": "dlc-new"})
        sdk.create.assert_called_once()
        self.assertEqual(sdk.jobs.call_args_list, [
            call(display_name="known", show_own=False, start_time="1970-01-01T00:00:00Z")
        ] * 4)

        # A terminal job created before the timeout can also resolve immediately.
        intent.unlink()
        sdk.reset_mock()
        sdk.jobs.side_effect = [[old, older], [old, older, {**new, "Status": "Failed"}]]
        self.assertEqual(submit(request, lambda: sdk)["job_id"], "dlc-new")
        self.assertEqual([entry[0] for entry in sdk.method_calls], ["jobs", "create", "jobs", "get"])

    def test_explicit_reconcile_excludes_historical_jobs(self):
        intent = self.root / INTENT
        existing = {"display_name": "known", "job_id": None, "state": "creating",
                    "excluded_job_ids": ["old"]}
        intent.write_text(json.dumps(existing))
        sdk = Mock()
        old = {"DisplayName": "known", "JobId": "old", "Status": "Failed"}
        sdk.jobs.return_value = [old]
        self.assertFalse(reconcile("known", intent, sdk)["found"])
        self.assertEqual(json.loads(intent.read_text()), existing)
        sdk.jobs.return_value = [old, {**old, "JobId": "dlc-new"}]
        self.assertEqual(reconcile("known", intent, sdk)["job_id"], "dlc-new")
        self.assertEqual(json.loads(intent.read_text()), {"display_name": "known", "job_id": "dlc-new"})

    def test_reconcile_preserves_confirmed_and_unscoped_intents(self):
        intent = self.root / INTENT
        sdk = Mock()
        sdk.jobs.return_value = [{"DisplayName": "known", "JobId": "old", "Status": "Failed"}]
        for fields, job_id in (({"job_id": "confirmed"}, "confirmed"),
                               ({"state": "preparing", "excluded_job_ids": []}, None),
                               ({}, None), ({"state": "creating"}, None)):
            with self.subTest(fields=fields):
                original = json.dumps({"display_name": "known", "job_id": None, **fields}) + "\n"
                intent.write_text(original)
                inode = intent.stat().st_ino
                result = reconcile("known", intent, sdk)
                self.assertEqual(result["job_id"], job_id)
                self.assertEqual(result["found"], job_id is not None)
                self.assertEqual(intent.read_text(), original)
                self.assertEqual(intent.stat().st_ino, inode)
        sdk.jobs.assert_not_called()

    def test_reconcile_while_submission_lock_is_held(self):
        intent = self.root / INTENT
        sdk = Mock()
        with _submission_lock(intent) as lock:
            self.assertEqual(lock, "acquired")
            for fields in (None, {"job_id": None, "state": "creating", "excluded_job_ids": []}):
                if fields is not None:
                    intent.write_text(json.dumps({"display_name": "known", **fields}))
                with self.assertRaisesRegex(ValueError, "Another submission is in progress"):
                    reconcile("known", intent, sdk)
            intent.write_text('{"display_name": "known", "job_id": "confirmed"}')
            result = reconcile("known", intent, sdk)
            self.assertTrue(result["found"])
            self.assertEqual(result["job_id"], "confirmed")
            with self.assertRaisesRegex(ValueError, "display_name does not match"):
                reconcile("different", intent, sdk)
        sdk.jobs.assert_not_called()

    def test_reconcile_validates_creating_exclusions_and_rejects_legacy_dry_run(self):
        intent = self.root / INTENT
        sdk = Mock()
        for fields, message in (({"state": "creating", "excluded_job_ids": [7]}, "excluded_job_ids"),
                                ({"job_id": "dryrun-legacy"}, "legacy dry-run intent")):
            with self.subTest(fields=fields):
                original = json.dumps({"display_name": "known", "job_id": None, **fields})
                intent.write_text(original)
                with self.assertRaisesRegex(ValueError, message):
                    reconcile("known", intent, sdk)
                self.assertEqual(intent.read_text(), original)
        sdk.jobs.assert_not_called()

    def test_pre_create_failures_leave_attempt_retryable(self):
        for stage in ("sdk_factory", "list_jobs", "resolve create method", "intent publication"):
            with self.subTest(stage=stage):
                request = self.request("submit", config={**self.config, "dry_run": False},
                                       **{**self.submission(), "attempt_dir": stage})
                intent = self.root / stage / INTENT
                sdk = Mock()
                sdk.jobs.return_value = []
                sdk.create.return_value = "dlc-new"
                sdk.get.return_value = {"Accessibility": "PUBLIC"}
                factory = Mock(return_value=sdk)
                failure = TimeoutError("transient failure")
                if stage == "sdk_factory":
                    factory.side_effect = [failure, sdk]
                elif stage == "list_jobs":
                    sdk.jobs.side_effect = [failure, []]
                elif stage == "resolve create method":
                    class UnavailableCreate:
                        jobs = sdk.jobs

                        @property
                        def create(self):
                            raise failure

                    factory.side_effect = [UnavailableCreate(), sdk]
                with patch("pai_lib.jobs.os.replace", wraps=os.replace) as replace:
                    if stage == "intent publication":
                        replace.side_effect = failure
                    with self.assertRaises(TimeoutError) as raised:
                        submit(request, factory)
                self.assertIs(raised.exception, failure)
                sdk.create.assert_not_called()
                self.assertFalse(intent.exists())
                lock = intent.with_name(".SUBMISSION_INTENT.lock")
                self.assertEqual(list(intent.parent.iterdir()), [lock])
                inode = lock.stat().st_ino
                self.assertEqual(submit(request, factory)["job_id"], "dlc-new")
                sdk.create.assert_called_once()
                self.assertEqual(lock.stat().st_ino, inode)

    def test_live_submission_recovers_only_safe_intents(self):
        for state, unsupported, should_create in (
            ("preparing", False, True), ("preparing", True, False),
            (None, False, False), ("creating", False, False),
            ("absent", True, True),
        ):
            with self.subTest(state=state, unsupported=unsupported):
                attempt = f"{state}-{unsupported}"
                request = self.request("submit", config={**self.config, "dry_run": False},
                                       **{**self.submission(display_name="known"), "attempt_dir": attempt})
                intent = self.root / attempt / INTENT
                existing = {"display_name": "known", "job_id": None}
                if state != "absent":
                    intent.parent.mkdir()
                    if state is not None:
                        existing["state"] = state
                    intent.write_text(json.dumps(existing))
                sdk = Mock()
                sdk.jobs.return_value = [{"DisplayName": "known", "JobId": "old", "Status": "Failed"}]
                sdk.create.return_value = "dlc-new"
                sdk.get.return_value = {"Accessibility": "PUBLIC"}
                with patch("pai_lib.jobs.fcntl.flock", wraps=fcntl.flock) as flock:
                    if unsupported:
                        flock.side_effect = OSError(errno.ENOTSUP, "flock unavailable")
                    if should_create:
                        self.assertEqual(submit(request, lambda: sdk)["job_id"], "dlc-new")
                        sdk.create.assert_called_once()
                    else:
                        with self.assertRaisesRegex(ValueError, "unresolved"):
                            submit(request, lambda: sdk)
                        sdk.jobs.assert_not_called()
                        sdk.create.assert_not_called()
                        self.assertEqual(json.loads(intent.read_text()), existing)
                    flock.assert_called_once()

    def test_submit_refuses_corrupt_creating_intent_exclusions(self):
        request = self.request("submit", config={**self.config, "dry_run": False},
                               **self.submission(display_name="known"))
        intent = self.root / "attempt" / INTENT
        intent.parent.mkdir()
        factory = Mock()
        for exclusions in (None, "old", [1], [{}]):
            with self.subTest(exclusions=exclusions):
                existing = {"display_name": "known", "job_id": None, "state": "creating",
                            "excluded_job_ids": exclusions}
                intent.write_text(json.dumps(existing))
                with self.assertRaisesRegex(ValueError, "unresolved. No CreateJob call was made"):
                    submit(request, factory)
                self.assertEqual(json.loads(intent.read_text()), existing)
        factory.assert_not_called()

    def test_lockless_concurrent_submit_does_not_query_historical_jobs_during_preparation(self):
        request = self.request("submit", config={**self.config, "dry_run": False},
                               **self.submission(display_name="known"))
        preparing, resume = Event(), Event()
        sdk = Mock()
        sdk.jobs.return_value = [{"DisplayName": "known", "JobId": "old", "Status": "Succeeded"}]
        sdk.create.return_value = "new"
        sdk.get.return_value = {"Accessibility": "PUBLIC"}

        def preparing_sdk():
            preparing.set()
            self.assertTrue(resume.wait(5))
            return sdk

        with patch("pai_lib.jobs.fcntl.flock", side_effect=OSError(errno.ENOTSUP, "flock unavailable")), \
                ThreadPoolExecutor(max_workers=1) as pool:
            first = pool.submit(submit, request, preparing_sdk)
            try:
                self.assertTrue(preparing.wait(5))
                with self.assertRaisesRegex(ValueError, "unresolved. No CreateJob call was made"):
                    submit(request, lambda: sdk)
                sdk.jobs.assert_not_called()
                sdk.create.assert_not_called()
            finally:
                resume.set()
            self.assertEqual(first.result(timeout=5)["job_id"], "new")
        sdk.create.assert_called_once()

    def test_ambiguous_active_matches_fail_before_create(self):
        request = self.request("submit", config={**self.config, "dry_run": False},
                               **self.submission(display_name="known"))
        sdk = Mock()
        sdk.jobs.return_value = [
            {"DisplayName": "known", "JobId": "first", "Status": "Running"},
            {"DisplayName": "known", "JobId": "second", "Status": "Creating"},
        ]
        with self.assertRaisesRegex(ValueError, "Multiple DLC jobs match display name known"):
            submit(request, lambda: sdk)
        sdk.jobs.assert_called_once()
        sdk.create.assert_not_called()
        self.assertFalse((self.root / "attempt" / INTENT).exists())

    def test_concurrent_submit_claims_intent_once(self):
        request = self.request("submit", config={**self.config, "dry_run": False},
                               **self.submission())
        entered = Event()
        release = Event()
        created = []

        class SDK:
            def jobs(self, **filters):
                return []

            def create(self, payload):
                created.append(payload["DisplayName"])
                entered.set()
                if not release.wait(5):
                    raise RuntimeError("Test did not release CreateJob")
                return "dlc-concurrent"

        with ThreadPoolExecutor(max_workers=1) as pool:
            first = pool.submit(submit, request, SDK)
            try:
                self.assertTrue(entered.wait(5))
                retry = run_safely(request, lambda: submit(request, SDK))
                self.assertFalse(retry["ok"])
                self.assertIn("unresolved", retry["error"])
            finally:
                release.set()
            self.assertEqual(first.result(timeout=5)["job_id"], "dlc-concurrent")
        self.assertEqual(submit(request, SDK)["job_id"], "dlc-concurrent")
        self.assertEqual(len(created), 1)

    def test_concurrent_submit_during_preparation_and_after_job_is_stored(self):
        request = self.request("submit", config={**self.config, "dry_run": False},
                               **self.submission(display_name="known"))
        preparing, finish_preparation = Event(), Event()
        verifying, finish_verification = Event(), Event()
        sdk = Mock()
        sdk.jobs.return_value = []
        sdk.create.return_value = "dlc-new"
        intent = self.root / "attempt" / INTENT

        def factory():
            preparing.set()
            if not finish_preparation.wait(5):
                raise RuntimeError("Test did not release SDK construction")
            return sdk

        def detail(job_id, *, need_detail):
            verifying.set()
            if not finish_verification.wait(5):
                raise RuntimeError("Test did not release GetJob")
            return {"Accessibility": "PUBLIC"}

        sdk.get.side_effect = detail
        contender = Mock(return_value=sdk)
        with ThreadPoolExecutor(max_workers=1) as pool:
            first = pool.submit(submit, request, factory)
            try:
                self.assertTrue(preparing.wait(5))
                self.assertEqual(json.loads(intent.read_text())["state"], "preparing")
                with self.assertRaisesRegex(ValueError, "unresolved"):
                    submit(request, contender)
                sdk.create.assert_not_called()
                finish_preparation.set()
                self.assertTrue(verifying.wait(5))
                self.assertEqual(submit(request, contender)["job_id"], "dlc-new")
            finally:
                finish_preparation.set()
                finish_verification.set()
            self.assertEqual(first.result(timeout=5)["job_id"], "dlc-new")
        contender.assert_not_called()
        sdk.create.assert_called_once()

    def test_write_json_exclusive_publishes_only_after_sync(self):
        path = self.root / INTENT
        data = {"display_name": "known", "job_id": None}
        fsync, link = os.fsync, os.link
        sync_complete = []

        def sync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                self.assertEqual(json.loads(path.read_text()), data)
                sync_complete.append("directory")
                return fsync(fd)
            self.assertFalse(path.exists())
            self.assertEqual(os.fstat(fd).st_mode & 0o777, 0o600)
            fsync(fd)
            sync_complete.append(True)

        def publish(temporary, destination):
            self.assertEqual(sync_complete, [True])
            self.assertEqual(json.loads(temporary.read_text()), data)
            self.assertFalse(path.exists())
            link(temporary, destination)
            self.assertEqual(json.loads(path.read_text()), data)

        with patch("pai_lib.jobs.os.fsync", side_effect=sync), patch("pai_lib.jobs.os.link", side_effect=publish):
            write_json_exclusive(path, data)
        self.assertEqual(sync_complete, [True, "directory"])
        with self.assertRaises(FileExistsError):
            write_json_exclusive(path, {"job_id": "wrong"})
        self.assertEqual(json.loads(path.read_text()), data)
        self.assertEqual(list(self.root.iterdir()), [path])

    def test_write_json_exclusive_without_hardlinks_and_failed_sync(self):
        path = self.root / INTENT
        data = {"display_name": "known", "job_id": None}
        replace_file = os.replace

        def publish(temporary, destination):
            self.assertEqual(destination, path)
            self.assertFalse(path.exists())
            self.assertEqual(json.loads(temporary.read_text()), data)
            replace_file(temporary, destination)
            self.assertEqual(json.loads(path.read_text()), data)

        with patch("pai_lib.jobs.os.link", side_effect=OSError(errno.ENOTSUP, "hardlink unavailable")):
            with patch("pai_lib.jobs.os.fsync", side_effect=OSError(errno.EIO, "sync failed")):
                with self.assertRaisesRegex(OSError, "sync failed"):
                    write_json_exclusive(path, data, locked=True)
            self.assertEqual(list(self.root.iterdir()), [])
            with self.assertRaisesRegex(OSError, "without hardlinks or flock"):
                write_json_exclusive(path, data)
            self.assertEqual(list(self.root.iterdir()), [])
            with patch("pai_lib.jobs.os.replace", side_effect=publish) as replace:
                write_json_exclusive(path, data, locked=True)
                with self.assertRaises(FileExistsError):
                    write_json_exclusive(path, {"job_id": "wrong"}, locked=True)
                replace.assert_called_once()
        self.assertEqual(json.loads(path.read_text()), data)
        self.assertEqual(list(self.root.iterdir()), [path])

    def test_submit_requires_atomic_exclusive_publication(self):
        request = self.request("submit", config={**self.config, "dry_run": False}, **self.submission())
        sdk = Mock()
        unsupported = OSError(errno.ENOTSUP, "unsupported")
        with patch("pai_lib.jobs.fcntl.flock", side_effect=unsupported), \
                patch("pai_lib.jobs.os.link", side_effect=unsupported):
            with self.assertRaisesRegex(OSError, "without hardlinks or flock"):
                submit(request, lambda: sdk)
        sdk.jobs.assert_not_called()
        sdk.create.assert_not_called()
        self.assertEqual([path.name for path in (self.root / "attempt").iterdir()], [".SUBMISSION_INTENT.lock"])

    def test_directory_fsync_covers_each_intent_transition_and_propagates_io_errors(self):
        fsync = os.fsync
        for sync_errno in (None, errno.EINVAL, errno.EIO):
            with self.subTest(sync_errno=sync_errno):
                attempt = f"sync-{sync_errno}"
                submission = {**self.submission(), "attempt_dir": attempt}
                request = self.request("submit", config={**self.config, "dry_run": False}, **submission)
                intent = self.root / attempt / INTENT
                sdk = Mock()
                sdk.jobs.return_value = []
                sdk.get.return_value = {"Accessibility": "PUBLIC"}
                observed = []

                def sync(fd):
                    if not stat.S_ISDIR(os.fstat(fd).st_mode):
                        return fsync(fd)
                    current = json.loads(intent.read_text())
                    observed.append(current.get("state", current["job_id"]))
                    if sync_errno == errno.EINVAL or (sync_errno == errno.EIO and current.get("state") == "creating"):
                        raise OSError(sync_errno, "directory sync failed")
                    fsync(fd)

                def create(payload):
                    self.assertEqual(observed, ["preparing", "creating"])
                    return "confirmed"

                sdk.create.side_effect = create
                with patch("pai_lib.jobs.os.fsync", side_effect=sync):
                    if sync_errno == errno.EIO:
                        with self.assertRaisesRegex(OSError, "directory sync failed"):
                            submit(request, lambda: sdk)
                        self.assertEqual(observed, ["preparing", "creating"])
                        sdk.create.assert_not_called()
                    else:
                        self.assertEqual(submit(request, lambda: sdk)["job_id"], "confirmed")
                        self.assertEqual(observed, ["preparing", "creating", "confirmed"])
                        sdk.create.assert_called_once()

    def test_live_probe_pod_logs_exit_code_marker_and_inventory(self):
        self.enable_sdk(running=[{"JobId": "dlc-other"}, {"JobId": "dlc-outside", "ResourceId": "other"}])
        (self.root / "attempt").mkdir()
        (self.root / "output").mkdir()
        (self.root / "attempt/done.json").write_text('{"exit_code":17}')
        marker = self.root / "output/finished"
        marker.touch()
        item = {"external_job_id": "dlc-existing", "attempt_dir": "attempt", "out_dir": "output",
                "done_markers": ["finished"], "task_id": "task"}
        result = self.invoke("probe", active_attempts=[item], gpu_ids=[2, 9], marker_checks=[item])
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["attempts"], {
            "task": {"job_state": "failed", "exit_code": 17, "log_tail": "pod log\n[REDACTED]",
                     "done_markers_present": True, "progress_bytes": 0,
                     "progress_mtime": round(marker.stat().st_mtime, 3)},
        })
        self.assertEqual(result["existing_done_tasks"], ["task"])
        self.assertEqual([(gpu["index"], gpu["external_busy"]) for gpu in result["gpus"]],
                         [(2, False), (9, False)])
        self.assertEqual([item[0] for item in self.calls()], ["get_job", "get_pod_logs", "get_job_events", "get_pod_events"])
        self.assertEqual(self.calls()[1][1], ["dlc-existing", "pod-1", {"max_lines": 100, "pod_uid": "uid-1"}])
        self.scenario_file.write_text('{"log_error":true,"status":"Unfamiliar"}')
        (self.root / "attempt/run.log").write_text("local log\nSecurityToken=fixture-sts\n")
        result = self.invoke("probe", active_attempts=[item])
        self.assertEqual(result["attempts"], {})
        self.assertIn("Unknown DLC status", result["warning"])
        self.scenario_file.write_text('{"log_error":true,"status":"Running"}')
        result = self.invoke("probe", active_attempts=[{**item, "task_id": "warning"}])
        attempt = result["attempts"]["warning"]
        self.assertEqual(attempt["job_state"], "running")
        self.assertIn("local log", attempt["log_tail"])
        self.assertNotIn("fixture-sts", attempt["log_tail"])

    def test_cancel_dry_and_live(self):
        self.assertEqual(self.invoke("cancel"), {"ok": True, "error": None})
        self.enable_sdk()
        self.assertTrue(self.invoke("cancel", job_id="dryrun-run-task")["ok"])
        self.assertEqual(self.calls(), [])
        self.assertTrue(self.invoke("cancel", job_id="dlc-existing")["ok"])
        self.assertEqual(self.calls(), [["stop_job", "dlc-existing", [False, 1]]])

    def test_ssh_command_quotes_executable_and_refuses_options_with_shell_hooks(self):
        self.enable_gateway()
        config = {**self.config, "gateway_python": "/path with spaces/python3",
                  "gateway_ssh_options": ["-o", "StrictHostKeyChecking=yes"]}
        cmd = ssh_command(config, "-")
        self.assertEqual(cmd[:7], ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-p", "2222"])
        self.assertEqual(cmd[-2], "operator@fixture.invalid")
        self.assertEqual(shlex.split(cmd[-1]), ["/path with spaces/python3", "-"])
        with self.assertRaises(ValueError):
            ssh_command({**config, "gateway_ssh_target": "-F"}, "-")
        with self.assertRaises(ValueError):
            ssh_command({**config, "gateway_ssh_options": ["-oProxyCommand=anything"]}, "-")

    def test_gateway_sdk_dry_and_live(self):
        self.enable_gateway()
        result = self.invoke("preflight")
        self.assertTrue(result["dry_run"], result)
        result = self.invoke("submit", **self.submission(display_name="fixture"))
        self.assertTrue(result["dry_run"], result)
        self.assertFalse((self.root / "attempt" / INTENT).exists())
        self.enable_sdk(gateway=True)
        self.assertTrue(self.invoke("preflight")["ok"])
        self.assertTrue(self.invoke("cancel", job_id="dlc-fixture")["ok"])
        self.assertEqual([item[0] for item in self.calls()], ["list_jobs", "stop_job"])

    def test_transfers_in_direct_and_gateway_modes(self):
        source = self.root / "data 'with spaces'"
        source.mkdir()
        (source / "nested").mkdir()
        (source / "empty").mkdir()
        (source / "nested/keep").write_bytes(b"\0\xfffixture")
        (source / "nested/skip.tmp").write_bytes(b"excluded")
        for gateway in (False, True):
            if gateway:
                self.enable_gateway()
            for action in ("pull", "sync", "mirror", "relay_pull", "relay_push"):
                for dry_run in (True, False):
                    with self.subTest(action=action, gateway=gateway, dry_run=dry_run):
                        self.config["dry_run"] = dry_run
                        local = self.base / f"{gateway}-{dry_run}-{action}"
                        if action == "relay_push":
                            local.mkdir()
                            (local / "push").write_bytes(b"upload")
                            remote = self.root / f"uploaded-{gateway}-{dry_run}"
                            remote.mkdir()
                            (remote / "push").write_bytes(b"old")
                            result = self.invoke(action, source=str(local), destination=str(remote))
                            self.assertTrue(result["ok"], result)
                            self.assertEqual((remote / "push").read_bytes(), b"upload")
                            self.assertEqual(result["bytes_transferred"], 6)
                            continue
                        local.mkdir()
                        (local / "retain").touch()
                        result = self.invoke(action, direction="pull", remote_dir=str(source),
                                             local_dir=str(local), max_bytes=9, excludes=["*.tmp"])
                        self.assertTrue(result["ok"], result)
                        self.assertEqual(result["files_transferred"], 1)
                        self.assertEqual((local / "nested/keep").read_bytes(), b"\0\xfffixture")
                        self.assertTrue((local / "empty").is_dir())
                        self.assertTrue((local / "retain").exists())
                        self.assertFalse((local / "nested/skip.tmp").exists())

    def test_auto_gateway_transfer_fails_over_after_connection_refusal(self):
        self.enable_gateway()
        ssh = self.base / "ssh"
        ssh.write_text(ssh.read_text().replace("command = shlex", """
if sys.argv[-2] == 'unreachable.invalid':
    sys.stderr.write('ssh: connect to host unreachable.invalid port 22: Connection refused\\n')
    sys.exit(255)
command = shlex"""))
        agents = self.base / "AGENTS.md"
        agents.write_text("Hangzhou-Primary: ssh unreachable.invalid\n"
                          "Hangzhou-8PPU: ssh gateway.invalid\n")
        config = {**self.config, "profile": "hz", "gateway_ssh_target": "auto", "agents_file": str(agents),
                  "dry_run": False}
        source = self.root / "output"
        source.mkdir()
        (source / "result.txt").write_text("data")
        local = self.base / "local"
        local.mkdir()
        pulled = self.invoke("pull", config=config, remote_out_dir="output", local_dest_dir=str(local))
        self.assertTrue(pulled["ok"], pulled)
        self.assertEqual((local / "result.txt").read_text(), "data")
        mirrored = self.invoke("mirror", config=config, remote_out_dir="output", remote_mirror_dir="mirror")
        self.assertTrue(mirrored["ok"], mirrored)
        self.assertEqual((self.root / "mirror" / "result.txt").read_text(), "data")

    def test_protocol_transfer_fields(self):
        source = self.root / "output"
        source.mkdir()
        (source / "artifact").write_bytes(b"payload")
        (source / "ignored.tmp").touch()
        for gateway in (False, True):
            with self.subTest(gateway=gateway):
                if gateway:
                    self.enable_gateway()
                staging = self.base / f"staging-{gateway}"
                staging.mkdir()
                result = self.invoke("pull", remote_out_dir="output", local_dest_dir=str(staging),
                                     excludes=["*.tmp", "relay-*"], max_mb=1, timeout_s=10)
                self.assertTrue(result["ok"], result)
                self.assertEqual(sorted(path.name for path in staging.iterdir()), ["artifact"])
                self.assertEqual((staging / "artifact").read_bytes(), b"payload")
                synced = f"synced-{gateway}"
                result = self.invoke("sync", local_dir=str(staging), remote_dir=synced,
                                     excludes=[], timeout_s=10)
                self.assertTrue(result["ok"], result)
                self.assertEqual((self.root / synced / "artifact").read_bytes(), b"payload")
                mirrored = f"mirrored-{gateway}"
                result = self.invoke("mirror", remote_out_dir=synced, remote_mirror_dir=mirrored,
                                     timeout_s=10)
                self.assertTrue(result["ok"], result)
                self.assertEqual((self.root / mirrored / "artifact").read_bytes(), b"payload")
                cache = staging / "cache"
                result = self.invoke("relay_pull", remote_src_path="output/artifact",
                                     local_cache_path=str(cache), max_bytes=7)
                self.assertTrue(result["ok"], result)
                self.assertEqual(cache.read_bytes(), b"payload")
                self.assertFalse(self.invoke("relay_pull", remote_src_path="output/artifact",
                                             local_cache_path=str(cache), max_bytes=6)["ok"])
                staged = self.base / f"staged-{gateway}"
                result = self.invoke("relay_push", local_cache_path=str(cache),
                                     remote_dst_path=f"output/relay-{gateway}", stage_dst_path=str(staged))
                self.assertTrue(result["ok"], result)
                self.assertEqual((source / f"relay-{gateway}").read_bytes(), b"payload")
                self.assertEqual(staged.read_bytes(), b"payload")
                symlink = self.base / f"symlink-{gateway}"
                symlink.symlink_to(staged)
                protected = f"output/protected-{gateway}"
                self.assertFalse(self.invoke("relay_push", local_cache_path=str(cache),
                                             remote_dst_path=protected, stage_dst_path=str(symlink))["ok"])
                self.assertFalse((self.root / protected).exists())
                self.assertFalse(self.invoke("relay_push", local_cache_path=str(symlink),
                                             remote_dst_path=protected)["ok"])
                self.assertFalse(self.invoke("relay_pull", local_cache_path=str(symlink),
                                             remote_src_path="output/artifact")["ok"])

    def test_writable_preflight_and_subprocess_timeouts(self):
        request = self.request("preflight", config={**self.config, "dry_run": False})
        access = os.access
        with patch.object(os, "access", side_effect=lambda path, mode: mode != os.W_OK and access(path, mode)):
            reply = preflight(request, lambda: self.fail("Called SDK on a read-only mount"))
        self.assertIn("not writable", reply["error"])
        self.assertIn("timed out", self.invoke("preflight", rendered_cmd="sleep 2", timeout_s=0.1)["error"])
        self.enable_gateway()
        fake_ssh = self.base / "ssh"
        fake_ssh.write_text("#!/bin/sh\nexec sleep 5\n")
        self.assertIn("timed out", self.invoke("preflight", timeout_s=0.1)["error"])
        self.assertIn("timed out", self.invoke("relay_pull", remote_src_path="output/artifact",
                                              local_cache_path=str(self.base / "cache"), timeout_s=0.1)["error"])
        self.assertEqual(build_bundle_bytes(), build_bundle_bytes())

    def test_multi_pod_rank_isolation_and_environment(self):
        self.config.update(pod_count=2)
        request = self.request("submit", **self.submission())
        request["rendered_cmd"] = 'printf "%s/%s\n" "$NODE_RANK" "$NNODES"; exit "$NODE_RANK"'
        out_dir, attempt_dir = self.root / "output", self.root / "attempt"
        argv = shlex.split(wrapped_command(request, out_dir, attempt_dir))
        for rank, suffix in ((0, ""), (1, ".rank-1")):
            result = subprocess.run(argv, env={"PATH": os.environ["PATH"], "RANK": str(rank),
                                               "WORLD_SIZE": "2"}, capture_output=True)
            self.assertEqual(result.returncode, rank, result.stderr)
            self.assertEqual((attempt_dir / f"run{suffix}.log").read_text().strip(), f"{rank}/2")
            self.assertEqual(json.loads((attempt_dir / f"done{suffix}.json").read_text()), {"exit_code": rank})
        request["config"]["strip_distributed_env"] = True
        request["rendered_cmd"] = 'test -z "$RANK$NODE_RANK$WORLD_SIZE"'
        result = subprocess.run(shlex.split(wrapped_command(request, out_dir, attempt_dir)),
                                env={"PATH": os.environ["PATH"], "RANK": "1", "WORLD_SIZE": "2"})
        self.assertEqual(result.returncode, 0)
        self.assertEqual(json.loads((attempt_dir / "done.rank-1.json").read_text()), {"exit_code": 0})

    def test_wrapped_command_samples_telemetry_without_affecting_output_or_exit(self):
        for accelerator, code in (("gpu", 0), ("ppu", 19)):
            with self.subTest(accelerator=accelerator):
                output = self.root / f"{accelerator} output"
                attempt = self.root / f"{accelerator} attempt"
                bin_dir = self.base / f"{accelerator} bin"
                bin_dir.mkdir()
                smi = bin_dir / ("ppu-smi" if accelerator == "ppu" else "nvidia-smi")
                smi.write_text(
                    "#!/bin/sh\n"
                    'case "$1" in --query-ppu=*) echo "99, 99999, 99999"; exit 1;; esac\n'
                    'printf "37, 4096, 8192\\n51.5, 6144, 8192\\n[N/A], [N/A], [N/A]\\n"\n'
                    'echo "smi diagnostic" >&2\n')
                smi.chmod(0o755)
                config = {**self.config, "telemetry_interval_s": 1}
                env = {"PATH": f"{bin_dir}:{os.environ['PATH']}", "RANK": "3"}
                if accelerator == "ppu":
                    setup = self.base / "ppu setup"
                    setup.write_text(f'test "$1" = cuda && export PATH={shlex.quote(str(bin_dir))}:"$PATH"\n')
                    config["ppu_envsetup"] = str(setup)
                    env["PATH"] = os.environ["PATH"]
                script = ('while [ ! -f "$DISPATCH_ATTEMPT_DIR/telemetry.json" ]; do sleep 0.05; done\n'
                          f'printf "training output\\n"\nexit {code}')
                request = self.request("submit", config=config, accelerator=accelerator, rendered_cmd=script)
                started = monotonic()
                result = subprocess.run(shlex.split(wrapped_command(request, output, attempt)),
                                        env=env, capture_output=True, timeout=5)
                self.assertLess(monotonic() - started, 4)
                self.assertEqual(result.returncode, code, result.stderr)
                self.assertEqual(result.stdout, b"training output\n")
                self.assertEqual(result.stderr, b"")
                self.assertEqual((attempt / "run.log").read_bytes(), b"training output\n")
                self.assertEqual(json.loads((attempt / "done.json").read_text()), {"exit_code": code})
                sample = json.loads((attempt / "telemetry.json").read_text())
                self.assertEqual(sample["source"], "pod_smi")
                self.assertGreater(sample["ts"], 0)
                self.assertEqual(sample["gpu_utilization_pct"], 51.5)
                self.assertEqual(sample["gpu_utilization_avg_pct"], 44.25)
                self.assertEqual(sample["gpu_memory_used_mb"], 6144)
                self.assertEqual(sample["gpu_memory_total_mb"], 8192)
                self.assertEqual(sample["device_count"], 2)
                if Path("/proc").is_dir():
                    self.assertGreaterEqual(sample["storage_write_bytes"], 0)
                else:
                    self.assertIsNone(sample["storage_write_bytes"])
                self.assertEqual(list(attempt.glob("telemetry.json.tmp.*")), [])

    def test_wrapped_command_stops_initial_wait_and_skips_disabled_or_nonzero_rank(self):
        for label, interval, pods, rank, script in (
            ("quick", 60, 1, "0", "exit 17"),
            ("disabled", 0, 1, "0", 'sleep 1.2; exit 17'),
            ("worker", 1, 2, "1", 'sleep 1.2; exit 17'),
        ):
            with self.subTest(label=label):
                config = {**self.config, "telemetry_interval_s": interval, "pod_count": pods}
                request = self.request("submit", config=config, rendered_cmd=script)
                attempt = self.root / label
                command = wrapped_command(request, self.root / "output", attempt)
                if interval == 0:
                    self.assertNotIn("telemetry.json", command)
                result = subprocess.run(shlex.split(command), capture_output=True, timeout=3,
                                        env={"PATH": os.environ["PATH"], "NODE_RANK": rank})
                self.assertEqual(result.returncode, 17, result.stderr)
                self.assertFalse((attempt / "telemetry.json").exists())
        request["config"]["telemetry_interval_s"] = -1
        with self.assertRaisesRegex(ValueError, "telemetry_interval_s must be an integer >= 0"):
            wrapped_command(request, self.root / "output", attempt)

    def test_analyze_quota_queue_respects_scope_priority_fifo_and_age(self):
        now = datetime(2026, 12, 5, 4, 2, tzinfo=timezone.utc).timestamp()
        old = "2026-12-05T03:57:00Z"
        new = "2026-12-05T04:01:29Z"
        jobs = [
            {"JobId": "other", "Status": "Queuing", "ResourceId": "different", "Priority": 9},
            {"JobId": "ours", "Status": "Pending", "ResourceId": "quota", "Priority": 8, "PodCount": 3},
            {"JobId": "low", "Status": "Queuing", "Priority": 2, "PodCount": 9, "GmtCreateTime": old},
            {"JobId": "later", "Status": "Creating", "Priority": 3, "PodCount": 2, "GmtCreateTime": new},
            {"JobId": "tie", "Status": "Queuing", "Priority": 3, "GmtCreateTime": old},
            {"JobId": "head", "Status": "Dequeuing", "Priority": 3, "JobSpecs": [{"PodCount": 4}],
             "GmtCreateTime": old},
            {"JobId": "running", "Status": "Running", "Priority": 9},
        ]
        info = analyze_quota_queue(jobs, resource_id="quota", managed_job_ids={"ours"},
                                   physical_free_pods=3, our_priority=3, now=now - 1)
        self.assertEqual(info, {
            "queued_jobs_total": 5, "external_queued_jobs": 4, "external_queued_pods": 16,
            "queue_head_blocked": True, "queue_head_job_id": "head", "queue_head_pods": 4,
            "queue_head_priority": 3, "queue_head_created_at": old,
            "queue_warning": "Quota queue HoL-blocked by head (4 pods, priority 3, queued since "
                             "2026-12-05T03:57:00Z); 3 physical pods idle",
        })
        for free, priority, timestamp, blocked in ((3, 4, now - 1, False), (4, 3, now - 1, False),
                                                   (4, 4, now, True), (0, 4, now, False)):
            with self.subTest(free=free, priority=priority, timestamp=timestamp):
                result = analyze_quota_queue([jobs[5]], physical_free_pods=free,
                                             our_priority=priority, now=timestamp)
                self.assertIs(result["queue_head_blocked"], blocked)
                self.assertEqual(result["queue_warning"] is not None, blocked)
        self.assertFalse(analyze_quota_queue([])["queue_head_blocked"])

    def test_probe_queue_blocking_preserves_physical_capacity_and_queue_budget(self):
        sdk = Mock(secrets=())
        sdk.get.return_value = {"Status": "Queuing"}
        studio = Mock(list_nodes=Mock(return_value=hangzhou_nodes()))
        job = {"JobId": "external", "Status": "Queuing", "PodCount": 4, "ResourceId": "resource"}
        active = {"task_id": "ours", "job_id": "managed", "gpu_ids": [0]}
        config = {**self.config, "dry_run": False, "pod_gpu": 16, "max_queued_jobs": 2}
        request = self.request("probe", config=config, max_concurrent_jobs=4, active_attempts=[active])
        for mode in ("blocked", "clear", "disabled", "error", "fallback", "dry_run"):
            with self.subTest(mode=mode):
                sdk.jobs.reset_mock()
                sdk.jobs.return_value = [job, {**job, "JobId": "managed"}] if mode == "blocked" else [
                    {**job, "JobId": "managed"}]
                sdk.jobs.side_effect = RuntimeError("unavailable") if mode == "error" else None
                request["config"]["enable_queue_probe"] = mode != "disabled"
                request["config"]["dry_run"] = mode == "dry_run"
                result = probe(request, lambda: sdk, None if mode == "fallback" else studio)
                capacity = result["cluster_capacity"]
                if mode in ("disabled", "fallback", "dry_run"):
                    sdk.jobs.assert_not_called()
                else:
                    sdk.jobs.assert_called_once_with(
                        status="Queuing", show_own=False, start_time="1970-01-01T00:00:00Z")
                blocked = mode == "blocked"
                self.assertIs(capacity["queue_head_blocked"], blocked)
                physical = None if mode in ("fallback", "dry_run") else 3
                self.assertEqual(capacity["physical_free_pods"], physical)
                self.assertEqual(capacity["free_pods"], 0 if blocked else physical)
                self.assertEqual(capacity["effective_free_pods"], capacity["free_pods"])
                self.assertEqual(capacity["queue_headroom_jobs"], None if physical is None else 1)
                self.assertEqual([gpu["external_busy"] for gpu in result["gpus"]],
                                 [False, False, blocked, blocked])
                if blocked:
                    self.assertEqual(capacity["external_queued_jobs"], 1)
                    self.assertEqual(capacity["queue_head_job_id"], "external")
                    self.assertIn(capacity["queue_warning"], result["warning"])
                if mode == "error":
                    self.assertIn("ListJobs quota queue probe failed: unavailable", result["warning"])

    def test_capacity_headroom_and_queue_budget(self):
        statuses = []
        inventory = {
            "Running": [{"JobId": "a", "PodCount": 3}],
            "Queuing": [{"JobId": "b", "PodCount": 2}],
            "Creating": [{"JobId": "b", "PodCount": 2}, {"JobId": "c", "PodCount": 1}],
            "Initializing": [{"JobId": "d", "JobSpecs": [{"PodCount": 2}]}],
            "Dequeuing": [{"JobId": "e", "PodCount": 1}],
        }
        def jobs(**kwargs):
            self.assertFalse(kwargs["show_own"])
            if kwargs.get("start_time"):
                return []
            statuses.append(kwargs["status"])
            return inventory[kwargs["status"]]
        sdk = SimpleNamespace(jobs=jobs)
        quota = SimpleNamespace(list_quotas=lambda **_: [{"QuotaDetails": {"NodeStatistics": {"EmptyNodeNum": 1}}}])
        forbidden = SimpleNamespace(list_quotas=lambda **_: (_ for _ in ()).throw(RuntimeError("403 RAMForbidden")))
        config = {"workspace_id": "workspace", "resource_id": "quota"}
        active = [{"task_id": "ours", "gpu_ids": [7]}]
        observed = {"ours": {"job_state": "running"}}
        def busy(**kwargs):
            gpus, warnings = compute_slot_occupancy([7, 2, 9], active, observed,
                                                     max_concurrent_jobs=3, sdk=sdk, **kwargs)
            self.assertFalse(warnings)
            return [gpu["index"] for gpu in gpus if gpu["external_busy"]]
        self.assertEqual(busy(config=config), [])
        self.assertEqual(busy(config={**config, "max_queued_jobs": 0}, studio=quota), [9])
        gpu_quota = SimpleNamespace(list_quotas=lambda **_: [{
            "QuotaDetails": {"ActualMinQuota": {"GPU": "12"}, "AllocatedQuota": {"GPU": "8"}}
        }])
        self.assertEqual(busy(config={**config, "max_queued_jobs": 0, "pod_gpu": 4}, studio=gpu_quota), [9])
        self.assertFalse(statuses)
        self.assertEqual(busy(config={**config, "quota_total_pods": 9, "max_queued_jobs": 0}, studio=forbidden), [2, 9])
        self.assertEqual(statuses, ["Running", "Queuing", "Creating", "Initializing", "Dequeuing"])
        self.assertEqual(busy(config={**config, "quota_total_pods": 9, "max_queued_jobs": 1}, studio=forbidden), [9])

    def test_cluster_pod_headroom_is_divided_into_jobs_before_adding_queue_budget(self):
        sdk = Mock()
        sdk.jobs.return_value = []
        config = {"resource_id": "quota", "pod_count": 2, "max_queued_jobs": 0, "pod_gpu": 4}
        for details, total, queue_budget, busy in (
            (None, 2, 0, [False, True]),
            ({"NodeStatistics": {"EmptyNodeNum": 3}}, None, 0, [False, True]),
            ({"NodeStatistics": {"EmptyNodeNum": 1}}, None, 0, [True, True]),
            ({"ActualMinQuota": {"GPU": 16}, "AllocatedQuota": {"GPU": 4}}, None, 0, [False, True]),
            ({"NodeStatistics": {"EmptyNodeNum": 3}}, None, 1, [False, False]),
        ):
            with self.subTest(details=details, total=total, queue_budget=queue_budget):
                sdk.reset_mock()
                studio = None
                if details is not None:
                    studio = Mock()
                    studio.list_quotas.return_value = [{"QuotaDetails": details}]
                slots, warnings = compute_slot_occupancy(
                    [0, 1], [], {}, {**config, "quota_total_pods": total, "max_queued_jobs": queue_budget},
                    max_concurrent_jobs=2, sdk=sdk, studio=studio)
                self.assertEqual([slot["external_busy"] for slot in slots], busy)
                self.assertEqual(warnings, [])
                if studio is not None:
                    sdk.jobs.assert_called_once_with(
                        status="Queuing", show_own=False, start_time="1970-01-01T00:00:00Z")
        with self.assertRaisesRegex(ValueError, "pod_count must be an integer >= 1"):
            compute_slot_occupancy([0, 1], [], {}, {**config, "pod_count": 0},
                                   max_concurrent_jobs=2, sdk=sdk)

    def test_hangzhou_node_capacity_accounts_for_fragmentation_and_readiness(self):
        nodes = hangzhou_nodes()
        summary = summarize_node_capacity(nodes, pod_gpu=16)
        self.assertEqual(summary, {
            "total_nodes": 44, "ready_nodes": 43, "unready_nodes": 1, "gpu_empty_nodes": 3,
            "total_gpu": 688, "available_gpu": 66, "available_gpu_exact": 66.5, "pod_gpu": 16,
            "total_pods": 43, "schedulable_pods": 3,
            "node_gpu_availability": [{"available_gpu": gpu, "nodes": count}
                                      for gpu, count in ((16, 3), (10, 1), (6, 1), (2, 1), (0, 37))],
        })
        self.assertEqual(summarize_node_capacity(nodes, pod_gpu=8)["schedulable_pods"], 7)

    def test_node_capacity_validates_rows_and_uses_the_first_numeric_request(self):
        for nodes in (None, [], [{}, None], Mock()):
            with self.subTest(nodes=nodes):
                self.assertIsNone(summarize_node_capacity(nodes))
        nodes = (
            {"GPU": {"Gpu": "16"}, "RequestGPU": "nan", "AllocatedGPU": "6", "LimitGPU": "16"},
            {"GPU": 16, "RequestGPU": "0", "LimitGPU": "16", "NodeStatus": " READY "},
            {"GPU": 16, "RequestGPU": "", "AllocatedGPU": "inf", "LimitGPU": "2.5"},
            {"GPU": -2, "RequestGPU": -1},
            {"GPU": [None], "RequestGPU": "unknown"},
            {"GPU": 16, "OrderStatus": " EXPIRED "},
            {"GPU": 16, "OrderStatus": "Released"},
            {"GPU": 16, "OrderStatus": "Stopped"},
            {"GPU": 16, "IsCordoned": True},
            {"GPU": 16, "Unschedulable": True},
        )
        summary = summarize_node_capacity(nodes, pod_gpu=0)
        self.assertEqual(summary["unready_nodes"], 5)
        self.assertEqual(summary["gpu_empty_nodes"], 1)
        self.assertEqual(summary["total_gpu"], 48)
        self.assertEqual(summary["available_gpu"], 39)
        self.assertEqual(summary["available_gpu_exact"], 39.5)
        self.assertIsNone(summary["pod_gpu"])
        self.assertIsNone(summary["total_pods"])
        self.assertIsNone(summary["schedulable_pods"])

    def test_slot_occupancy_prefers_nodes_and_divides_pod_capacity_into_jobs(self):
        sdk, studio = Mock(), Mock()
        sdk.jobs.return_value = []
        studio.list_quotas.return_value = [{"QuotaDetails": {"NodeStatistics": {"EmptyNodeNum": 0}}}]
        config = {"resource_id": "quota", "pod_count": 2, "max_queued_jobs": 0}
        for pod_gpu, nodes, free_jobs in ((16, hangzhou_nodes(), 1), (8, hangzhou_nodes(), 3),
                                          (16, [{"GPU": 16, "RequestGPU": 16}], 0)):
            with self.subTest(pod_gpu=pod_gpu, free_jobs=free_jobs):
                studio.reset_mock()
                studio.list_nodes.return_value = nodes
                slots, warnings = compute_slot_occupancy(
                    range(4), [], {}, {**config, "pod_gpu": pod_gpu},
                    max_concurrent_jobs=4, sdk=sdk, studio=studio)
                self.assertEqual([slot["external_busy"] for slot in slots],
                                 [False] * free_jobs + [True] * (4 - free_jobs))
                self.assertEqual(warnings, [])
                studio.list_nodes.assert_called_once_with(quota_id="quota", verbose=True)
                studio.list_quotas.assert_not_called()
        self.assertEqual(sdk.jobs.call_args_list, [
            call(status="Queuing", show_own=False, start_time="1970-01-01T00:00:00Z")] * 3)

    def test_slot_occupancy_falls_back_when_node_data_is_unavailable(self):
        sdk = Mock()
        sdk.jobs.return_value = []
        config = {"resource_id": "quota", "pod_gpu": 16, "pod_count": 2, "max_queued_jobs": 0}
        for value in (RuntimeError("403 RAMForbidden"), ImportError("stripped SDK"),
                      TimeoutError("timed out"), [], Mock(), [{}, None]):
            with self.subTest(value=value):
                studio = Mock()
                if isinstance(value, Exception):
                    studio.list_nodes.side_effect = value
                else:
                    studio.list_nodes.return_value = value
                studio.list_quotas.return_value = [{"QuotaDetails": {"NodeStatistics": {"EmptyNodeNum": 2}}}]
                slots, warnings = compute_slot_occupancy(
                    [0, 1], [], {}, config, max_concurrent_jobs=2, sdk=sdk, studio=studio)
                self.assertEqual([slot["external_busy"] for slot in slots], [False, True])
                self.assertEqual(warnings, ["ListNodes failed: timed out"] if isinstance(value, TimeoutError) else [])
                studio.list_quotas.assert_called_once_with(workspace_id=None, quota_id="quota", verbose=True)
        self.assertEqual(sdk.jobs.call_args_list, [
            call(status="Queuing", show_own=False, start_time="1970-01-01T00:00:00Z")] * 6)

    def test_gateway_quota_unavailable_warns_without_exposing_exception_details(self):
        config = {**self.config, "dry_run": False, "resource_id": "quota", "pod_gpu": 16,
                  "gateway_ssh_target": "gateway.invalid", "gateway_sdk_paths": ["/remote/sdk"]}
        secret = "private-value-from-sdk-error"
        package = "alibabacloud_paistudio20220112"
        for error, warning in (
                (ModuleNotFoundError(f"No module named '{package}'\nTraceback: {secret}", name=package),
                 f"ListQuotas unavailable because the PAIStudio SDK package {package} is missing."),
                (RuntimeError(f"403 RAMForbidden\nTraceback: {secret}"),
                 "ListQuotas unavailable. Check PAIStudio SDK availability and quota permissions on the gateway."),
        ):
            with self.subTest(error=type(error)):
                studio = Mock(spec=[], side_effect=error)
                result = probe(self.request("probe", config=config), Mock(), studio)
                self.assertTrue(result["ok"])
                self.assertEqual(result["warning"], warning)
                self.assertEqual(result["cluster_capacity"]["capacity_source"], "max_concurrent_jobs")
                studio.assert_called_once_with()

    def test_quota_headroom_ignores_zero_empty_nodes_for_cpu_only_ancestor_load(self):
        stats = {"EmptyNodeNum": 0, "AllocatedNodeNum": 43, "ActualMinNodeNum": 43}
        quota = {"QuotaDetails": {"NodeStatistics": stats, "ActualMinQuota": {"GPU": 688},
                                  "AllocatedQuota": {"GPU": 621.5}}}
        details = quota["QuotaDetails"]
        self.assertEqual(_quota_headroom(quota, 16), 0)
        details["AncestorsAllocatedQuota"] = {"CPU": "215", "GPU": "0"}
        self.assertEqual(_quota_headroom(quota, 16), 4)
        self.assertEqual(_quota_headroom(quota, 0), 0)
        details["AncestorsAllocatedQuota"]["GPU"] = "0.5"
        self.assertEqual(_quota_headroom(quota, 16), 0)
        del details["AncestorsAllocatedQuota"]["GPU"]
        self.assertEqual(_quota_headroom(quota, 16), 4)
        stats["AllocatedNodeNum"] = 42
        self.assertEqual(_quota_headroom(quota, 16), 0)
        stats["EmptyNodeNum"] = 3
        self.assertEqual(_quota_headroom(quota, 16), 3)

    def test_studio_list_nodes_paginates_and_supports_nested_rows(self):
        studio = PAIStudio.__new__(PAIStudio)
        studio.models = SimpleNamespace(ListNodesRequest=SimpleNamespace)
        studio.runtime = object()
        studio.secrets = []
        nodes = [{"NodeName": f"node-{i}"} for i in range(101)]
        read_nodes = Mock(side_effect=[SimpleNamespace(body={"Nodes": nodes[:100], "TotalCount": "101"}),
                                       SimpleNamespace(body={"Nodes": {"Node": nodes[100:]}, "TotalCount": 101})])
        studio.client = SimpleNamespace(list_nodes_with_options=read_nodes)
        self.assertEqual(studio.list_nodes(quota_id=123), nodes)
        self.assertEqual(read_nodes.call_args_list, [
            call(SimpleNamespace(quota_id="123", verbose=True, page_number=page, page_size=100), {}, studio.runtime)
            for page in (1, 2)
        ])

    def test_studio_list_nodes_requires_model_and_sdk_method(self):
        studio = PAIStudio.__new__(PAIStudio)
        studio.models = SimpleNamespace()
        studio.client = SimpleNamespace(list_nodes_with_options=Mock())
        message = "ListNodesRequest is unavailable in alibabacloud_paistudio20220112"
        with self.assertRaisesRegex(ImportError, message):
            studio.list_nodes()
        studio.client.list_nodes_with_options.assert_not_called()
        studio.models.ListNodesRequest = SimpleNamespace
        del studio.client.list_nodes_with_options
        with self.assertRaisesRegex(ImportError, message):
            studio.list_nodes()

    def test_occupied_pods_uses_detail_once_per_job_and_counts_all_pods(self):
        sdk = Mock()
        inventory = {"Running": [{"JobId": "a"}, {"JobId": "b"}, {"JobId": "a"}],
                     "Queuing": [{"JobId": "a"}, {"JobId": "c", "PodCount": 1}]}
        details = {"a": {"JobSpecs": [{"PodCount": 2}]}, "b": {"PodCount": 3}}
        sdk.jobs.side_effect = lambda *, show_own, status, start_time=None: inventory.get(status, [])
        sdk.get.side_effect = lambda job_id, *, need_detail: details[job_id]
        for probe_capacity in (False, True):
            with self.subTest(probe_capacity=probe_capacity):
                sdk.reset_mock()
                if probe_capacity:
                    slots, warnings = compute_slot_occupancy(
                        [0, 1], [], {}, {"quota_total_pods": 8, "pod_count": 2, "max_queued_jobs": 0},
                        max_concurrent_jobs=2, sdk=sdk)
                    self.assertEqual([slot["external_busy"] for slot in slots], [False, True])
                    self.assertEqual(warnings, [])
                else:
                    self.assertEqual(occupied_pods(sdk), 6)
                self.assertEqual(sdk.get.call_args_list, [call("a", need_detail=True),
                                                          call("b", need_detail=True)])

    def test_extract_pod_count_requires_valid_counts_for_every_spec(self):
        for job, expected in (
            ({"PodCount": -2, "JobSpecs": [{"PodCount": 5}]}, 5),
            ({"PodCount": " 3 "}, 3),
            ({"PodCount": 0}, 0),
            ({"PodCount": True, "JobSpecs": [{"PodCount": -1}, {"PodCount": "2"}]}, None),
            ({"PodCount": True}, None),
            ({"PodCount": "invalid"}, None),
            ({"PodCount": "+2"}, None),
            ({"PodCount": "-1"}, None),
            ({"PodCount": 2.0}, None),
            ({"PodCount": []}, None),
            ({"JobSpecs": []}, None),
            ({"JobSpecs": {"PodCount": 3}}, None),
            ({"JobSpecs": [{"PodCount": 2}, {"PodCount": False}]}, None),
            ({"JobSpecs": [{"PodCount": 2}, {}]}, None),
            ({"JobSpecs": [{"PodCount": 2}, None]}, None),
        ):
            with self.subTest(job=job):
                self.assertEqual(_extract_pod_count(job), expected)

    def test_occupied_pods_rejects_unidentified_and_malformed_active_rows(self):
        for row in (None, "invalid", {"PodCount": 4}, {"JobId": " ", "PodCount": 4},
                    {"JobId": 1, "PodCount": 4}):
            with self.subTest(row=row):
                sdk = Mock()
                sdk.jobs.return_value = [{"JobId": "valid", "PodCount": 3}, row]
                self.assertIsNone(occupied_pods(sdk))
                sdk.get.assert_not_called()
                slots, warnings = compute_slot_occupancy(
                    [0], [], {}, {"quota_total_pods": 10, "max_queued_jobs": 0},
                    max_concurrent_jobs=1, sdk=sdk)
                self.assertTrue(slots[0]["external_busy"])
                self.assertEqual(warnings, ["Active DLC job pod count is unknown; assuming 0 free cluster pods"])

    def test_occupied_pods_requests_detail_for_invalid_summary_counts(self):
        for summary_count in (-1, 1.5, 2.0):
            for detail_count, expected in ((2, 2), (-1, None), (1.5, None), (None, None)):
                with self.subTest(summary=summary_count, detail=detail_count):
                    sdk = Mock()
                    sdk.jobs.return_value = [{"JobId": "job", "PodCount": summary_count}]
                    sdk.get.return_value = {} if detail_count is None else {"PodCount": detail_count}
                    self.assertEqual(occupied_pods(sdk), expected)
                    sdk.get.assert_called_once_with("job", need_detail=True)

    def test_queue_budget_counts_unknown_active_attempts_and_extra_observations(self):
        active = [{"task_id": "t", "gpu_ids": [0]}]
        sdk = Mock(jobs=Mock(return_value=[]))
        for observed, busy in (
            ({}, True), ({"t": None}, True), ({"t": "unknown"}, True), ({"t": {}}, True),
            ({"t": {"job_state": None}}, True), ({"t": {"job_state": "unknown"}}, True),
            ({"t": {"job_state": "queued"}}, True), ({"t": {"job_state": "running"}}, False),
            ({"t": {"job_state": "succeeded"}, "extra": {"job_state": "unknown"}}, True),
            ({"t": {"job_state": "failed"}, "extra": None}, True),
            ({"t": {"job_state": "cancelled"}, "extra": {"job_state": "running"}}, False),
        ):
            with self.subTest(observed=observed):
                slots, warnings = compute_slot_occupancy(
                    [0, 1], active, observed, {"quota_total_pods": 0, "max_queued_jobs": 1},
                    max_concurrent_jobs=2, sdk=sdk)
                self.assertEqual([slot["external_busy"] for slot in slots], [False, busy])
                self.assertEqual(warnings, [])

    def test_unknown_inventory_limits_capacity_to_explicit_queue_budget(self):
        def jobs(**filters):
            return [{"JobId": "unknown"}]

        unavailable = Mock(side_effect=TimeoutError("detail unavailable"))
        broken_inventory = Mock(side_effect=TimeoutError("inventory unavailable"))
        for sdk, warning in (
            (SimpleNamespace(jobs=jobs, get=Mock(return_value={})), "pod count is unknown"),
            (SimpleNamespace(jobs=jobs), "pod count is unknown"),
            (SimpleNamespace(jobs=jobs, get=unavailable), "pod count is unknown"),
            (SimpleNamespace(jobs=broken_inventory), "ListJobs quota inventory failed: inventory unavailable"),
        ):
            with self.subTest(sdk=sdk):
                if sdk.jobs is not broken_inventory:
                    self.assertIsNone(occupied_pods(sdk))
                for budget in (0, 1):
                    slots, warnings = compute_slot_occupancy(
                        [0, 1], [], {}, {"quota_total_pods": 4, "max_queued_jobs": budget,
                                         "enable_queue_probe": False},
                        max_concurrent_jobs=2, sdk=sdk)
                    self.assertEqual([slot["external_busy"] for slot in slots], [budget == 0, True])
                    self.assertEqual(len(warnings), 1)
                    self.assertIn(warning, warnings[0])

    def test_only_explicit_terminal_observations_release_managed_concurrency(self):
        active = [{"task_id": "t", "gpu_ids": [0]}]
        for observed, busy in (
            ({}, True), ({"t": None}, True), ({"t": {}}, True), ({"t": {"job_state": None}}, True),
            ({"t": {"job_state": []}}, True), ({"t": {"job_state": "unrecognized"}}, True),
            ({"t": {"job_state": "queued"}}, True), ({"t": {"job_state": "running"}}, True),
            ({"t": {"job_state": "succeeded"}}, False), ({"t": {"job_state": "failed"}}, False),
            ({"t": {"job_state": "cancelled"}}, False),
            ({"t": {"job_state": "succeeded"}, "extra": None}, True),
            ({"t": {"job_state": "succeeded"}, "extra": {"job_state": "unrecognized"}}, True),
            ({"t": {"job_state": "succeeded"}, "extra": {"job_state": "failed"}}, False),
        ):
            with self.subTest(observed=observed):
                slots, warnings = compute_slot_occupancy([0, 1], active, observed, {}, max_concurrent_jobs=1)
                self.assertEqual([slot["external_busy"] for slot in slots], [False, busy])
                self.assertEqual(warnings, [])
        slots, _ = compute_slot_occupancy([0, 1, 2], active, {"extra": {"job_state": "running"}},
                                          {}, max_concurrent_jobs=2)
        self.assertEqual([slot["external_busy"] for slot in slots], [False, True, True])
        slots, _ = compute_slot_occupancy(
            [0, 1], [], {"extra": {"job_state": "queued"}}, {"quota_total_pods": 0, "max_queued_jobs": 1},
            max_concurrent_jobs=2, sdk=Mock(jobs=Mock(return_value=[])))
        self.assertEqual([slot["external_busy"] for slot in slots], [True, True])

    def test_dlc_update_validates_fields_and_passes_only_supplied_values(self):
        sdk = DLC.__new__(DLC)
        request = Mock()
        sdk.models = SimpleNamespace(UpdateJobRequest=Mock(return_value=request))
        sdk.client = SimpleNamespace(update_job_with_options=Mock())
        sdk.call = Mock(return_value={"RequestId": "updated"})

        for fields in ({}, {"priority": True}, {"priority": 1.0}, {"priority": "1"},
                       {"priority": 0}, {"priority": 10}, {"accessibility": "shared"},
                       {"accessibility": 1}, {"description": 1}, {"user_command": 1}):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                sdk.update("dlc-test", **fields)
        sdk.models.UpdateJobRequest.assert_not_called()
        sdk.call.assert_not_called()

        result = sdk.update("dlc-test", accessibility=" private ", user_command="")
        sdk.models.UpdateJobRequest.assert_called_once_with(accessibility="PRIVATE", user_command="")
        request.validate.assert_called_once_with()
        sdk.call.assert_called_once_with("update_job", "dlc-test", request)
        self.assertEqual(result, {"RequestId": "updated"})

    def test_dlc_update_rejects_missing_sdk_support_and_unsupported_fields(self):
        sdk = DLC.__new__(DLC)
        sdk.call = Mock()
        sdk.models = SimpleNamespace()
        sdk.client = SimpleNamespace(update_job_with_options=Mock())
        message = "UpdateJobRequest is unavailable in alibabacloud_pai_dlc20201203"
        with self.assertRaisesRegex(ImportError, message):
            sdk.update("dlc-test", priority=1)
        sdk.models.UpdateJobRequest = lambda *, priority: SimpleNamespace(priority=priority)
        del sdk.client.update_job_with_options
        with self.assertRaisesRegex(ImportError, message):
            sdk.update("dlc-test", priority=1)
        sdk.client.update_job_with_options = Mock()
        with self.assertRaises(TypeError):
            sdk.update("dlc-test", priority=1, description="")
        sdk.call.assert_not_called()

    def test_paginated_dlc_jobs_and_strict_request_models(self):
        sdk = object.__new__(DLC)
        sdk.config = {"workspace_id": "workspace", "resource_id": "resource"}
        sdk.models = SimpleNamespace(
            ListJobsRequest=lambda workspace_id, page_size, page_number: (workspace_id, page_size, page_number),
            GetJobRequest=lambda: "legacy",
            ListJobSanityCheckResultsRequest=lambda: "sanity",
        )
        pages = {
            1: [{"JobId": "first"}, {"JobId": "wrong-resource", "ResourceId": "other"}],
            2: [{"JobId": "wrong-workspace", "WorkspaceId": "other"}, {"JobId": "last"}],
        }

        def call(operation, *args):
            if operation == "list_jobs":
                workspace, size, page = args[0]
                self.assertEqual((workspace, size), ("workspace", 2))
                return {"Jobs": {"Job": pages[page]}, "TotalCount": 4}
            if operation == "get_job":
                self.assertEqual(args, ("first", "legacy"))
                return {"Job": {"JobId": "first"}}
            self.assertEqual((operation, args), ("list_job_sanity_check_results", ("first", "sanity")))
            return {"Results": []}

        sdk.call = call
        self.assertEqual([row["JobId"] for row in sdk.jobs(page_size=2, status="Running")], ["first", "last"])
        self.assertEqual(sdk.get("first"), {"JobId": "first"})
        self.assertEqual(sdk.sanity_check_results("first"), {"Results": []})

    def test_create_fields_dry_run_round_trip_and_accessibility(self):
        self.enable_sdk(job={"Accessibility": "PRIVATE"}, legacy_rows=True)
        self.config.update(
            dry_run=True, priority=9, scheduling_strategy="Gang", success_policy="AllWorkers",
            restart_policy="Never", ecs_spec="fixture.ecs", envs={"EXAMPLE": "1"}, pod_gpu_type="PPU",
            driver="2.0.0", enable_rdma=True, allocate_all_rdma_devices=True,
            enable_error_monitoring_in_aimaster=True, error_monitoring_args="--fixture",
            enable_sanity_check=True, sanity_check_args="--all", job_reserved_minutes=5,
            job_reserved_policy="Always", shell="bash", tags={"team": "ml"},
            data_sources=[{"DataSourceType": "OSS", "MountPath": "/data", "Uri": "oss://example/"}],
            user_vpc={"ExtendedCidrs": ["10.0.0.0/8"]},
        )
        result = self.invoke("submit", timeout_s=61, **self.submission())
        self.assertTrue(result["ok"], result)
        payload = result["request_preview"]
        self.assertEqual(payload["JobMaxRunningTimeMinutes"], 2)
        self.assertEqual(payload["Priority"], 9)
        self.assertEqual(payload["SchedulingStrategy"], "Gang")
        self.assertEqual(payload["SuccessPolicy"], "AllWorkers")
        self.assertEqual(payload["Envs"], {"EXAMPLE": "1"})
        self.assertEqual(payload["JobSpecs"][0]["EcsSpec"], "fixture.ecs")
        self.assertEqual(payload["JobSpecs"][0]["RestartPolicy"], "Never")
        self.assertEqual(payload["JobSpecs"][0]["ResourceConfig"]["GPUType"], "PPU")
        self.assertEqual(payload["UserVpc"]["ExtendedCIDRs"], ["10.0.0.0/8"])
        self.assertNotIn("DataSourceType", payload["DataSources"][0])
        self.assertEqual(set(payload["Settings"]), {
            "Driver", "EnableRDMA", "AllocateAllRDMADevices", "EnableErrorMonitoringInAIMaster",
            "ErrorMonitoringArgs", "EnableSanityCheck", "SanityCheckArgs", "JobReservedMinutes",
            "JobReservedPolicy", "Shell", "Tags",
        })
        self.assertFalse(self.calls())
        self.assertFalse((self.root / "attempt").exists())
        del self.config["pod_gpu_type"]
        self.config.update(dry_run=False, server_dry_run=True)
        result = self.invoke("submit", **self.submission())
        self.assertTrue(result["server_dry_run"], result)
        self.assertNotIn("server-fixture-secret", json.dumps(result))
        self.assertIs(self.calls()[0][1]["DryRun"], True)
        self.assertNotIn("ResourceConfig", self.calls()[0][1]["JobSpecs"][0])
        self.assertFalse((self.root / "attempt").exists())
        self.config["server_dry_run"] = False
        result = self.invoke("submit", **self.submission())
        self.assertEqual(result["job_id"], "dlc-new")
        self.assertIn("PRIVATE", result["warning"])
        lookup = self.calls()[1][1]
        self.assertEqual(lookup["start_time"], "1970-01-01T00:00:00Z")
        self.assertIs(lookup["show_own"], False)

    def test_failed_pod_first_and_event_enrichment(self):
        self.enable_sdk(job={
            "Status": "Failed", "ReasonCode": "JobFailed", "ReasonMessage": "training stopped",
            "Pods": [{"PodId": "master-0"}, {"PodId": "worker-2", "Status": "Error", "PodUid": "failed"}],
        }, job_events=["job event"], pod_events=["pod event"])
        result = self.invoke("probe", active_attempts=[{"task_id": "task", "job_id": "dlc-test"}])
        self.assertEqual(self.calls()[1][1][1], "worker-2")
        log = result["attempts"]["task"]["log_tail"]
        for value in ("JobFailed", "training stopped", "job event", "pod event"):
            self.assertIn(value, log)


    def test_limits_traversal_and_symlinks(self):
        source = self.root / "source"
        source.mkdir()
        (source / "first").write_bytes(b"first")
        (source / "last").write_bytes(b"last")
        outside = self.base / "outside"
        outside.mkdir()
        for gateway in (False, True):
            if gateway:
                self.enable_gateway()
            with self.subTest(gateway=gateway):
                target = self.base / f"target-{gateway}"
                result = self.invoke("pull", source="source", destination=str(target), max_mb=0.000005)
                self.assertFalse(result["ok"], result)
                self.assertIn("byte limit", result["error"])
                self.assertFalse(target.exists())
                result = self.invoke("relay_push", source=str(source), destination="limited", max_bytes=5)
                self.assertFalse(result["ok"], result)
                self.assertFalse((self.root / "limited").exists())
                result = self.invoke("pull", source="../outside", destination=str(target))
                self.assertFalse(result["ok"])
                (source / "escape").symlink_to(outside, target_is_directory=True)
                result = self.invoke("pull", source="source", destination=str(target))
                self.assertFalse(result["ok"])
                self.assertFalse(target.exists())
                (source / "escape").unlink()
                target.mkdir()
                (target / "first").symlink_to(outside / "first")
                result = self.invoke("pull", source="source", destination=str(target))
                self.assertFalse(result["ok"])
                self.assertFalse((outside / "first").exists())

    def test_install_tree_validates_and_stages_every_file_before_replacing(self):
        for failure in ("directory", "symlink", "staging"):
            with self.subTest(failure=failure):
                stage, dest = self.base / f"stage-{failure}", self.root / failure
                stage.mkdir()
                dest.mkdir()
                (stage / "0" / "nested").mkdir(parents=True)
                (stage / "0" / "nested" / "new").write_text("new")
                (stage / "1").write_text("new-1")
                (stage / "2").write_text("new-2")
                (dest / "1").write_text("old-1")
                if failure == "directory":
                    (dest / "2").mkdir()
                elif failure == "symlink":
                    (dest / "2").symlink_to(dest / "1")

                open_file = os.open

                def open_or_fail(name, flags, *args, **kwargs):
                    if failure == "staging" and str(name).startswith(".batch-cli-"):
                        staged_names.append(name)
                        if len(staged_names) == 3:
                            raise FileExistsError("staging collision")
                    return open_file(name, flags, *args, **kwargs)

                staged_names = []
                with patch("pai_lib.transfer.os.open", side_effect=open_or_fail), \
                        patch("pai_lib.transfer.os.replace", wraps=os.replace) as replace:
                    with self.assertRaises(FileExistsError if failure == "staging" else ValueError):
                        install_tree(stage, self.root, dest)
                replace.assert_not_called()
                self.assertEqual((dest / "1").read_text(), "old-1")
                expected = ["1"] if failure == "staging" else ["1", "2"]
                self.assertEqual(sorted(item.name for item in dest.iterdir()), expected)

    def test_install_tree_rolls_back_replacement_and_backup_failures(self):
        for failure in ("replace", "backup", "replace with copy backups"):
            with self.subTest(failure=failure):
                stage, dest = self.base / f"stage-{failure}", self.root / failure
                stage.mkdir()
                dest.mkdir()
                for name in ("0", "1", "2"):
                    (stage / name).write_text(f"new-{name}")
                for name in ("1", "2"):
                    (dest / name).write_text(f"old-{name}")
                (dest / "1").chmod(0o640)
                replace_file, link = os.replace, os.link
                error = OSError(errno.EIO, "commit failed")

                def replace_or_fail(source, target, **kwargs):
                    if target == "2":
                        self.assertEqual((dest / "0").read_text(), "new-0")
                        self.assertEqual((dest / "1").read_text(), "new-1")
                        raise error
                    return replace_file(source, target, **kwargs)

                def link_or_fail(source, target, **kwargs):
                    if failure == "replace with copy backups":
                        raise OSError(errno.ENOTSUP, "hardlinks unavailable")
                    if failure == "backup" and source == "2":
                        self.assertEqual((dest / "1").read_text(), "new-1")
                        raise error
                    return link(source, target, **kwargs)

                with patch("pai_lib.transfer.os.replace", side_effect=replace_or_fail), \
                        patch("pai_lib.transfer.os.link", side_effect=link_or_fail):
                    with self.assertRaises(OSError) as raised:
                        install_tree(stage, self.root, dest)
                self.assertIs(raised.exception, error)
                self.assertEqual((dest / "1").read_text(), "old-1")
                self.assertEqual((dest / "1").stat().st_mode & 0o777, 0o640)
                self.assertEqual((dest / "2").read_text(), "old-2")
                self.assertEqual(sorted(item.name for item in dest.iterdir()), ["1", "2"])

    def test_install_tree_removes_created_directories_when_open_fails(self):
        stage = self.base / "stage"
        stage.mkdir()
        root = self.root / "new-root"
        open_file = os.open

        def open_or_fail(name, flags, *args, **kwargs):
            if name == "blocked":
                raise PermissionError("cannot open new directory")
            return open_file(name, flags, *args, **kwargs)

        with patch("pai_lib.transfer.os.open", side_effect=open_or_fail), \
                patch("pai_lib.transfer.os.replace", wraps=os.replace) as replace:
            with self.assertRaisesRegex(PermissionError, "cannot open new directory"):
                install_tree(stage, root, root / "blocked")
        replace.assert_not_called()
        self.assertEqual(list(self.root.iterdir()), [])

    def test_install_transfer_rolls_back_first_endpoint_when_second_fails(self):
        stage = self.base / "stage"
        stage.mkdir()
        (stage / "file").write_text("new")
        remote = self.root / "remote"
        remote.write_text("old")
        second = self.base / "another" / "nested" / "replica"
        replace_file = os.replace

        def replace_or_fail(source, target, **kwargs):
            if target == second.name:
                self.assertEqual(remote.read_text(), "new")
                raise OSError(errno.EIO, "second endpoint failed")
            return replace_file(source, target, **kwargs)

        with patch("pai_lib.transfer.os.replace", side_effect=replace_or_fail):
            with self.assertRaisesRegex(OSError, "second endpoint failed"):
                install_transfer(stage, (self.root, remote), {"file": True, "stage": str(second)}, remote=True)
        self.assertEqual(remote.read_text(), "old")
        self.assertEqual(list(self.root.iterdir()), [remote])
        self.assertFalse(second.parent.parent.exists())

    def test_transfer_rollback_preserves_concurrent_replacement_and_retains_backup(self):
        stage = self.base / "stage"
        stage.mkdir()
        (stage / "file").write_text("first")
        target, replica = self.root / "a", self.base / "b"
        target.write_text("old")
        concurrent = self.root / "concurrent"
        concurrent.write_text("second")
        replace_file = os.replace
        failure = OSError(errno.EIO, "second endpoint failed")

        def replace_or_fail(source, name, **kwargs):
            if name == replica.name:
                self.assertEqual(target.read_text(), "first")
                replace_file(concurrent, target)
                raise failure
            return replace_file(source, name, **kwargs)

        with patch("pai_lib.transfer.fcntl.flock", side_effect=OSError(errno.ENOTSUP, "flock unavailable")), \
                patch("pai_lib.transfer.os.replace", side_effect=replace_or_fail):
            with self.assertRaisesRegex(RuntimeError, "second endpoint failed.*rollback conflict for .*/a") as raised:
                install_transfer(stage, (self.root, target), {"file": True, "stage": str(replica)}, remote=True)
        self.assertIs(raised.exception.__cause__, failure)
        self.assertEqual(target.read_text(), "second")
        backup, = self.root.glob(".batch-cli-backup-*")
        self.assertEqual(backup.read_text(), "old")
        self.assertIn(f"retained backup {backup}", str(raised.exception))
        self.assertFalse(replica.exists())

    def test_rollback_reports_failed_restore_and_continues_restoring_other_files(self):
        stage, dest = self.base / "stage", self.root / "target"
        stage.mkdir()
        dest.mkdir()
        for name in ("a", "b", "c"):
            (stage / name).write_text(f"new-{name}")
            (dest / name).write_text(f"old-{name}")
        replace_file = os.replace
        failure = OSError(errno.EIO, "commit c failed")
        restored = []

        def replace_or_fail(source, name, **kwargs):
            if name == "c":
                raise failure
            if source.startswith(".batch-cli-backup-"):
                restored.append(name)
                if name == "b":
                    raise OSError(errno.EACCES, "restore denied")
            return replace_file(source, name, **kwargs)

        with patch("pai_lib.transfer.os.replace", side_effect=replace_or_fail):
            with self.assertRaisesRegex(RuntimeError, "commit c failed.*could not roll back .*/b.*restore denied") as raised:
                install_tree(stage, self.root, dest)
        self.assertIs(raised.exception.__cause__, failure)
        self.assertEqual(restored, ["b", "a"])
        self.assertEqual([(dest / name).read_text() for name in ("a", "b", "c")], ["old-a", "new-b", "old-c"])
        backup, = dest.glob(".batch-cli-*")
        self.assertIn(f"retained backup {backup}", str(raised.exception))
        self.assertEqual(backup.read_text(), "old-b")

    def test_concurrent_multi_endpoint_transfers_lock_directory_inodes_in_the_same_order(self):
        roots = [self.root / "a", self.root / "b"]
        stages = [self.base / "stage-a", self.base / "stage-b"]
        for root, stage in zip(roots, stages):
            root.mkdir()
            stage.mkdir()
            (stage / "file").write_text(stage.name)
        identities = sorted((info.st_dev, info.st_ino) for info in (root.stat() for root in roots))
        flock = fcntl.flock
        first_locked, second_waiting, resume = Event(), Event(), Event()
        attempts = [[], []]

        def record_locks(index, fd, flags):
            self.assertEqual(flags, fcntl.LOCK_EX)
            info = os.fstat(fd)
            attempts[index].append((info.st_dev, info.st_ino))
            if index == 1 and len(attempts[1]) == 1:
                second_waiting.set()
            deadline = monotonic() + 5
            while True:
                try:
                    flock(fd, flags | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if monotonic() >= deadline:
                        raise TimeoutError("directory lock order caused a deadlock") from None
                    Event().wait(0.01)
            if index == 0 and len(attempts[0]) == 1:
                first_locked.set()
                self.assertTrue(resume.wait(5))

        worker = local()

        def transfer(index):
            worker.index = index
            first, second = roots[index], roots[1 - index]
            install_transfer(stages[index], (first, first / "file"),
                             {"file": True, "stage": str(second / "file")}, remote=True)

        with patch("pai_lib.transfer.fcntl.flock", side_effect=lambda fd, flags: record_locks(worker.index, fd, flags)), \
                ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(transfer, 0)
            try:
                self.assertTrue(first_locked.wait(5))
                second = pool.submit(transfer, 1)
                self.assertTrue(second_waiting.wait(5))
            finally:
                resume.set()
            first.result(timeout=6)
            second.result(timeout=6)
        self.assertEqual(attempts, [identities, identities])
        self.assertEqual([(root / "file").read_text() for root in roots], ["stage-b", "stage-b"])

    def test_install_tree_bounds_directory_contexts_and_cleans_up_mid_tree_failure(self):
        stage = self.base / "stage"
        stage.mkdir()
        names = [f"dir-{index:03}" for index in range(120)]
        for name in names:
            (stage / name).mkdir()
            (stage / name / "file").write_text(name)
        active = peak = 0

        @contextmanager
        def count_directories(*args, **kwargs):
            nonlocal active, peak
            with directory_at(*args, **kwargs) as fd:
                active += 1
                peak = max(peak, active)
                try:
                    yield fd
                finally:
                    active -= 1

        dest = self.root / "dest"
        with patch("pai_lib.transfer.directory_at", side_effect=count_directories):
            install_tree(stage, self.root, dest)
            self.assertEqual([(dest / name / "file").read_text() for name in names], names)
            for name in names:
                (stage / name / "file").write_text(f"changed-{name}")
            new_dir = stage / "dir-000-new"
            new_dir.mkdir()
            (new_dir / "file").touch()
            replace_file = os.replace
            replacements = 0

            def fail_mid_tree(source, name, **kwargs):
                nonlocal replacements
                if not source.startswith(".batch-cli-backup-"):
                    replacements += 1
                    if replacements == 60:
                        raise OSError(errno.EIO, "mid-tree commit failed")
                return replace_file(source, name, **kwargs)

            with patch("pai_lib.transfer.os.replace", side_effect=fail_mid_tree):
                with self.assertRaisesRegex(OSError, "mid-tree commit failed"):
                    install_tree(stage, self.root, dest)
        self.assertLessEqual(peak, 10)
        self.assertEqual(active, 0)
        self.assertFalse((dest / new_dir.name).exists())
        self.assertFalse(list(dest.glob("*/.batch-cli-*")))
        self.assertEqual([(dest / name / "file").read_text() for name in names], names)

    def test_install_tree_rejects_destination_subdirectory_swapped_before_commit(self):
        stage, dest = self.base / "stage", self.root / "dest"
        (stage / "nested").mkdir(parents=True)
        (dest / "nested").mkdir(parents=True)
        (stage / "nested" / "file").write_text("new")
        (stage / "a").write_text("new-a")
        (dest / "a").write_text("old-a")
        displaced = self.root / "displaced"
        replace_file = os.replace

        def swap_directory(source, target, **kwargs):
            if target == "a" and not source.startswith(".batch-cli-backup-"):
                (dest / "nested").rename(displaced)
                (dest / "nested").mkdir()
                (dest / "nested" / "file").write_text("other")
            return replace_file(source, target, **kwargs)

        with patch("pai_lib.transfer.os.replace", side_effect=swap_directory):
            with self.assertRaisesRegex(OSError, "Destination directory changed during transfer.*nested") as raised:
                install_tree(stage, self.root, dest)
        self.assertEqual(raised.exception.errno, errno.ESTALE)
        self.assertEqual((dest / "nested" / "file").read_text(), "other")
        self.assertEqual((dest / "a").read_text(), "old-a")

    def test_transfer_rejects_archive_path_traversal_links_and_missing_trailer(self):
        spec = {"max_bytes": None, "excludes": []}
        for name, file_type, add_trailer, error in [
            ("../bad", tarfile.REGTYPE, True, "Unsafe archive path"),
            ("file", tarfile.SYMTYPE, True, "Unsupported archive member"),
            ("file", tarfile.LNKTYPE, True, "Unsupported archive member"),
            ("file", tarfile.REGTYPE, False, "transfer trailer"),
        ]:
            with self.subTest(name=name, file_type=file_type, add_trailer=add_trailer):
                stream = io.BytesIO()
                with tarfile.open(fileobj=stream, mode="w") as archive:
                    member = tarfile.TarInfo(name)
                    member.type = file_type
                    member.linkname = "../outside"
                    archive.addfile(member)
                    if add_trailer:
                        member = tarfile.TarInfo(TRANSFER_END)
                        member.type = TRANSFER_END_TYPE
                        archive.addfile(member)
                stream.seek(0)
                with tempfile.TemporaryDirectory() as stage, self.assertRaisesRegex(
                    (ValueError, tarfile.ReadError), error
                ):
                    unpack_tree(stream, Path(stage), spec)


if __name__ == "__main__":
    unittest.main()
