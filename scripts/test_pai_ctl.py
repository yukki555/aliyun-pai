"""Operator CLI and gateway subprocess tests."""

from contextlib import redirect_stderr
from datetime import datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

import pai_ctl
import test_pai_dlc_adapter as fixtures
from pai_lib import __version__, cli as operator, client, gateway, host, ops, profiles
from pai_lib.common import map_dlc_status, response
from pai_lib.profiles import find_agents_md, infer_region_id, resolve_config, resolve_gateway_from_agents_md


EXTRA_SDK = '''
from mock_sdk import Client as DLC, Model, RuntimeOptions, SimpleNamespace

open_api_util_models = SimpleNamespace(Config=Model)

class Client(DLC):
    def list_quotas_with_options(self, request, headers, runtime):
        assert request.fields["workspace_ids"] == "workspace"
        assert request.fields["quota_ids"] == "resource"
        assert request.fields["verbose"] is True
        result = self.reply("list_quotas", request.fields, headers, runtime, {"Quotas": [
            {"QuotaId": "other"}, {"QuotaId": "resource", "QuotaDetails": {
                "NodeStatistics": {"EmptyNodeNum": 2}}}]})
        if self.scenario().get("forbidden"):
            raise RuntimeError("403 RAMForbidden")
        return result

    def list_nodes_with_options(self, request, headers, runtime):
        scenario = self.scenario()
        if scenario.get("nodes_error"):
            raise RuntimeError(scenario["nodes_error"])
        return self.reply("list_nodes", request.fields, headers, runtime, {"Nodes": scenario.get("nodes", [])})

    def list_instances_with_options(self, request, headers, runtime):
        return self.reply("list_instances", request.fields, headers, runtime, {"Instances": [{
            "InstanceId": "dsw-1", "InstanceName": "Notebook", "Status": "Running",
            "EcsSpec": "fixture", "Mounts": ["/data"], "PrivateIp": "10.0.0.1"}]})

    def get_instance_with_options(self, instance_id, request, headers, runtime):
        return self.reply("get_instance", [instance_id, request.fields], headers, runtime,
                          {"InstanceId": instance_id, "AccessIp": "10.0.0.2"})
'''


class OperatorTest(unittest.TestCase):
    def setUp(self):
        environment = mock.patch.dict(os.environ, {"PAI_PROFILES_FILE": ""})
        environment.start()
        self.addCleanup(environment.stop)
        fixture = fixtures.AdapterTest()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.enable_sdk(
            jobs=[{"JobId": "dlc-test", "DisplayName": "fixture", "Status": "Succeeded", "Priority": 3}],
            inventory={"Running": [{"JobId": "dlc-test", "PodCount": 2}]},
            job={"JobId": "dlc-test", "DisplayName": "fixture", "Priority": 3, "UserCommand": "echo fixture",
                 "Envs": {"TEST_TOKEN": "opaque-operator-token"}, "JobSpecs": [
                     {"Type": "Worker", "Image": "fixture", "PodCount": 1, "PodId": "drop-me"}],
                 "Pods": [{"PodId": "worker-1"}, {"PodId": "master-0"},
                          {"PodId": "worker-2", "Status": "Failed"}]},
            job_events=["job event"], pod_events=["pod event"],
        )
        self.fixture = fixture
        self.base = fixture.base
        self.root = fixture.root
        sdk = Path(fixture.config["sdk_paths"][0])
        (sdk / "extra_sdk.py").write_text(EXTRA_SDK)
        for package, names in (
            ("alibabacloud_paistudio20220112", "ListQuotasRequest = ListNodesRequest"),
            ("alibabacloud_pai_dsw20220101", "ListInstancesRequest = GetInstanceRequest"),
        ):
            directory = sdk / package
            directory.mkdir()
            (directory / "__init__.py").touch()
            (directory / "models.py").write_text(f"from mock_sdk import Model\n{names} = Model\n")
            (directory / "client.py").write_text("from extra_sdk import Client, open_api_util_models, RuntimeOptions\n")
        self.config = self.base / "operator.json"
        self.config.write_text(json.dumps({**fixture.config, "region_id": "cn-hangzhou", "work_root": str(self.root)}))

    def cli(self, *args, mode="json", gateway=False, success=True):
        command = [sys.executable, "-B", pai_ctl.__file__, "--config", str(self.config), "--format", mode]
        if gateway:
            self.fixture.enable_gateway()
            command += ["--gateway", "operator@gateway.invalid", "--gateway-port", "2222",
                        "--gateway-python", sys.executable, "--sdk-path", self.fixture.config["sdk_paths"][0]]
        completed = subprocess.run([*command, *args], capture_output=True, text=True,
                                   env=self.fixture.environ, timeout=10)
        self.assertEqual(completed.returncode, 0 if success else 1, completed.stdout + completed.stderr)
        self.assertNotIn("opaque-operator-token", completed.stdout + completed.stderr)
        return json.loads(completed.stdout) if mode == "json" else completed.stdout

    def test_operator_commands_in_both_formats_and_execution_modes(self):
        source = self.root / "source"
        source.mkdir()
        (source / "file").write_text("snapshot")
        (source / "obsolete.pyc").touch()
        work = ["--name", "planned", "--cmd", "echo ok", "--image", "fixture", "--priority", "7",
                "--max-minutes", "3", "--pods", "2", "--gpu", "8", "--cpu", "12",
                "--memory", "8Gi", "--shm", "4Gi"]
        for gateway in (False, True):
            for mode in ("json", "table"):
                with self.subTest(gateway=gateway, mode=mode):
                    tag = f"{gateway}-{mode}"
                    intent = self.root / f"intent-{tag}"
                    dest = self.root / f"snapshot-{tag}"
                    cases = [
                        (["quota"], "occupied_pods", "occupied pods"),
                        (["dsw", "--status", "Running"], "instances", "Notebook"),
                        (["dsw", "--instance-id", "dsw-1"], "instance", "10.0.0.2"),
                        (["jobs", "--show-own", "--status", "All", "--limit", "1"], "jobs", "dlc-test"),
                        (["inspect", "dlc-test", "--export-template"], "template", "UserCommand"),
                        (["events", "dlc-test", "--pod", "master-0", "--max-events", "2"], "pod_events", "pod event"),
                        (["logs", "dlc-test", "--max-lines", "10", "--container", "trainer"], "logs", "worker-2"),
                        (["plan", *work], "request_preview", "JobMaxRunningTimeMinutes"),
                        (["submit", "--dry-run", *work], "dry_run", "dryrun-pai-ctl-planned"),
                        (["submit", "--server-dry-run", *work], "server_dry_run", "server-dryrun-pai-ctl-planned"),
                        (["reconcile", "--display-name", "fixture", "--intent-file", str(intent)], "found", "dlc-test"),
                        (["stop", "dlc-test"], "job_id", "dlc-test"),
                        (["mounts", "--paths", str(source)], "mounts", "writable"),
                        (["snapshot", "--src", str(source), "--dst", str(dest)], "destination", str(dest)),
                    ]
                    for args, key, table_text in cases:
                        output = self.cli(*args, mode=mode, gateway=gateway)
                        if mode == "json":
                            self.assertTrue(output["ok"])
                            self.assertIn(key, output)
                            if key == "logs":
                                self.assertEqual([row["pod_id"] for row in output[key]], ["worker-2", "master-0"])
                            if key == "template":
                                self.assertNotIn("JobId", output[key])
                                self.assertNotIn("PodId", output[key]["JobSpecs"][0])
                                self.assertEqual(output["summary"]["Priority"], 3)
                            if key == "jobs":
                                self.assertEqual(output["summary"][0]["Priority"], 3)
                        else:
                            self.assertIn(table_text, output)
                            if key == "jobs":
                                self.assertIn("JobId\tStatus\tPriority\tDisplayName", output)
                                self.assertIn("dlc-test\tSucceeded\t3\tfixture", output)
                            if key == "template":
                                self.assertIn("Priority\t3", output.splitlines())
                    self.assertEqual(json.loads(intent.read_text())["job_id"], "dlc-test")
                    self.assertEqual((dest / "file").read_text(), "snapshot")
                    self.assertFalse((dest / "obsolete.pyc").exists())
        self.assertFalse((self.root / ".pai-ctl").exists())
        log_calls = [entry for entry in self.fixture.calls() if entry[0] == "get_pod_logs"]
        self.assertTrue(log_calls)
        self.assertTrue(all(entry[1][2].get("containers") == "trainer" for entry in log_calls))

    def test_quota_reports_node_availability_in_both_formats_and_execution_modes(self):
        scenario = self.fixture.scenario_file
        scenario.write_text(json.dumps({**json.loads(scenario.read_text()), "nodes": fixtures.hangzhou_nodes()}))
        self.config.write_text(json.dumps({**json.loads(self.config.read_text()), "pod_gpu": 16}))
        for gateway in (False, True):
            with self.subTest(gateway=gateway):
                result = self.cli("quota", gateway=gateway)
                self.assertEqual(result["occupied_pods"], 2)
                self.assertEqual(result["quotas"][0]["QuotaId"], "resource")
                self.assertIsNone(result["warning"])
                self.assertEqual(result["node_summary"], {
                    "total_nodes": 44, "ready_nodes": 43, "unready_nodes": 1, "gpu_empty_nodes": 3,
                    "total_gpu": 688, "available_gpu": 66, "available_gpu_exact": 66.5, "pod_gpu": 16,
                    "total_pods": 43, "schedulable_pods": 3,
                })
                self.assertEqual(result["node_gpu_availability"], [
                    {"available_gpu": gpu, "nodes": count}
                    for gpu, count in ((16, 3), (10, 1), (6, 1), (2, 1), (0, 37))
                ])
                table = self.cli("quota", mode="table", gateway=gateway)
                self.assertIn("occupied pods\t2", table)
                self.assertIn("node summary\t", table)
                self.assertIn("node_gpu_availability\navailable_gpu\tnodes\n16\t3\n10\t1\n6\t1\n2\t1\n0\t37", table)
        node_calls = [entry[1:] for entry in self.fixture.calls() if entry[0] == "list_nodes"]
        self.assertEqual(node_calls, [[{"quota_id": "resource", "verbose": True,
                                        "page_number": 1, "page_size": 100}, [False, 1]]] * 4)

    def test_quota_reports_queue_head_and_blocking_in_both_formats(self):
        scenario_file = self.fixture.scenario_file
        scenario = json.loads(scenario_file.read_text())
        scenario["nodes"] = fixtures.hangzhou_nodes()
        self.config.write_text(json.dumps({**json.loads(self.config.read_text()), "pod_gpu": 16}))
        for pods, blocked in ((4, True), (3, False)):
            with self.subTest(pods=pods):
                scenario["inventory"]["Queuing"] = [
                    {"JobId": "external-head", "Status": "Queuing", "ResourceId": "resource",
                     "PodCount": pods, "Priority": 5},
                ]
                scenario_file.write_text(json.dumps(scenario))
                result = self.cli("quota", gateway=blocked)
                self.assertEqual(result["node_summary"]["schedulable_pods"], 3)
                queue = result["queue_status"]
                self.assertEqual(queue["queued_jobs_total"], 1)
                self.assertEqual(queue["external_queued_jobs"], 1)
                self.assertEqual(queue["queue_head_job_id"], "external-head")
                self.assertEqual(queue["queue_head_pods"], pods)
                self.assertIs(queue["queue_head_blocked"], blocked)
                table = self.cli("quota", mode="table", gateway=blocked)
                self.assertIn("node summary\t", table)
                self.assertIn("node_gpu_availability", table)
                self.assertIn(f"queue status\nqueued_jobs_total\t1\nexternal_queued_jobs\t1", table)
                self.assertIn(f"queue_head_blocked\t{json.dumps(blocked)}", table)
                self.assertIn("queue_head_job_id\texternal-head", table)
                self.assertIn(f"queue_head_pods\t{pods}", table)
                if blocked:
                    self.assertIn("3 physical pods idle", queue["queue_warning"])
                    self.assertIn(f"queue_warning\t{queue['queue_warning']}", table)
                else:
                    self.assertIsNone(queue["queue_warning"])
                    self.assertNotIn("queue_warning", table)

    def test_quota_keeps_quota_warnings_when_node_probe_is_unavailable(self):
        scenario_file = self.fixture.scenario_file
        scenario = json.loads(scenario_file.read_text())
        for nodes_error, forbidden, warning in (
            ("403 RAMForbidden", False, None),
            ("403 RAMForbidden", True, "ListQuotas unavailable: 403 RAMForbidden"),
            ("timed out", False, "ListNodes failed: timed out"),
            ("timed out", True, "ListQuotas unavailable: 403 RAMForbidden | ListNodes failed: timed out"),
        ):
            with self.subTest(nodes_error=nodes_error, forbidden=forbidden):
                scenario_file.write_text(json.dumps({**scenario, "nodes_error": nodes_error, "forbidden": forbidden}))
                result = self.cli("quota")
                self.assertEqual(result["occupied_pods"], 2)
                self.assertEqual(result["warning"], warning)
                self.assertNotIn("node_summary", result)
                self.assertNotIn("node_gpu_availability", result)
        scenario_file.write_text(json.dumps({**scenario, "forbidden": True, "nodes": fixtures.hangzhou_nodes()}))
        result = self.cli("quota")
        self.assertEqual(result["node_summary"]["available_gpu"], 66)
        self.assertEqual(result["warning"], "ListQuotas unavailable: 403 RAMForbidden")

        sdk = Path(self.fixture.config["sdk_paths"][0])
        model_file = sdk / "alibabacloud_paistudio20220112" / "models.py"
        model_file.write_text("from mock_sdk import Model as ListQuotasRequest\n")
        scenario_file.write_text(json.dumps(scenario))
        result = self.cli("quota")
        self.assertEqual(result["occupied_pods"], 2)
        self.assertIsNone(result["warning"])
        self.assertNotIn("node_summary", result)
        self.assertNotIn("node_gpu_availability", result)

    def test_403_missing_studio_and_snapshot_overwrite(self):
        scenario = self.fixture.scenario_file
        scenario.write_text(json.dumps({**json.loads(scenario.read_text()), "forbidden": True}))
        result = self.cli("quota")
        self.assertEqual(result["occupied_pods"], 2)
        self.assertIn("403", result["warning"])
        sdk = Path(self.fixture.config["sdk_paths"][0])
        (sdk / "alibabacloud_paistudio20220112").rename(sdk / "disabled_studio")
        result = self.cli("quota")
        self.assertEqual(result["occupied_pods"], 2)
        self.assertIn("ListQuotas unavailable", result["warning"])
        src, dst = self.root / "src", self.root / "dst"
        src.mkdir()
        dst.mkdir()
        (src / "new").touch()
        (dst / "old").touch()
        args = ("snapshot", "--src", str(src), "--dst", str(dst))
        self.cli(*args, success=False)
        self.assertTrue((dst / "old").exists())
        self.cli(*args, "--overwrite")
        self.assertEqual([path.name for path in dst.iterdir()], ["new"])
        (src / "link").symlink_to(dst / "new")
        self.cli(*args, "--overwrite", success=False)
        self.assertTrue((dst / "new").exists())

    def test_quota_reports_unknown_pods_and_preserves_list_quotas_warning(self):
        scenario_file = self.fixture.scenario_file
        scenario = json.loads(scenario_file.read_text())
        scenario["inventory"] = {"Running": [{"JobId": "dlc-test"}]}
        scenario["job"] = {}
        for forbidden in (False, True):
            with self.subTest(forbidden=forbidden):
                scenario_file.write_text(json.dumps({**scenario, "forbidden": forbidden}))
                result = self.cli("quota")
                self.assertIsNone(result["occupied_pods"])
                self.assertIn("Active DLC job pod count is unknown", result["warning"])
                self.assertEqual("ListQuotas unavailable" in result["warning"], forbidden)
                if forbidden:
                    self.assertIn("403", result["warning"])
        detail = [entry[1] for entry in self.fixture.calls() if entry[0] == "get_job"]
        self.assertEqual(detail, ["dlc-test", "dlc-test"])
        table = self.cli("quota", mode="table")
        self.assertIn("occupied pods\tunknown", table)
        self.assertIn("Active DLC job pod count is unknown", table)

    def test_quota_counts_dequeuing_jobs_and_handles_malformed_rows(self):
        scenario_file = self.fixture.scenario_file
        scenario = json.loads(scenario_file.read_text())
        scenario["inventory"] = {"Dequeuing": [{"JobId": "dequeuing-job", "PodCount": 4}]}
        scenario_file.write_text(json.dumps(scenario))
        self.assertEqual(self.cli("quota")["occupied_pods"], 4)
        self.assertIn("occupied pods\t4", self.cli("quota", mode="table"))
        for malformed in (None, {"PodCount": 4}):
            with self.subTest(row=malformed):
                scenario["inventory"]["Dequeuing"].append(malformed)
                scenario_file.write_text(json.dumps(scenario))
                self.assertIsNone(self.cli("quota")["occupied_pods"])
                scenario["inventory"]["Dequeuing"].pop()

    def test_profile_resolution_and_job_file(self):
        self.assertEqual(resolve_config({"image": "chosen"}), {"image": "chosen"})
        system_pythons = ["/usr/local/bin/python3", "/opt/conda/bin/python", "/usr/bin/python3", "python3"]
        for profile, region in (("hangzhou-ppu", "cn-hangzhou"), ("shanghai-l20z", "cn-shanghai"),
                                ("ulanqab-a100", "cn-wulanchabu")):
            config = resolve_config({"profile": profile})
            self.assertEqual(config["region_id"], region)
            self.assertEqual(infer_region_id({"endpoint": config["endpoint"]}), region)
            vpc = resolve_config({"profile": profile, "gateway_ssh_target": "gateway.invalid"})
            for field, prefix in (("endpoint", "pai-dlc"), ("dsw_endpoint", "pai-dsw"),
                                  ("paistudio_endpoint", "pai")):
                self.assertEqual(config[field], f"{prefix}.{region}.aliyuncs.com")
                self.assertEqual(vpc[field], f"{prefix}-vpc.{region}.aliyuncs.com")
            for field in ("workspace_id", "resource_id", "image", "default_data_sources",
                          "extra_ro_mounts", "user_vpc", "data_sources"):
                self.assertNotIn(field, config)
            self.assertEqual(config["gateway_python_candidates"], system_pythons)
        with self.assertRaisesRegex(ValueError, "Unknown PAI profile"):
            resolve_config({"profile": "missing"})

        data = {"MountPath": "/mnt/data", "Uri": "oss://example-data/", "MountAccess": "RO"}
        artifacts = {"MountPath": "/mnt/artifacts/", "Uri": "oss://example-artifacts/", "MountAccess": "RO"}
        settings = {
            "workspace_id": "example-workspace", "resource_id": "example-quota",
            "image": "registry.example.invalid/training:fixture",
            "default_data_sources": [data],
            "extra_ro_mounts": [{**data, "MountPath": "/mnt/data/"}, artifacts, artifacts],
            "user_vpc": {"VpcId": "vpc-fixture", "SwitchId": "vsw-fixture", "SecurityGroupId": "sg-fixture"},
            "default_host_paths": [str(self.root)],
            "gateway_python_candidates": [sys.executable, "python3", sys.executable],
            "gateway_python": None,
        }
        overlay = self.base / "profiles.json"
        overlay.write_text(json.dumps({"profiles": {"hangzhou-ppu": settings, "Example-Training": {
            **settings, "region_id": "cn-hangzhou", "endpoint": "pai-dlc.cn-hangzhou.aliyuncs.com",
            "agents_md_label": "Training Cluster",
        }}, "aliases": {"training": "Example-Training"}}))
        effective = resolve_config({"profile": "hz", "profiles_file": str(overlay), "with_all_mounts": True})
        self.assertEqual(effective["data_sources"], [data, artifacts])
        self.assertEqual(effective["gateway_python"], "auto")
        self.assertEqual(effective["gateway_python_candidates"],
                         list(dict.fromkeys([sys.executable, "python3", *system_pythons])))
        with mock.patch.dict(os.environ, {"PAI_PROFILES_FILE": str(overlay)}):
            for alias in ("training", "example-training"):
                self.assertEqual(resolve_config({"profile": alias})["profile"], "Example-Training")

        agents = self.base / "AGENTS.md"
        agents.write_text("Training Cluster: ssh training.invalid -p 2222\n")
        self.assertEqual(resolve_gateway_from_agents_md("training", agents, profiles_file=overlay),
                         {"gateway_ssh_target": "training.invalid", "gateway_ssh_port": 2222,
                          "agents_file": str(agents), "gateway_candidates": [{
                              "gateway_ssh_target": "training.invalid", "gateway_ssh_port": 2222,
                              "label": "Training Cluster", "agents_file": str(agents),
                          }]})
        self.config.write_text(json.dumps({"sdk_paths": self.fixture.config["sdk_paths"],
                                           "work_root": str(self.root)}))
        job_file = self.base / "job.json"
        job_file.write_text(json.dumps({"name": "from-file", "cmd": "true", "config": {"priority": 3}}))
        plan = ["plan", "--job-file", str(job_file), "--priority", "5", "--with-all-mounts"]
        self.fixture.environ["MOCK_REMOTE_PROFILES_FILE"] = str(self.base / "missing-remote-profiles.json")
        for args, use_gateway in (
            (["--profiles-file", str(overlay), "--profile", "hz", *plan], False),
            (["--profile", "training", *plan, "--profiles-file", str(overlay)], True),
        ):
            with self.subTest(gateway=use_gateway):
                payload = self.cli(*args, gateway=use_gateway)["request_preview"]
                self.assertEqual(payload["DisplayName"], "from-file")
                self.assertEqual(payload["Priority"], 5)
                self.assertEqual(payload["WorkspaceId"], settings["workspace_id"])
                self.assertEqual(payload["ResourceId"], settings["resource_id"])
                self.assertEqual(payload["JobSpecs"][0]["Image"], settings["image"])
                self.assertEqual(payload["DataSources"], [data, artifacts])
                self.assertEqual(payload["UserVpc"], settings["user_vpc"])
        self.fixture.environ["PAI_PROFILES_FILE"] = str(overlay)
        self.assertEqual(self.cli(*plan, "--profile", "training")["request_preview"]["DataSources"],
                         [data, artifacts])

        args = operator.parser().parse_args(["overview", "--profiles", "training,example-training,hz",
                                            "--profiles-file", str(overlay), "--gateway", "fixture.invalid"])
        with mock.patch.object(operator, "run_ctl_gateway", return_value=response()) as invoke:
            overview = operator._load_and_execute(args)
        self.assertEqual([row["profile"] for row in overview["clusters"]], ["Example-Training", "hangzhou-ppu"])
        for call in invoke.call_args_list:
            sent, command, _ = call.args
            self.assertEqual(command, "overview")
            self.assertEqual(sent["profiles_file"], "")
            for key in ("workspace_id", "resource_id", "image", "default_data_sources", "extra_ro_mounts",
                        "user_vpc", "default_host_paths"):
                self.assertEqual(sent[key], settings[key])
            self.assertEqual(sent["data_sources"], [data])
            self.assertEqual(sent["gateway_python_candidates"][:2], [sys.executable, "python3"])

    def test_profile_overlay_discovery_and_validation(self):
        workspace = self.base / "workspace"
        child = workspace / "child"
        child.mkdir(parents=True)
        (workspace / "AGENTS.md").touch()
        user_overlay = self.base / "user-profiles.json"
        user_overlay.write_text(json.dumps({"profiles": {"example": {"workspace_id": "user", "image": "fixture"}},
                                            "aliases": {"EX": "example"}}))
        workspace_overlay = workspace / "aliyun-pai.local.json"
        workspace_overlay.write_text(json.dumps({"example": {"workspace_id": "workspace"}}))
        with mock.patch.object(profiles, "DEFAULT_LOCAL_PROFILES_PATH", user_overlay), mock.patch.dict(os.environ):
            os.environ.pop("PAI_PROFILES_FILE", None)
            os.environ.pop("PAI_AGENTS_MD", None)
            merged, aliases = profiles.load_profiles(start_dir=child)
            self.assertEqual(aliases["ex"], "example")
            self.assertEqual(merged["example"], {"workspace_id": "workspace", "image": "fixture",
                                                 "gateway_python": "auto", "gateway_python_candidates":
                                                 merged["hangzhou-ppu"]["gateway_python_candidates"]})
            os.environ["PAI_PROFILES_FILE"] = str(user_overlay)
            self.assertEqual(profiles.load_profiles(start_dir=child)[0]["example"]["workspace_id"], "user")
            self.assertNotIn("example", profiles.load_profiles("", start_dir=child)[0])
            self.assertEqual(profiles.load_profiles(workspace_overlay, start_dir=child)[0]["example"]["workspace_id"],
                             "workspace")
            os.environ["PAI_PROFILES_FILE"] = "  "
            self.assertNotIn("example", profiles.load_profiles(start_dir=child)[0])
        with self.assertRaises(FileNotFoundError):
            profiles.load_profiles(self.base / "missing.json")
        for invalid in ("[", "[]", '{"profiles":{"example":null}}'):
            workspace_overlay.write_text(invalid)
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "Invalid PAI profiles file"):
                profiles.load_profiles(workspace_overlay)

    def test_global_flags_after_subcommand_and_profile_aliases(self):
        for alias, profile in ((" hz ", "hangzhou-ppu"), ("WLCB", "ulanqab-a100"), ("sh", "shanghai-l20z")):
            with self.subTest(alias=alias):
                self.assertEqual(resolve_config({"profile": alias})["profile"], profile)
        quota = self.cli("quota", "--profile", "hz", "--format", "json")
        self.assertEqual(quota["quota_summary"][0]["QuotaId"], "resource")
        self.assertIn("job", self.cli("inspect", "dlc-test", "-f", "json"))
        self.assertEqual(self.cli("jobs", "-p", "hz", "--status", "Active")["count"], 1)
        args = operator.parser().parse_args(["--sdk-path", "first", "inspect", "--sdk-path",
                                            "second", "--job-id", "job"])
        self.assertEqual((args.sdk_path, args.sub_sdk_path), (["first"], ["second"]))

    def test_agents_file_search_and_gateway_precedence(self):
        self.fixture.enable_gateway()
        parent = self.base / "workspace"
        child = parent / "child"
        child.mkdir(parents=True)
        (child / "AGENTS.md").write_text("Unrelated instructions")
        agents = parent / "AGENTS.md"
        agents.write_text("hangzhou-8ppu: ssh -p 1024 operator@gateway.invalid\n"
                          "Ulanqab: ssh operator@second.invalid -p 2000\n"
                          "上海：ssh sh.invalid\n")
        self.assertEqual(find_agents_md(start_dir=child), child / "AGENTS.md")
        for profile, label, host, port in (("hz", "hangzhou-8ppu", "operator@gateway.invalid", 1024),
                                           ("wlcb", "Ulanqab", "operator@second.invalid", 2000),
                                           ("sh", "上海", "sh.invalid", 22)):
            primary = {"gateway_ssh_target": host, "gateway_ssh_port": port, "agents_file": str(agents)}
            self.assertEqual(resolve_gateway_from_agents_md(profile, start_dir=child, profiles_file=""), {
                **primary, "gateway_candidates": [{**primary, "label": label}],
            })
        with mock.patch.dict(os.environ, {"PAI_AGENTS_MD": str(agents)}):
            self.assertEqual(find_agents_md(start_dir=child), agents)
        sdk_dir = self.fixture.config["sdk_paths"][0]
        self.assertTrue(self.cli("inspect", "--profile", "hz", "--gateway", "auto", "--agents-file", str(agents),
                                 "--gateway-python", sys.executable, "--sdk-path", sdk_dir, "--job-id", "dlc-test")["ok"])
        config = json.loads(self.config.read_text())
        missing = self.base / "missing.md"
        self.assertTrue(self.cli("inspect", "dlc-test", "-p", "hz", "--agents-file", str(missing))["ok"])
        self.assertEqual(operator._prepare_config({**config, "profile": "hz"}, "host", []),
                         resolve_config({**config, "profile": "hz"}))
        with mock.patch.object(operator.importlib.util, "find_spec", return_value=None):
            selected = operator._prepare_config({"profile": "hz", "agents_file": str(agents)}, "inspect", [])
            self.assertEqual(selected["gateway_ssh_port"], 1024)
            selected = operator._prepare_config({"profile": "hz", "agents_file": str(agents)}, "inspect",
                                                ["/remote-only-sdk"])
            self.assertEqual(selected["gateway_sdk_paths"], ["/remote-only-sdk"])
            with self.assertRaisesRegex(ValueError, "--gateway root@<IP>"):
                operator._prepare_config({"profile": "hz", "agents_file": str(missing)}, "inspect", [])
        pinned = operator._prepare_config({"profile": "hz", "gateway_ssh_target": "pinned.invalid",
                                           "gateway_candidates": selected["gateway_candidates"]}, "inspect", [])
        self.assertEqual(pinned["gateway_ssh_target"], "pinned.invalid")
        self.assertNotIn("gateway_candidates", pinned)
        agents.write_text("Hangzhou-8PPU: ssh -p 65536 host.invalid\n")
        with self.assertRaisesRegex(ValueError, "65535"):
            resolve_gateway_from_agents_md("hz", agents)

    def test_job_id_forms_and_validation(self):
        for command in ("inspect", "events", "logs", "stop", "wait", "triage"):
            with self.subTest(command=command):
                self.assertTrue(self.cli(command, "--job-id", "dlc-test")["ok"])
                self.assertTrue(self.cli(command, "dlc-test")["ok"])
                self.assertIn("Conflicting job IDs", self.cli(command, "first", "--job-id", "second",
                                                              success=False)["error"])
                self.assertIn("A job ID is required", self.cli(command, success=False)["error"])

    def test_update_in_both_formats_and_execution_modes(self):
        for gateway in (False, True):
            for mode in ("json", "table"):
                with self.subTest(gateway=gateway, mode=mode):
                    job_args = ["--job-id", "dlc-test"] if gateway else ["dlc-test"]
                    priority = 9 if mode == "json" else 1
                    output = self.cli("update", *job_args, "--priority", str(priority),
                                      "--accessibility", "pRiVaTe", "--description", "",
                                      mode=mode, gateway=gateway)
                    if mode == "json":
                        self.assertTrue(output["ok"])
                        self.assertEqual(output["job_id"], "dlc-test")
                        self.assertEqual(output["request_id"], "request-update")
                        self.assertEqual(output["updated"], {"Priority": priority, "Accessibility": "PRIVATE",
                                                             "Description": ""})
                        self.assertEqual(output["summary"]["Priority"], priority)
                        self.assertEqual(output["job"]["Description"], "")
                        self.assertNotIn("warnings", output)
                    else:
                        self.assertIn("request id\trequest-update", output.splitlines())
                        self.assertIn(f"Priority\t{priority}", output.splitlines())
                        self.assertIn('"Accessibility": "PRIVATE"', output)
                        self.assertNotIn("\njob\t", output)
                    self.assertEqual(self.fixture.calls()[-2:], [
                        ["update_job", ["dlc-test", {"priority": priority, "accessibility": "PRIVATE",
                                                     "description": ""}], [False, 1]],
                        ["get_job", "dlc-test", [False, 1]],
                    ])
        full = self.cli("update", "dlc-test", "--description", "updated", "--full", mode="table")
        self.assertIn("\njob\t", full)
        self.assertEqual(self.fixture.calls()[-2][1], ["dlc-test", {"description": "updated"}])

    def test_update_rejects_invalid_arguments_before_transport_or_sdk(self):
        with mock.patch.object(operator, "_prepare_config") as prepare, \
                mock.patch.object(operator, "DLC") as sdk, \
                mock.patch.object(operator, "run_ctl_gateway") as gateway:
            for flags, message in (((), "At least one update option"),
                                   (("--job-id", "other", "--priority", "1"), "Conflicting job IDs")):
                with self.subTest(flags=flags), self.assertRaisesRegex(ValueError, message):
                    operator._load_and_execute(operator.parser().parse_args(["update", "dlc-test", *flags]))
            for flags in (("--priority", "0"), ("--priority", "10"), ("--priority", "1.5"),
                          ("--accessibility", "shared")):
                with self.subTest(flags=flags), redirect_stderr(io.StringIO()) as stderr:
                    with self.assertRaises(SystemExit) as raised:
                        operator.main(["update", "dlc-test", *flags])
                    self.assertEqual(raised.exception.code, 2)
                    self.assertIn(flags[0], stderr.getvalue())
            prepare.assert_not_called()
            sdk.assert_not_called()
            gateway.assert_not_called()

    def test_update_reports_post_update_get_mismatch(self):
        self.update_scenario(update_mismatch="Priority")
        result = self.cli("update", "dlc-test", "--priority", "6", "--accessibility", "private")
        self.assertTrue(result["ok"])
        self.assertEqual(result["updated"], {"Priority": 6, "Accessibility": "PRIVATE"})
        self.assertEqual(result["summary"]["Priority"], 3)
        self.assertEqual(result["job"]["Accessibility"], "PRIVATE")
        self.assertEqual(len(result["warnings"]), 1)
        self.assertRegex(result["warnings"][0], "UpdateJob succeeded.*GetJob.*Priority")

    def test_update_reports_sanitized_post_update_get_failure(self):
        self.update_scenario(post_update_get_error='job read failed with AccessKeySecret="verification-secret"')
        result = self.cli("update", "--job-id", "dlc-test", "--priority", "6", gateway=True)
        self.assertTrue(result["ok"])
        self.assertEqual(result["request_id"], "request-update")
        self.assertEqual(result["updated"], {"Priority": 6})
        self.assertNotIn("summary", result)
        self.assertNotIn("job", result)
        self.assertEqual(len(result["warnings"]), 1)
        self.assertRegex(result["warnings"][0], "UpdateJob succeeded.*GetJob verification failed.*job read failed")
        self.assertNotIn("verification-secret", result["warnings"][0])
        self.assertIn("[REDACTED]", result["warnings"][0])
        self.assertEqual([action for action, _, _ in self.fixture.calls()], ["update_job", "get_job"])

    def test_jobs_filters_deduplicate_sort_and_limit(self):
        inventory = {
            "Running": [
                {"JobId": "dlc-old", "DisplayName": "training old", "Username": "MI", "RequestGPU": 8,
                 "GmtCreateTime": "2026-11-29T22:00:00Z"},
                {"JobId": "dlc-good", "DisplayName": "Training", "Username": "MEI", "RequestGPU": "16",
                 "GmtCreateTime": "2026-11-30T01:00:00Z", "RawExtraColumn": {"nested": "data"}},
                {"JobId": "dlc-cpu", "DisplayName": "training cpu", "UserId": "mei", "RequestGPU": 0,
                 "GmtCreateTime": "2026-11-30T00:00:00Z"},
            ],
            "Queuing": [
                {"JobId": "dlc-q", "DisplayName": "training q", "UserId": "mei",
                 "JobSpecs": [{"PodCount": 2, "ResourceConfig": {"GPU": "4"}}],
                 "GmtCreateTime": "2026-11-30T08:01:00+08:00"},
                {"JobId": "dlc-good"},
                {"JobId": "dlc-other", "DisplayName": "other", "UserId": "mei", "RequestGPU": 16,
                 "GmtCreateTime": "2026-11-30T02:01:00Z"},
                {"JobId": "dlc-user", "DisplayName": "training", "UserId": "someone", "RequestGPU": 16,
                 "GmtCreateTime": "2026-11-30T02:01:00Z"},
            ],
        }
        self.update_scenario(inventory=inventory)
        args = ("jobs", "--status", "running,Queuing,Running", "--name", "training", "--user", "mEi",
                "--gpu-min", "4", "--since", "2026-11-30")
        result = self.cli(*args)
        self.assertEqual([row["JobId"] for row in result["jobs"]], ["dlc-good", "dlc-q"])
        self.assertEqual(result["count"], 2)
        self.assertEqual(result["summary"][1]["Pods"], 2)
        self.assertEqual(self.cli(*args, "--limit", "1")["count"], 1)
        self.assertNotIn("RawExtraColumn", self.cli(*args, mode="table"))
        self.assertIn("RawExtraColumn", self.cli(*args, "--full", mode="table"))
        self.assertIn("Invalid DLC status", self.cli("jobs", "--status", "Running,bogus", success=False)["error"])

    def update_scenario(self, **overrides):
        scenario = json.loads(self.fixture.scenario_file.read_text())
        scenario.update(overrides)
        self.fixture.scenario_file.write_text(json.dumps(scenario))

    def test_export_round_trips_all_supported_job_file_shapes(self):
        template = {
            "DisplayName": "exported-job", "WorkspaceId": "workspace", "ResourceId": "resource",
            "UserCommand": "echo exported", "Priority": 4, "Settings": {"EnableRDMA": True, "Driver": "fixture"},
            "UserVpc": {"VpcId": "vpc-fixture", "ExtendedCidrs": ["172.16.0.0/20"], "ApiOnly": "ignored"},
            "DataSources": [{"MountPath": "/mnt/data", "Uri": "oss://dataset/"}],
            "JobSpecs": [{"Type": "Worker", "Image": "fixture", "PodCount": "2",
                          "ResourceConfig": {"GPU": "4", "CPU": "8", "Memory": "8Gi"}}],
        }
        self.update_scenario(job=template)
        exported = self.cli("inspect", "--job-id", "dlc-test", "--export-template")
        self.assertEqual(exported["template"]["UserVpc"],
                         {"VpcId": "vpc-fixture", "ExtendedCIDRs": ["172.16.0.0/20"]})
        self.assertEqual(exported["job_file"]["config"]["pod_gpu"], 4)
        self.assertEqual(exported["job_file"]["rendered_cmd"], "echo exported")
        raw = {**template, "UserVpc": {key: value for key, value in template["UserVpc"].items() if key != "ApiOnly"}}
        for data in (raw, exported, exported["job_file"]):
            with self.subTest(keys=list(data)):
                job_file = self.base / "exported.json"
                job_file.write_text(json.dumps(data))
                payload = self.cli("plan", "--job-file", str(job_file), gateway=True)["request_preview"]
                self.assertEqual(payload["Settings"]["Driver"], "fixture")
                self.assertEqual(payload["UserVpc"], exported["template"]["UserVpc"])
                self.assertEqual(payload["JobSpecs"][0]["ResourceConfig"], template["JobSpecs"][0]["ResourceConfig"])
                self.assertEqual(payload["DataSources"], template["DataSources"])
                self.assertIn("echo exported", payload["UserCommand"])

    def test_export_and_plan_from_lingjun_job_with_blank_optional_fields(self):
        source = {"MountPath": "/mnt/data", "Uri": "oss://dataset/", "EnableCache": False}
        vpc = {"VpcId": "vpc-fixture", "ExtendedCIDRs": ["172.16.0.0/20"]}
        job = {
            "JobId": "dlc-test", "DisplayName": "lingjun-job", "UserCommand": "echo lingjun", "Accessibility": "PUBLIC",
            "Description": "", "SchedulingStrategy": " \t", "SuccessPolicy": "", "Priority": "",
            "JobMaxRunningTimeMinutes": " ", "Envs": {},
            "JobSpecs": [{"Type": "Worker", "Image": "fixture", "PodCount": "", "EcsSpec": "",
                          "RestartPolicy": "", "ResourceConfig": {"GPU": 0, "CPU": "", "GPUType": ""}}],
            "Settings": {"Shell": "", "Driver": " ", "Tags": {}, "EnableRDMA": False, "JobReservedMinutes": 0},
            "DataSources": [{**source, "DataSourceId": ""}, {"DataSourceId": " "}],
            "UserVpc": {"VpcId": vpc["VpcId"], "DefaultRoute": "", "ExtendedCIDRs": "",
                        "ExtendedCidrs": vpc["ExtendedCIDRs"]},
        }
        self.update_scenario(job=job)
        exported = self.cli("inspect", "dlc-test", "--export-template")
        template = exported["template"]
        self.assertEqual(set(template), {"DisplayName", "UserCommand", "Accessibility", "JobSpecs", "Settings",
                                         "DataSources", "UserVpc"})
        self.assertEqual(template["JobSpecs"], [{"Type": "Worker", "Image": "fixture", "ResourceConfig": {"GPU": 0}}])
        self.assertEqual(template["Settings"], {"EnableRDMA": False, "JobReservedMinutes": 0})
        self.assertEqual(template["DataSources"], [source])
        self.assertEqual(template["UserVpc"], vpc)
        expected = {"accessibility": "PUBLIC", "pod_type": "Worker", "image": "fixture", "pod_gpu": 0, "enable_rdma": False,
                    "job_reserved_minutes": 0, "data_sources": [source], "user_vpc": vpc}
        self.assertEqual(exported["job_file"]["config"], expected)
        self.assertEqual(ops.template_to_job_request(job)["config"], expected)
        for data_sources in ([], {}, " \t", [{"DataSourceId": ""}]):
            with self.subTest(data_sources=data_sources):
                self.assertNotIn("DataSources", operator._template({"DataSources": data_sources}))
                self.assertEqual(ops.template_to_job_request({"DataSources": data_sources}), {"config": {}})

        job_file = self.base / "lingjun.json"
        job_file.write_text(json.dumps(job))
        for options in (("--from-job", "dlc-test"), ("--job-file", str(job_file))):
            with self.subTest(option=options[0]):
                payload = self.cli("plan", *options)["request_preview"]
                self.assertEqual(payload["JobSpecs"], [{"Type": "Worker", "Image": "fixture", "PodCount": 1,
                                                       "ResourceConfig": {"GPU": "0", "CPU": "1", "Memory": "1Gi"}}])
                self.assertEqual(payload["DataSources"], [source])
                self.assertEqual(payload["UserVpc"], vpc)
                self.assertIn("echo lingjun", payload["UserCommand"])

    def test_profile_inheritance_across_overlays_resolves_aliases_and_copies_defaults(self):
        user = self.base / "user-profiles.json"
        agents = self.base / "AGENTS.md"
        agents.touch()
        local = self.base / "aliyun-pai.local.json"
        user.write_text(json.dumps({
            "profiles": {
                "worker": {"extends": "mid-alias", "image": "worker-image", "workspace_id": None,
                           "gateway_python_candidates": ["/worker/python", "/usr/bin/python3"]},
                "middle": {"extends": "hz", "workspace_id": "test-workspace", "resource_id": "test-quota",
                           "gateway_python_candidates": ["/middle/python"],
                           "user_vpc": {"VpcId": "vpc-parent"},
                           "default_data_sources": [{"MountPath": "/data"}]},
            },
        }))
        local.write_text(json.dumps({
            "aliases": {"mid-alias": "middle"},
            "profiles": {"worker": {"pod_gpu": 8, "gateway_python_candidates": ["/local/python", "/worker/python"]}},
        }))
        with mock.patch.object(profiles, "DEFAULT_LOCAL_PROFILES_PATH", user), mock.patch.dict(os.environ):
            os.environ.pop("PAI_PROFILES_FILE", None)
            os.environ.pop("PAI_AGENTS_MD", None)
            loaded, _ = profiles.load_profiles(start_dir=self.base)
        child = loaded["worker"]
        self.assertNotIn("extends", child)
        self.assertEqual(child["workspace_id"], "test-workspace")
        self.assertEqual(child["resource_id"], "test-quota")
        self.assertEqual(child["image"], "worker-image")
        self.assertEqual(child["pod_gpu"], 8)
        self.assertEqual(child["job_max_running_time_minutes"], 60)
        self.assertEqual(child["endpoint"], "pai-dlc.cn-hangzhou.aliyuncs.com")
        self.assertEqual(child["paistudio_endpoint"], "pai.cn-hangzhou.aliyuncs.com")
        self.assertEqual(child["dsw_endpoint"], "pai-dsw.cn-hangzhou.aliyuncs.com")
        self.assertEqual(child["gateway_python_candidates"][:4],
                         ["/local/python", "/worker/python", "/usr/bin/python3", "/middle/python"])
        self.assertEqual(len(child["gateway_python_candidates"]), len(set(child["gateway_python_candidates"])))
        child["user_vpc"]["VpcId"] = "edited"
        child["default_data_sources"][0]["MountPath"] = "/edited"
        child["default_host_paths"].append("/edited")
        self.assertEqual(loaded["middle"]["user_vpc"], {"VpcId": "vpc-parent"})
        self.assertEqual(loaded["middle"]["default_data_sources"], [{"MountPath": "/data"}])
        self.assertNotIn("/edited", loaded["hangzhou-ppu"]["default_host_paths"])

    def test_inheritance_and_gateway_label_validation(self):
        overlay = self.base / "profile-errors.json"
        for entries, error in (
                ({"a": {"extends": "b"}, "b": {"extends": "a"}}, "cycle.*a -> b -> a"),
                ({"a": {"extends": "missing"}}, "unknown parent 'missing'"),
                ({"a": {"agents_md_label": []}}, "agents_md_label.*non-empty"),
                ({"a": {"agents_md_label": ["valid", 2]}}, "agents_md_label.*string")):
            with self.subTest(entries=entries), self.assertRaisesRegex(ValueError, error):
                overlay.write_text(json.dumps({"profiles": entries}))
                profiles.load_profiles(overlay)

    def test_default_hangzhou_gateway_candidates_are_ordered_and_unique(self):
        agents = self.base / "AGENTS.md"
        agents.write_text("OtherRegion: ssh ignored.invalid\n"
                          "Hangzhou-8PPU: ssh backup.invalid -p 2208\n"
                          "Hangzhou-8PPU: ssh duplicate.invalid\n"
                          "Hangzhou-Primary: ssh -p 99999 invalid.invalid\n"
                          "Hangzhou-Primary: ssh first.invalid\n"
                          "Hangzhou-Primary: ssh duplicate.invalid -p 22\n"
                          "Hangzhou-8PPU: ssh duplicate.invalid -p 2222\n")
        result = resolve_gateway_from_agents_md("hz", agents, profiles_file="")
        self.assertEqual(result["gateway_ssh_target"], "first.invalid")
        self.assertEqual(result["gateway_ssh_port"], 22)
        self.assertEqual(result["gateway_candidates"], [
            {"gateway_ssh_target": host, "gateway_ssh_port": port, "label": label, "agents_file": str(agents)}
            for host, port, label in (("first.invalid", 22, "Hangzhou-Primary"),
                                      ("duplicate.invalid", 22, "Hangzhou-Primary"),
                                      ("backup.invalid", 2208, "Hangzhou-8PPU"),
                                      ("duplicate.invalid", 2222, "Hangzhou-8PPU"))
        ])

    def test_gateway_label_priority_across_agents_files(self):
        child_dir = self.base / "child"
        child_dir.mkdir()
        child = child_dir / "AGENTS.md"
        parent = self.base / "AGENTS.md"
        overlay = self.base / "profiles.json"
        overlay.write_text(json.dumps({"profiles": {"hangzhou-ppu": {
            "agents_md_label": ["Hangzhou-Serving", "Hangzhou-Secondary", "Hangzhou", "hangzhou"],
            "off_limits_labels": ["hAnGzHoU-serving"],
        }}}))
        child.write_text("杭州：ssh local-label.invalid\n"
                         "hangzhou-ppu: ssh canonical.invalid\n"
                         "Hangzhou: ssh generic.invalid\n"
                         "Hangzhou-Secondary: ssh fallback.invalid -p 2208\n")
        for content, parent_candidates in (
                ("Hangzhou-Serving: ssh -p 2202 excluded.invalid\nHangzhou-Secondary: ssh parent.invalid\n", ["parent.invalid"]),
                ("Hangzhou-Serving: ssh -p 99999 invalid.invalid\n", []),
                ("", [])):
            with self.subTest(content=content), mock.patch.dict(os.environ):
                os.environ.pop("PAI_AGENTS_MD", None)
                parent.write_text(content)
                found = resolve_gateway_from_agents_md("hz", start_dir=child_dir, profiles_file=overlay)
                self.assertEqual((found["gateway_ssh_target"], found["gateway_ssh_port"]), ("fallback.invalid", 2208))
                candidates = [item["gateway_ssh_target"] for item in found["gateway_candidates"]]
                self.assertEqual(candidates, ["fallback.invalid", *parent_candidates,
                                              "generic.invalid", "canonical.invalid", "local-label.invalid"])
        for content, target in (
                ("hangzhou: ssh generic.invalid\nhangzhou-ppu: ssh canonical.invalid", "generic.invalid"),
                ("杭州：ssh local-label.invalid\nhangzhou-ppu: ssh canonical.invalid", "canonical.invalid"),
                ("杭州：ssh local-label.invalid", "local-label.invalid")):
            child.write_text(content)
            self.assertEqual(resolve_gateway_from_agents_md("hz", child, profiles_file=overlay)[
                "gateway_ssh_target"], target)

    def test_default_overview_includes_custom_profiles_in_overlay_order(self):
        overlay = self.base / "overview-profiles.json"
        overlay.write_text(json.dumps({"profiles": {
            "first": {"extends": "hz"},
            "hidden": {"extends": "hz", "include_in_overview": False},
            "second": {"extends": "wlcb", "include_in_overview": True},
        }}))
        args = operator.parser().parse_args(["overview", "--profiles-file", str(overlay),
                                            "--gateway", "fixture.invalid", "--profile", "hz"])
        with mock.patch.object(operator, "_dispatch", return_value={"ok": True}):
            overview = operator._load_and_execute(args)
        self.assertTrue(overview["ok"], overview)
        self.assertEqual([cluster["profile"] for cluster in overview["clusters"]],
                         ["hangzhou-ppu", "ulanqab-a100", "shanghai-l20z", "first", "second"])

    def test_submit_from_job_can_dry_run_offline_without_importing_sdk(self):
        config_path = self.base / "offline.json"
        config_path.write_text(json.dumps({
            "work_root": str(self.fixture.root), "workspace_id": "workspace", "resource_id": "resource", "image": "fixture",
        }))
        args = operator.parser().parse_args(["submit", "--config", str(config_path), "--profile", "hz", "--dry-run",
                                            "--from-job", "dlc-source", "--name", "offline", "--cmd", "true"])
        with mock.patch.object(operator, "DLC", side_effect=AssertionError("offline submit loaded SDK")):
            result = operator._load_and_execute(args)
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["request_preview"]["Settings"]["Tags"]["CloneFromJobID"], "dlc-source")

    def test_plan_and_submit_from_job_with_local_command_and_overrides(self):
        self.update_scenario(job={"DisplayName": "reference", "UserCommand": "echo original",
                                  "Envs": {"EXISTING": "kept", "OVERRIDE": "old"},
                                  "Settings": {"Tags": {"CloneFromJobID": "old-reference", "Keep": "tag"},
                                               "EnableRDMA": True, "EnableErrorMonitoringInAIMaster": True},
                                  "JobSpecs": [{"Type": "Worker", "Image": "clone-image", "PodCount": 2}]})
        script = self.base / "entry.sh"
        script.write_text("echo from-local-file\necho second-line")
        args = ("--from-job", "dlc-reference", "--name", "clone", "--cmd-file", str(script),
                "--env", "OVERRIDE=x=y", "--env", "EMPTY=", "--driver", "2.0.0", "--no-rdma", "--no-aimaster")
        for command, mode in (("plan", ()), ("submit", ("--dry-run",))):
            payload = self.cli(command, *mode, *args, gateway=True)["request_preview"]
            self.assertEqual(payload["JobSpecs"][0]["Image"], "clone-image")
            self.assertIn("echo from-local-file\necho second-line", payload["UserCommand"])
            self.assertEqual(payload["Envs"], {"EXISTING": "kept", "OVERRIDE": "x=y", "EMPTY": ""})
            for field in ("EnableRDMA", "EnableErrorMonitoringInAIMaster"):
                self.assertIs(payload["Settings"][field], False)
            self.assertEqual(payload["Settings"]["Driver"], "2.0.0")
            self.assertEqual(payload["Settings"]["Tags"], {"CloneFromJobID": "dlc-reference", "Keep": "tag"})
        self.assertIn("KEY=VALUE", self.cli("plan", "--env", "=broken", success=False)["error"])
        job_file = self.base / "tags.json"
        job_file.write_text(json.dumps({"config": {"tags": {"CloneFromJobID": "manual"}}}))
        payload = self.cli("plan", *args, "--job-file", str(job_file))["request_preview"]
        self.assertEqual(payload["Settings"]["Tags"]["CloneFromJobID"], "manual")
        result = subprocess.run([sys.executable, "-B", pai_ctl.__file__, "plan", "--config", str(self.config),
                                 "--cmd-file", "-", "--format", "json"], input="echo from-stdin",
                                env=self.fixture.environ, capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("echo from-stdin", json.loads(result.stdout)["request_preview"]["UserCommand"])

    def test_job_file_controls_transport_and_sdk_path_precedence(self):
        job_file = self.base / "transport-job.json"
        command = ["--sdk-path", "first", "plan", "--job-file", str(job_file), "--sdk-path", "second"]
        for field, target in (("gateway_ssh_target", "fixture.invalid"), ("python_bin", sys.executable)):
            with self.subTest(field=field):
                job_file.write_text(json.dumps({"rendered_cmd": "true", "config": {field: target}}))
                args = operator.parser().parse_args(command)
                with mock.patch.object(operator, "run_ctl_gateway", return_value=response()) as gateway, \
                        mock.patch.object(operator, "run_ctl_local", return_value=response()) as local:
                    self.assertTrue(operator._load_and_execute(args)["ok"])
                worker, path_key = (gateway, "gateway_sdk_paths") if field == "gateway_ssh_target" else (local, "sdk_paths")
                config, _, _ = worker.call_args.args
                self.assertEqual(config[field], target)
                self.assertEqual(config[path_key], ["first", "second"])

    def test_events_pod_uid_and_multiline_logs_with_pod_cap(self):
        self.update_scenario(job={"Pods": [{"PodId": "worker-2", "PodUid": "uid-2", "Status": "Failed"},
                                           {"PodId": "worker-3", "PodUid": "uid-3", "Status": "Failed"},
                                           {"PodId": "master-0", "PodUid": "master-uid"}]})
        self.assertTrue(self.cli("events", "--job-id", "dlc-test", "--pod", "worker-2")["ok"])
        request = [args[2] for action, args, _ in self.fixture.calls() if action == "get_pod_events"]
        self.assertEqual(request[0]["pod_uid"], "uid-2")
        table = self.cli("logs", "--job-id", "dlc-test", "--max-pods", "1", mode="table")
        self.assertIn("=== pod: worker-2 ===\npod log\n", table)
        self.assertNotIn("worker-3", table)
        self.assertNotIn(r"pod log\n", table)
        self.assertEqual(len(self.cli("logs", "dlc-test", "--all-pods", "--max-pods", "1")["logs"]), 3)

    def test_triage_single_gateway_session_and_diagnostic_warnings(self):
        self.update_scenario(job={"Pods": [{"PodId": "bad-pod", "PodUid": "uid-failed", "Status": "Failed"}]})
        self.fixture.enable_gateway()
        ssh = self.base / "ssh"
        trace = self.base / "ssh-calls"
        ssh.write_text(f"#!{sys.executable}\nopen({str(trace)!r}, 'a').write('ssh\\n')\n"
                       "import os, shlex, sys\n"
                       "print('Welcome to the gateway', flush=True)\n"
                       "argv = shlex.split(sys.argv[-1])\nos.execv(argv[0], argv)\n")
        args = [sys.executable, "-B", pai_ctl.__file__, "triage", "--job-id", "dlc-test", "--config", str(self.config),
                "--gateway", "operator@gateway.invalid", "--gateway-python", sys.executable, "--format", "json"]
        run = subprocess.run(args, env=self.fixture.environ, capture_output=True, text=True, timeout=10)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        result = json.loads(run.stdout)
        self.assertEqual(trace.read_text().splitlines(), ["ssh"])
        self.assertEqual(result["pod_id"], "bad-pod")
        self.assertEqual(result["pods"][0]["PodUid"], "uid-failed")
        self.assertEqual([action for action, _, _ in self.fixture.calls()],
                         ["get_job", "get_job_events", "get_pod_events", "get_pod_logs"])
        self.assertIn("=== pod: bad-pod ===\npod log", self.cli("triage", "dlc-test", mode="table", gateway=True))
        self.assertIn("pod event", self.cli("triage", "dlc-test", mode="table"))
        self.update_scenario(log_error=True)
        result = self.cli("triage", "dlc-test", "--max-pods", "1")
        self.assertEqual(result["logs"], [])
        self.assertIn("GetPodLogs failed for bad-pod", result["warnings"][0])

    def test_triage_table_shows_job_once_and_pod_before_events_and_logs(self):
        self.update_scenario(job={"JobId": "dlc-test", "Pods": [{"PodId": "bad-pod", "Status": "Failed"}]})
        lines = [line for line in self.cli("triage", "dlc-test", mode="table").splitlines() if line]
        self.assertEqual(lines.count("JobId\tdlc-test"), 1)
        self.assertFalse(any(line.startswith("job id\t") for line in lines))
        self.assertEqual(lines.count("pod id\tbad-pod"), 1)
        event_index = lines.index("pod events")
        self.assertEqual(lines[event_index - 1], "pod id\tbad-pod")
        self.assertLess(event_index, lines.index("=== pod: bad-pod ==="))

    def test_optional_sdk_missing_hints(self):
        paths = Path(self.fixture.config["sdk_paths"][0])
        for package in ("alibabacloud_pai_dsw20220101", "alibabacloud_paistudio20220112"):
            (paths / package).rename(paths / (package + "_disabled"))
        dsw = self.cli("dsw", success=False)
        self.assertIn("alibabacloud_pai_dsw20220101", dsw["error"])
        self.assertIn(sys.executable, dsw["error"])
        self.assertIn("alibabacloud_paistudio20220112", self.cli("quota")["warning"])

    def test_gateway_uses_vpc_endpoints_and_public_endpoint_opt_out(self):
        sdk = Path(self.fixture.config["sdk_paths"][0]) / "alibabacloud_pai_dlc20201203" / "client.py"
        trace = self.base / "sdk-endpoint"
        with sdk.open("a") as stream:
            stream.write(f"\nclass Client(Client):\n    def __init__(self, config):\n"
                         f"        open({str(trace)!r}, 'w').write(config.fields['endpoint'])\n"
                         "        super().__init__(config)\n")
        cfg = json.loads(self.config.read_text())
        del cfg["endpoint"]
        self.config.write_text(json.dumps(cfg))
        for args, expected in (
            ((), "pai-dlc-vpc.cn-hangzhou.aliyuncs.com"),
            (("--public-endpoint",), "pai-dlc.cn-hangzhou.aliyuncs.com"),
            (("--vpc",), "pai-dlc-vpc.cn-hangzhou.aliyuncs.com"),
        ):
            with self.subTest(args=args):
                self.assertTrue(self.cli("inspect", "dlc-test", "--profile", "hz", *args, gateway=True)["ok"])
                self.assertEqual(trace.read_text(), expected)

    def test_overview_parallel_profiles_isolate_errors(self):
        from threading import Barrier

        barrier = Barrier(2, timeout=2)
        agents = self.base / "overview-agents.md"
        agents.write_text("Hangzhou-8PPU: ssh healthy.invalid\nUlanqab: ssh -p 1024 failing.invalid\n")
        args = operator.parser().parse_args(["overview", "--profiles", "hz,wlcb", "--agents-file", str(agents),
                                            "--gateway", "auto", "--include-host", "--include-dsw", "--limit", "3"])

        def worker(config, command, options, *, timeout_s):
            self.assertEqual(command, "overview")
            self.assertTrue(options["include_host"] and options["include_dsw"])
            self.assertEqual(options["limit"], 3)
            barrier.wait()
            if config["profile"] == "ulanqab-a100":
                raise RuntimeError("simulated SSH failure")
            return response(occupied_pods=2, active_status_counts={"Running": 1}, active_jobs=[])

        with mock.patch.object(operator, "run_ctl_gateway", side_effect=worker) as invoke:
            result = operator._load_and_execute(args)
        self.assertEqual(invoke.call_count, 2)
        self.assertTrue(result["ok"])
        self.assertEqual([row["ok"] for row in result["clusters"]], [True, False])
        self.assertIn("simulated SSH failure", operator._table(result, "overview"))
        self.assertEqual(result["clusters"][1]["gateway_port"], 1024)

    def test_overview_include_host_table_separates_cluster_and_host_capacity(self):
        args = operator.parser().parse_args(["overview", "--config", str(self.config), "--profiles", "hz,wlcb",
                                             "--include-host"])

        def snapshot(config, command, options, timeout):
            self.assertEqual(command, "overview")
            self.assertTrue(options["include_host"])
            if config["profile"] == "ulanqab-a100":
                return response(node_summary={"available_gpu": 0, "gpu_empty_nodes": 0})
            return response(host={"accelerator": {"free_count": 3, "count": 8, "type": "GPU", "error": None,
                                                  "devices": []},
                                  "mounts": [], "processes": [], "tmux_sessions": [], "sdk_pythons": []})

        with mock.patch.object(operator, "_dispatch", side_effect=snapshot):
            result = operator._load_and_execute(args)
        self.assertTrue(result["ok"])
        self.assertNotIn("node_summary", result["clusters"][0])
        lines = operator._table(result, "overview").splitlines()
        start = lines.index("clusters") + 1
        header, first, second = lines[start:start + 3]
        self.assertEqual(header.split("\t")[3:5], ["FreeGPUs/Nodes", "HostFree"])
        self.assertEqual(first.split("\t")[3:5], ["?/?", "3/8 GPU"])
        self.assertEqual(second.split("\t")[3:5], ["0/0", "-"])
        self.assertNotIn("HostFree", operator._overview_lines(result["clusters"][1:])[2].split("\t"))

    def test_overview_worker_reuses_active_inventory(self):
        self.update_scenario(inventory={"Running": [{"JobId": "dlc-test", "PodCount": 2,
                                                     "Status": "Running", "RequestGPU": 16, "Priority": 3}]})
        result = self.cli("overview", "--profiles", "hz", "--limit", "1", "--include-dsw", gateway=True)
        cluster = result["clusters"][0]
        self.assertEqual(cluster["active_pods"], 2)
        self.assertEqual(cluster["active_gpus"], 16)
        self.assertEqual(cluster["active_jobs"][0]["JobId"], "dlc-test")
        self.assertEqual(cluster["active_jobs"][0]["Priority"], 3)
        self.assertIn("dlc-test\tRunning\t3\t", operator._table(result, "overview"))
        self.assertEqual(cluster["dsw"][0]["InstanceName"], "Notebook")
        self.assertEqual(cluster["active_status_counts"]["Running"], 1)
        statuses = [fields["status"] for action, fields, _ in self.fixture.calls() if action == "list_jobs"]
        self.assertEqual(statuses, ops.expand_statuses("Active"))


class GatewayTransportTest(unittest.TestCase):
    CONFIG = {"gateway_ssh_target": "operator@fixture.invalid", "gateway_ssh_port": 2222}
    AUTO_CONFIG = {**CONFIG, "gateway_candidates": [CONFIG, {
        "gateway_ssh_target": "operator@secondary.invalid", "gateway_ssh_port": 2208,
    }]}
    TRANSIENT = b"Connection closed by 192.0.2.10 port 22"

    def test_ssh_multiplexing_defaults_and_overrides(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.dict(os.environ, {}, clear=True):
            directory = Path(tmp) / "mux"
            with mock.patch.object(gateway, "Path", return_value=directory) as path_factory:
                command = gateway.ssh_command(self.CONFIG, "-")
                path_factory.assert_called_once_with(f"/tmp/pai-gw-{os.geteuid()}")
            digest = hashlib.sha256(b"operator@fixture.invalid:2222").hexdigest()[:16]
            self.assertEqual(command[7:-3], ["-o", "ServerAliveInterval=30", "-o", "ServerAliveCountMax=3",
                                             "-o", "ControlMaster=auto", "-o", "ControlPersist=120s",
                                             "-o", f"ControlPath={directory / digest}"])
            self.assertEqual(directory.stat().st_mode & 0o777, 0o700)
            self.assertEqual(command[-3:], ["--", "operator@fixture.invalid", "python3 -"])

            with mock.patch.dict(os.environ, {"PAI_SSH_MUX": "0"}):
                disabled = gateway.ssh_command(self.CONFIG, "-")
            self.assertEqual(disabled[7:-3], command[7:11])

            for override in ("controlMaster=no", "ControlPath=none"):
                with self.subTest(override=override):
                    options = [f"-o{override}", "-o", "ControlPersist=42s", "-oServerAliveInterval=9",
                               "-o", "ServerAliveCountMax=2"]
                    config = {**self.CONFIG, "gateway_ssh_options": options}
                    self.assertEqual(gateway.ssh_command(config, "-")[7:-3],
                                     ["-o", override, "-o", "ControlPersist=42s", "-o", "ServerAliveInterval=9",
                                      "-o", "ServerAliveCountMax=2"])
            config = {**self.CONFIG, "gateway_ssh_options": ["-oControlPersist=42s"]}
            with mock.patch.object(gateway, "Path", return_value=directory):
                command = gateway.ssh_command(config, "-")
            self.assertIn("ControlMaster=auto", command)
            self.assertIn("ControlPersist=42s", command)
            self.assertNotIn("ControlPersist=120s", command)

    @mock.patch.dict(os.environ, {"PAI_SSH_MUX": "1"})
    def test_mux_directory_must_be_private_and_owned(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "mux"
            with mock.patch.object(gateway, "Path", return_value=directory):
                directory.touch()
                self.assertIsNone(gateway._mux_socket_path(*gateway.gateway_address(self.CONFIG)))
                directory.unlink()
                directory.symlink_to(tmp, target_is_directory=True)
                self.assertIsNone(gateway._mux_socket_path(*gateway.gateway_address(self.CONFIG)))
                directory.unlink()
                directory.mkdir(mode=0o700)
                with mock.patch.object(gateway.os, "geteuid", return_value=directory.stat().st_uid + 1):
                    self.assertIsNone(gateway._mux_socket_path(*gateway.gateway_address(self.CONFIG)))
                directory.chmod(0o755)
                self.assertIsNone(gateway._mux_socket_path(*gateway.gateway_address(self.CONFIG)))

    @mock.patch.object(gateway, "_SSH_RETRY_DELAYS", (0.0, 0.0))
    def test_sdk_probe_and_lookup_retry_and_reset_stale_socket(self):
        failed = subprocess.CompletedProcess([], 255, b"", self.TRANSIENT)
        success = subprocess.CompletedProcess([], 0, b'{"ok":true}', b"")
        for action, failures in (("probe", 1), ("lookup", 2)):
            with self.subTest(action=action), tempfile.TemporaryDirectory() as tmp:
                socket_path = Path(tmp) / "stale"
                socket_path.touch()
                outcomes = [failed, subprocess.TimeoutExpired("ssh", 3)] + [failed] * (failures - 1) + [success]
                with mock.patch.object(gateway, "_mux_socket_path", return_value=socket_path), \
                        mock.patch.object(gateway.subprocess, "run", side_effect=outcomes) as run:
                    self.assertEqual(gateway.run_sdk_subprocess({"action": action, "config": self.CONFIG}),
                                     {"ok": True})
                self.assertEqual(run.call_count, failures + 2)
                self.assertEqual(run.call_args_list[1], mock.call(
                    ["ssh", "-o", "BatchMode=yes", "-o", f"ControlPath={socket_path}",
                     "-O", "exit", "--", self.CONFIG["gateway_ssh_target"]],
                    stdin=subprocess.DEVNULL, capture_output=True, timeout=3, check=False))
                self.assertFalse(socket_path.exists())
                self.assertEqual(run.call_args, run.call_args_list[0])

    @mock.patch.dict(os.environ, {"PAI_SSH_MUX": "0"})
    @mock.patch.object(gateway, "_SSH_RETRY_DELAYS", (0.0, 0.0))
    def test_sdk_does_not_retry_submits_rejections_or_other_worker_failures(self):
        cases = [("submit", 255, self.TRANSIENT), ("probe", 1, self.TRANSIENT),
                 ("probe", 255, b"unexpected error")]
        cases.extend(("probe", 255, self.TRANSIENT + b"\n" + rejection) for rejection in (
            b"Permission denied", b"Host key verification failed", b"Authentication failed",
            b"REMOTE HOST IDENTIFICATION HAS CHANGED"))
        for action, code, errors in cases:
            with self.subTest(action=action, code=code, errors=errors), \
                    mock.patch.object(gateway.subprocess, "run",
                                      return_value=subprocess.CompletedProcess([], code, b"", errors)) as run:
                with self.assertRaisesRegex(RuntimeError, f"Worker exited with {code}"):
                    gateway.run_sdk_subprocess({"action": action, "config": self.CONFIG})
                run.assert_called_once()

    @mock.patch.dict(os.environ, {"PAI_SSH_MUX": "0"})
    def test_auto_gateways_fail_over_on_connection_setup_failure(self):
        cases = (
            ("probe", gateway.run_sdk_subprocess, None, b""),
            ("submit", gateway.run_sdk_subprocess, 7,
             b"ssh: connect to host fixture.invalid port 2222: Connection refused"),
            ("cancel", gateway.run_sdk_subprocess, None,
             b"ssh: connect to host fixture.invalid port 2222: Operation timed out"),
            ("stop", None, None, b"kex_exchange_identification: Connection closed by remote host"),
        )
        success = subprocess.CompletedProcess([], 0, b'{"ok":true}', b"")
        for action, sdk_runner, connect_timeout, stderr in cases:
            config = {**self.AUTO_CONFIG}
            if connect_timeout:
                config["gateway_ssh_options"] = [f"-oConnectTimeout={connect_timeout}"]
            failed = subprocess.CompletedProcess([], 255, b"", stderr)
            with self.subTest(action=action), \
                    mock.patch.object(gateway.subprocess, "run", side_effect=[failed, success]) as run:
                result = (sdk_runner({"action": action, "config": config}) if sdk_runner
                          else gateway.run_ctl_gateway(config, action, {}))
                self.assertEqual(result, {"ok": True})
                commands = [call.args[0] for call in run.call_args_list]
                self.assertEqual([(cmd[-2], cmd[6]) for cmd in commands],
                                 [("operator@fixture.invalid", "2222"), ("operator@secondary.invalid", "2208")])
                self.assertEqual([cmd[4] for cmd in commands], [f"ConnectTimeout={connect_timeout or 5}"] * 2)
                self.assertEqual(run.call_args_list[0].kwargs["input"], run.call_args_list[1].kwargs["input"])

    @mock.patch.dict(os.environ, {"PAI_SSH_MUX": "0"})
    def test_auto_gateways_do_not_replay_remote_or_ambiguous_failures(self):
        for outcome, error in (
                (subprocess.CompletedProcess([], 1, b"", b"kex_exchange_identification: failed"), RuntimeError),
                (subprocess.CompletedProcess([], 255, b"", b"client_loop: send disconnect: Broken pipe"), RuntimeError),
                (subprocess.CompletedProcess([], 255, b"", b""), RuntimeError),
                (subprocess.CompletedProcess([], 255, b"worker output", b"banner exchange: failed"), RuntimeError),
                (subprocess.TimeoutExpired("ssh", 10), TimeoutError)):
            with self.subTest(outcome=outcome), \
                    mock.patch.object(gateway.subprocess, "run", side_effect=[outcome]) as run:
                with self.assertRaises(error):
                    gateway.run_ctl_gateway(self.AUTO_CONFIG, "stop", {}, timeout_s=10)
                run.assert_called_once()

    @mock.patch.dict(os.environ, {"PAI_SSH_MUX": "0"})
    @mock.patch.object(gateway, "_SSH_RETRY_DELAYS", (0.0, 0.0))
    def test_ctl_retries_allowlisted_commands_and_limits_attempts(self):
        failed = subprocess.CompletedProcess([], 255, b"", self.TRANSIENT)
        success = subprocess.CompletedProcess([], 0, b'{"ok":true}', b"")
        for command in ("quota", "overview"):
            with self.subTest(command=command), \
                    mock.patch.object(gateway.subprocess, "run", side_effect=[failed, success]) as run:
                self.assertEqual(gateway.run_ctl_gateway(self.CONFIG, command, {}), {"ok": True})
                self.assertEqual(run.call_count, 2)
        for command, attempts in (("submit", 1), ("quota", 3)):
            with self.subTest(command=command), \
                    mock.patch.object(gateway.subprocess, "run", return_value=failed) as run:
                with self.assertRaisesRegex(RuntimeError, "Worker exited with 255: Connection closed by"):
                    gateway.run_ctl_gateway(self.CONFIG, command, {})
                self.assertEqual(run.call_count, attempts)

    @mock.patch.dict(os.environ, {"PAI_SSH_MUX": "0"})
    @mock.patch.object(gateway, "_SSH_RETRY_DELAYS", (0.0, 0.0))
    def test_update_does_not_retry_transient_or_ambiguous_ssh_failures(self):
        for config, outcome, error in (
                (self.CONFIG, subprocess.CompletedProcess([], 255, b"", self.TRANSIENT), RuntimeError),
                (self.AUTO_CONFIG, subprocess.CompletedProcess([], 255, b"", b""), RuntimeError),
                (self.AUTO_CONFIG, subprocess.TimeoutExpired("ssh", 10), TimeoutError)):
            with self.subTest(outcome=outcome), \
                    mock.patch.object(gateway.subprocess, "run", side_effect=[outcome]) as run:
                with self.assertRaises(error):
                    gateway.run_ctl_gateway(config, "update", {"job_id": "dlc-test", "priority": 6},
                                            timeout_s=10)
                run.assert_called_once()

    def test_ssh_retries_share_timeout_and_preserve_last_error_when_backoff_does_not_fit(self):
        now = 0.0

        def attempt(*args, **kwargs):
            nonlocal now
            now += 0.4
            return subprocess.CompletedProcess([], 255, b"", self.TRANSIENT)

        def advance(delay):
            nonlocal now
            now += delay

        with mock.patch.object(gateway.subprocess, "run", side_effect=attempt) as run, \
                mock.patch.object(gateway.time, "monotonic", side_effect=lambda: now), \
                mock.patch.object(gateway.time, "sleep", side_effect=advance) as sleep:
            with self.assertRaisesRegex(RuntimeError, "Worker exited with 255: Connection closed by"):
                gateway._run_request(["ssh"], b"frame", 1.5, retry_ssh=True)
        self.assertEqual(run.call_count, 2)
        self.assertAlmostEqual(run.call_args_list[0].kwargs["timeout"], 1.5)
        self.assertAlmostEqual(run.call_args_list[1].kwargs["timeout"], 0.8)
        sleep.assert_called_once_with(0.3)


class OperationUnitTest(unittest.TestCase):
    def test_command_preview_joins_nonblank_lines_and_preserves_internal_spacing(self):
        command = " \techo  first  \r\n\t\n  echo second\n"
        self.assertEqual(ops.summarize_job({"UserCommand": command})["CommandPreview"],
                         "echo  first ; echo second")
        long_command = "x" * 115 + "\necho second"
        self.assertEqual(ops.summarize_job({"UserCommand": long_command})["CommandPreview"], "x" * 115 + " ; ec")

    def test_statuses_and_time_parsing(self):
        self.assertEqual(__version__, "2.1.0")
        for status in ("Restarting", "Failover", "SanityChecking"):
            self.assertEqual(map_dlc_status(status), ("running", True, None))
        for status in ("Preempted", "Timeout"):
            self.assertEqual(map_dlc_status(status), ("failed", False, 1))
        for status in ("Cancelled", "Canceled"):
            self.assertEqual(map_dlc_status(status), ("cancelled", False, 143))
        self.assertIsNone(ops.expand_statuses("All"))
        self.assertEqual(ops.expand_statuses("pending,timeout, Pending"), ["Pending", "Timeout"])
        now = datetime(2026, 11, 30, 12, tzinfo=timezone.utc)
        self.assertEqual(ops.parse_since("30m", now), "2026-11-30T11:30:00Z")
        self.assertEqual(ops.parse_since("2h", now), "2026-11-30T10:00:00Z")
        self.assertEqual(ops.parse_since("7d", now), "2026-11-23T12:00:00Z")
        self.assertEqual(ops.parse_since("2026-11-30T08:00:00+08:00"), "2026-11-30T00:00:00Z")
        with self.assertRaisesRegex(ValueError, "Invalid --since"):
            ops.parse_since("tomorrow")

    @mock.patch.dict(os.environ, {"PAI_PROFILES_FILE": ""})
    def test_endpoint_rewriting_nullable_config_and_quota_errors(self):
        source = {"MountPath": "/mnt/example", "Uri": "oss://example-data/"}
        config = resolve_config({"profile": "hz", "gateway_ssh_target": "gateway.invalid", "gateway_python": None,
                                 "data_sources": None, "with_all_mounts": True,
                                 "extra_ro_mounts": [source],
                                 "dsw_endpoint": "pai-dsw.cn-hangzhou.aliyuncs.com"})
        self.assertEqual(config["gateway_python"], "auto")
        self.assertEqual(config["data_sources"], [source])
        self.assertEqual(config["endpoint"], "pai-dlc-vpc.cn-hangzhou.aliyuncs.com")
        self.assertEqual(config["paistudio_endpoint"], "pai-vpc.cn-hangzhou.aliyuncs.com")
        self.assertEqual(config["dsw_endpoint"], "pai-dsw.cn-hangzhou.aliyuncs.com")
        self.assertIsNone(resolve_config({"gateway_python": None}).get("gateway_python"))
        self.assertEqual(resolve_config({"data_sources": None})["data_sources"], [])
        self.assertEqual(resolve_config({"profile": "hz", "gateway_ssh_target": "gateway.invalid",
                                         "use_vpc_endpoints": False})["endpoint"],
                         "pai-dlc.cn-hangzhou.aliyuncs.com")
        self.assertEqual(resolve_config({"use_vpc_endpoints": True, "endpoint": "mock.invalid",
                                         "dsw_endpoint": config["dsw_endpoint"]})["dsw_endpoint"],
                         "pai-dsw-vpc.cn-hangzhou.aliyuncs.com")
        self.assertEqual(infer_region_id({"paistudio_endpoint": "pai-vpc.cn-wulanchabu.aliyuncs.com"}), "cn-wulanchabu")
        self.assertEqual(infer_region_id({"dsw_endpoint": "pai-dsw.ap-southeast-1.aliyuncs.com"}), "ap-southeast-1")
        for error in ("HTTP code: 403", "status code=403", "403: denied", "Forbidden",
                      "NoPermission", "AccessDenied", "No module named 'example'"):
            self.assertTrue(client.quota_unavailable(RuntimeError(error)))
        self.assertFalse(client.quota_unavailable(RuntimeError("request ID req-403-abcd")))
        self.assertFalse(client.quota_unavailable(RuntimeError("request ID 403abcd")))

    def test_sdk_credentials_and_api_proxy_bypass_with_runtime_options(self):
        class Model:
            def __init__(self, **fields):
                self.fields = fields

        proxy_vars = {key: "http://proxy.invalid" for key in client._PROXY_KEYS}
        config = {"profile": "hz", "region_id": "cn-hangzhou", "use_vpc_endpoints": True}
        observed = []

        def check_boundary(stage):
            observed.append(stage)
            self.assertFalse(set(proxy_vars) & os.environ.keys())

        class Credential:
            def __init__(self, fields):
                check_boundary("credential")

        class API:
            def __init__(self, fields):
                check_boundary(fields.fields["endpoint"])

            def get_with_options(self, headers, runtime):
                check_boundary("api")
                self_fields = runtime.fields
                if self_fields != {"autoretry": False, "max_attempts": 1}:
                    raise AssertionError(self_fields)
                raise RuntimeError("transport failed")

        module = SimpleNamespace(Client=API, open_api_util_models=SimpleNamespace(Config=Model), RuntimeOptions=Model)
        dependencies = {
            "alibabacloud_credentials.client": SimpleNamespace(Client=Credential),
            "alibabacloud_credentials.models": SimpleNamespace(Config=Model),
        }
        with mock.patch.dict(os.environ, proxy_vars), mock.patch.dict(sys.modules, dependencies), \
                mock.patch.object(client.importlib, "import_module", return_value=module), \
                mock.patch.object(client, "credential_spec", return_value={"type": "credentials_uri",
                                                                          "credentials_uri": "test-provider"}):
            for sdk_type, endpoint in ((client.DLC, "pai-dlc-vpc.cn-hangzhou.aliyuncs.com"),
                                       (client.PAIStudio, "pai-vpc.cn-hangzhou.aliyuncs.com"),
                                       (client.PAIDSW, "pai-dsw-vpc.cn-hangzhou.aliyuncs.com")):
                sdk = sdk_type(config)
                self.assertEqual({key: os.environ[key] for key in proxy_vars}, proxy_vars)
                with self.assertRaisesRegex(RuntimeError, "transport failed"):
                    sdk.call("get")
                self.assertEqual({key: os.environ[key] for key in proxy_vars}, proxy_vars)
                self.assertEqual(observed[-3:], ["credential", endpoint, "api"])
            with client._clean_proxy_env(respect_proxy=True):
                self.assertEqual({key: os.environ[key] for key in proxy_vars}, proxy_vars)

    def test_worker_result_recovers_noisy_json_and_redacts_failures(self):
        output = b'Welcome\n{invalid\n{"ok":true,"value":4}\n{"other":1}\nWarning\n'
        self.assertEqual(gateway.worker_result(output, b"", 0), {"ok": True, "value": 4})
        for code in (0, 127):
            with self.subTest(code=code):
                with self.assertRaises(RuntimeError) as result:
                    gateway.worker_result(
                        b"x" * 700 + b" stdout-marker CredentialsURI=http://opaque.invalid/credentials?a=opaque&b=opaque",
                        b"stderr-marker SecurityToken='opaque-sts'", code)
                message = str(result.exception)
                self.assertIn("stderr-marker", message)
                self.assertNotIn("opaque", message)
                if code == 0:
                    self.assertIn("stdout-marker", message)
                    self.assertNotIn("x" * 512, message)
                else:
                    self.assertIn("Worker exited with 127", message)

    def test_gateway_python_auto_respects_sdk_checks_and_explicit_argv(self):
        import tempfile

        config = {"gateway_ssh_target": "fixture.invalid"}
        argv = ["-c", "payload with 'quotes' and $", "a b"]
        explicit = {**config, "gateway_python": "/path with spaces/custom python"}
        self.assertEqual(shlex.split(gateway.ssh_command(explicit, *argv)[-1]),
                         [explicit["gateway_python"], *argv])
        self.assertEqual(shlex.split(gateway.ssh_command({**config, "gateway_python": None}, *argv)[-1]),
                         ["python3", *argv])
        with tempfile.TemporaryDirectory() as tmp:
            first = Path(tmp) / "no sdk"
            second = Path(tmp) / "working sdk"
            first.write_text('#!/bin/sh\nif [ "$1" = "-c" ] && [ "$#" = 2 ]; then exit 1; fi\nprintf first\n')
            second.write_text('#!/bin/sh\nif [ "$1" = "-c" ] && [ "$#" = 2 ]; then exit 0; fi\nprintf "%s" "$3"\n')
            for script in (first, second):
                script.chmod(0o755)
            for require_sdk, supplied, expected in ((True, [], "a b"), (False, [], "first"),
                                                     (True, ["/sdk"], "first")):
                config.update(gateway_python="auto", gateway_python_candidates=[str(first), str(second)],
                              gateway_sdk_paths=supplied)
                remote = shlex.split(gateway.ssh_command(config, *argv, require_sdk=require_sdk)[-1])
                self.assertEqual(remote[0], "/bin/sh")
                selected = subprocess.run(remote, capture_output=True, text=True, timeout=5, check=True)
                self.assertEqual(selected.stdout, expected)
            config.update(gateway_python=None, gateway_python_candidates=[str(first)], gateway_sdk_paths=[])
            remote = shlex.split(gateway.ssh_command(config, *argv)[-1])
            self.assertEqual(subprocess.check_output(remote, text=True, timeout=5), "first")
        with self.assertRaises(ValueError):
            gateway.ssh_command({**config, "gateway_python_candidates": ["\0bad"]}, *argv)

    def test_wait_transitions_retries_failures_and_timeout(self):
        def poll(status):
            state, active, _ = map_dlc_status(status)
            return response(status=status, state=state, active=active, summary={"Status": status})

        def wait(until, outputs, *, skip=False, timeout=0.1, interval=0.001):
            options = {"job_id": "test-job", "until": until, "interval": interval, "no_fetch_on_fail": skip}
            with mock.patch.object(operator, "_dispatch", side_effect=outputs) as dispatch:
                result = operator._wait({}, options, timeout)
            return result, dispatch.call_args_list

        outcomes = [poll("Queuing"), TimeoutError("ssh interrupted"), poll("Running"), poll("Succeeded")]
        result, calls = wait("succeeded", outcomes)
        self.assertTrue(result["ok"])
        self.assertEqual([step["status"] for step in result["transitions"]], ["Queuing", "Running", "Succeeded"])
        self.assertEqual(len(calls), 4)
        self.assertTrue(all(0 < call.args[3] <= 0.1 for call in calls))
        result, calls = wait("running", outcomes)
        self.assertEqual(result["reached_state"], "running")
        self.assertEqual(len(calls), 3)
        diagnostics = response(logs=[{"pod_id": "worker", "text": "diagnostic"}])
        for until in ("terminal", "succeeded", "running"):
            result, calls = wait(until, [poll("Failed"), diagnostics])
            self.assertEqual(result["ok"], until == "terminal")
            self.assertEqual(result["diagnostics"], diagnostics)
            self.assertEqual(calls[-1].args[1], "triage")
        result, calls = wait("succeeded", [poll("Cancelled")], skip=True)
        self.assertFalse(result["ok"])
        self.assertNotIn("diagnostics", result)
        self.assertEqual(len(calls), 1)
        result, calls = wait("terminal", [poll("Queuing")], timeout=0.02, interval=1)
        self.assertTrue(result["timed_out"])
        self.assertEqual(result["summary"]["Status"], "Queuing")

    def test_host_discovers_dsw_tmux_when_missing_from_path(self):
        tmux = "/etc/dsw/runtime/tmux/bin/tmux"
        with mock.patch.object(host.shutil, "which", side_effect={tmux: tmux}.get) as which, \
                mock.patch.object(host, "_processes", return_value=[]), \
                mock.patch.object(host, "_capture", return_value=("train: 1 windows\n", None)) as capture:
            result = host.probe_host()
        self.assertEqual(which.call_args_list[:4], [mock.call("tmux"), mock.call("/usr/bin/tmux"),
                                                   mock.call("/usr/local/bin/tmux"), mock.call(tmux)])
        capture.assert_called_once_with([tmux, "ls"])
        self.assertEqual(result["tmux_sessions"], ["train: 1 windows"])

    def test_host_gpu_and_ppu_fallback_mounts_processes_tmux_and_sdks(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            def which(binary):
                resolved = {"nvidia-smi": "/test/nvidia-smi", "tmux": "/test/tmux", "python3": "/test/python"}
                if ppu:
                    resolved["/usr/local/PPU_SDK/ppu-smi/bin/ppu-smi"] = "/usr/local/PPU_SDK/ppu-smi/bin/ppu-smi"
                return resolved.get(binary)

            def run(argv, **kwargs):
                self.assertEqual(kwargs["timeout"], 5)
                binary = Path(argv[0]).name
                if binary == "ppu-smi" and len(argv) > 1:
                    return SimpleNamespace(returncode=1, stdout="", stderr="unsupported option")
                readings = {
                    "nvidia-smi": "0, NVIDIA A100, 5, 1023, 40960\n1, NVIDIA A100, N/A, 1024, 40960",
                    "ppu-smi": "|  2 PPU-X |\n|  200 MiB / 65536 MiB |  1 % |\n"
                               "| 3 PPU-X |\n| 900 MiB/65536MiB | 80% |",
                    "tmux": "train: 1 windows\n",
                    "python": json.dumps({package: True for package in host._SDKS}),
                    "ps": f"PID PPID ELAPSED %CPU %MEM COMMAND\n{os.getpid()} 1 01:00 15 1 python self.py\n"
                          "100001 1 01:00 90 2 /usr/bin/python3 train.py SecurityToken=secret-fixture\n"
                          "100002 1 03:00 1 0 python jupyter\n100003 1 03:00 1 0 supervisord train\n"
                          "100004 1 03:00 1 0 /usr/bin/grep python\n",
                }
                return SimpleNamespace(returncode=0, stdout=readings[binary], stderr="")

            for ppu in (False, True):
                with self.subTest(ppu=ppu), mock.patch.object(host.shutil, "which", side_effect=which), \
                        mock.patch.object(host.subprocess, "run", side_effect=run) as commands:
                    result = host.probe_host([tmp, tmp + "/missing"], check_sdks=True, python_candidates=["python3"])
                accelerator = result["accelerator"]
                self.assertEqual(accelerator["type"], "PPU" if ppu else "GPU")
                self.assertEqual(accelerator["free_indices"], [2 if ppu else 0])
                self.assertEqual(accelerator["count"], 2)
                self.assertTrue(result["mounts"][0]["writable"])
                self.assertIsNotNone(result["mounts"][0]["total_gib"])
                self.assertFalse(result["mounts"][1]["writable"])
                self.assertEqual([entry["pid"] for entry in result["processes"]], [100001])
                self.assertNotIn("secret-fixture", result["processes"][0]["cmd"])
                self.assertEqual(result["tmux_sessions"], ["train: 1 windows"])
                self.assertTrue(result["sdk_pythons"][0]["packages"]["alibabacloud_pai_dlc20201203"])
                binaries = [Path(call.args[0][0]).name for call in commands.call_args_list]
                self.assertEqual(binaries.count("ppu-smi"), 2 if ppu else 0)
                self.assertEqual(binaries.count("nvidia-smi"), 0 if ppu else 1)
