#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Path/event selection, real PR snapshots, and coordinator scheduling contracts."""
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import textwrap
import unittest
from unittest.mock import patch

import yaml

spec = importlib.util.spec_from_file_location("policy", Path(__file__).with_name("ci-policy.py"))
policy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(policy)


class GitFixture:
    def __init__(self, root):
        self.root = root
        self.git("init", "-q")
        self.git("config", "user.email", "ci@example.invalid")
        self.git("config", "user.name", "CI")

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, text=True).strip()

    def commit(self, path, content, message):
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(content)
        self.git("add", ".")
        self.git("commit", "-qm", message)
        return self.git("rev-parse", "HEAD")

    def plan(self, event, fetch=None, event_name=None):
        with patch.object(policy, "git", side_effect=self.git), patch.dict(
                os.environ, {"GITHUB_SHA": self.git("rev-parse", "HEAD"), "GITHUB_EVENT_NAME": ""}):
            old = os.getcwd()
            try:
                os.chdir(self.root)
                return policy.create_plan("server", event, "apache/server", fetch=fetch, event_name=event_name)
            finally:
                os.chdir(old)


class PolicyTest(unittest.TestCase):
    def plan_for(self, paths, event_name="pull_request", event=None):
        # Identity checks have their own real-Git fixtures; isolate event selection here.
        def git(*args):
            if args[0] == "diff":
                return "\n".join(paths)
            if args[0] == "show":
                return "base head"
            return "merge"
        event = event or {"before": "base"}
        if event_name == "pull_request":
            event = {"pull_request": {"number": 7, "head": {"sha": "head", "ref": "feature",
                     "repo": {"full_name": "alice/server"}}, "base": {"sha": "base", "ref": "master"}}}
        with patch.object(policy, "git", side_effect=git), patch.object(
                policy, "unsafe_documentation", return_value=False), patch.object(
                policy, "require_current_pr"), patch.dict(os.environ, {"GITHUB_SHA": "merge"}):
            return policy.create_plan("server", event, "apache/server", event_name=event_name)

    def test_ordinary_server_changes_only_run_mainline_server_and_arm_smoke(self):
        for path in ["hugegraph-server/hugegraph-core/src/main/java/org/apache/hugegraph/traversal/A.java",
                     "hugegraph-server/hugegraph-api/src/main/java/org/apache/hugegraph/api/traversers/A.java",
                     "hugegraph-server/hugegraph-test/src/main/java/org/apache/hugegraph/traversal/A.java"]:
            with self.subTest(path=path):
                plan = self.plan_for([path])
                self.assertEqual({"server", "macos"}, set(plan["selected"]))
                self.assertEqual({"server_memory", "server_rocksdb", "macos"}, set(plan["expected"]))
                self.assertFalse(plan["macos_full"])
                self.assertFalse(plan["pd_store"])

    def test_distributed_server_contracts_keep_hstore_cluster_without_pd_store_units(self):
        for path in [policy.SERVER_CORE + "backend/store/BackendStore.java",
                     policy.SERVER_CORE + "meta/MetaManager.java", policy.SERVER_CORE + "StandardHugeGraph.java",
                     policy.SERVER_CORE + "task/DistributedTaskScheduler.java", policy.SERVER_CORE + "task/TaskManager.java",
                     policy.SERVER_CORE + "masterelection/GlobalMasterInfo.java",
                     policy.SERVER_API + "core/GraphManager.java",
                     policy.SERVER_API + "api/auth/ManagerAPI.java",
                     "hugegraph-server/hugegraph-test/src/main/java/org/apache/hugegraph/api/ManagerApiTest.java",
                     "hugegraph-server/hugegraph-hstore/src/main/A.java"]:
            with self.subTest(path=path):
                plan = self.plan_for([path])
                self.assertTrue({"server", "macos", "hstore", "cluster", "distributed_smoke"}.issubset(plan["selected"]))
                self.assertTrue(plan["pd_store"])
                self.assertFalse(plan["pd"])
                self.assertFalse(plan["store"])
                self.assertFalse(plan["hbase"])
                self.assertFalse(plan["riscv64"])

    def test_shared_runtime_consumers_and_protocols(self):
        for module in ["commons", "struct"]:
            selected = policy.select("server", [f"hugegraph-{module}/src/main/A.java"])
            self.assertTrue({"server", "pd", "store", "hstore", "cluster", "macos"}.issubset(selected))
            self.assertNotIn("hbase", selected)
            self.assertNotIn("riscv64", selected)
        for module in ["pd", "store"]:
            plan = self.plan_for([f"hugegraph-{module}/src/main/A.java"])
            self.assertTrue(plan["pd_store"])
            self.assertTrue(plan["hstore"])
            self.assertTrue(plan["cluster"])
            self.assertFalse(plan["server"])
            self.assertFalse(plan["macos"])
        self.assertTrue({"pd", "store", "hstore", "cluster"}.issubset(policy.select(
            "server", ["hugegraph-pd/hg-pd-grpc/src/main/proto/common.proto"])))

    def test_dependency_snapshot_inputs_do_not_fan_out_to_runtime_suites(self):
        for path in [".github/scripts/dependency-snapshot.py", ".github/scripts/dependency-inventory.py",
                     ".github/workflows/submit-dependencies.yml"]:
            self.assertEqual({"dependency_license"}, set(self.plan_for([path])["selected"]))
            self.assertEqual({"dependency_license", "result"},
                             self.coordinator_jobs(self.plan_for([path])))
        fixture = ".github/scripts/test_dependency_snapshot.py"
        self.assertEqual([], self.plan_for([fixture])["expected"])
        runtime = "hugegraph-server/hugegraph-core/src/main/A.java"
        self.assertEqual(self.plan_for([runtime])["selected"], self.plan_for([runtime, fixture])["selected"])
        # Classifier changes still receive conservative mainline validation.
        self.assertEqual(policy.select("server", [".github/scripts/ci-policy.py"]),
                         policy.select("server", [".github/scripts/ci-policy.py", fixture]))

    def test_noncore_platforms_only_follow_direct_inputs(self):
        for path in ["hugegraph-server/hugegraph-hbase/src/main/A.java",
                     "hugegraph-server/hugegraph-dist/src/assembly/travis/install-hbase.sh",
                     "hugegraph-server/hugegraph-dist/src/assembly/travis/hbase-ci-site.xml"]:
            self.assertEqual({"hbase"}, policy.select("server", [path]))
        self.assertEqual({"riscv64"}, policy.select("server", [".github/workflows/riscv64-ci.yml"]))
        self.assertTrue(self.plan_for([".github/workflows/server-compatibility-ci.yml"])["riscv64"])
        self.assertTrue(self.plan_for([".github/workflows/server-tests.yml"])["hbase"])
        self.assertTrue(self.plan_for(["hugegraph-server/hugegraph-rocksdb/pom.xml"])["riscv64"])
        self.assertTrue(self.plan_for(["hugegraph-server/hugegraph-dist/pom.xml"])["riscv64"])
        for path in ["hugegraph-server/hugegraph-rocksdb/src/main/A.java",
                     "hugegraph-server/hugegraph-dist/src/assembly/static/bin/start-hugegraph.sh"]:
            plan = self.plan_for([path])
            self.assertTrue(plan["macos"])
            self.assertTrue(plan["macos_full"])
            self.assertFalse(plan["hbase"])
            self.assertEqual(path.startswith("hugegraph-server/hugegraph-dist/src/assembly/static/bin/"),
                             plan["riscv64"])
        for path in ["docker/hbase/Dockerfile", "docker/hbase/entrypoint.sh", policy.TRAVIS + "install-backend.sh"]:
            self.assertTrue(self.plan_for([path])["hbase"])
        install = self.plan_for([policy.TRAVIS + "install-backend.sh"])
        self.assertTrue(install["hstore"])
        java = self.plan_for([".github/workflows/.java-version"])
        self.assertTrue(java["macos_full"])
        self.assertTrue(java["hbase"])
        self.assertTrue(java["riscv64"])
        for path in policy.PLATFORM_POMS:
            self.assertTrue(self.plan_for([path])["riscv64"])
            self.assertTrue(self.plan_for([path])["macos_full"])
        for path in ["hugegraph-server/hugegraph-core/src/main/resources/proto/A.proto",
                     "hugegraph-pd/hg-pd-grpc/src/main/proto/A.proto"]:
            self.assertTrue(self.plan_for([path])["riscv64"])
        self.assertFalse(self.plan_for(["hugegraph-store/hg-store-grpc/src/main/proto/A.proto"])["riscv64"])
        self.assertFalse(self.plan_for(["hugegraph-pd/hg-pd-core/pom.xml"])["riscv64"])
        native = self.plan_for(["hugegraph-server/hugegraph-dist/src/assembly/travis/run-native-runtime-smoke-test.sh"])
        self.assertTrue(native["macos_full"])
        self.assertTrue(native["riscv64"])
        self.assertTrue(self.plan_for([policy.TRAVIS + "check-rocksdb-only-dist.sh"])["riscv64"])

    def test_security_tracks_sensitive_inputs_and_dependencies(self):
        paths = [policy.SERVER_CORE + "auth/AuthManager.java", policy.SERVER_CORE + "security/HugeSecurityManager.java",
                 policy.SERVER_CORE + "config/AuthOptions.java",
                 policy.SERVER_API + "api/filter/AuthenticationFilter.java", "hugegraph-pd/hg-pd-core/pom.xml",
                 ".github/workflows/codeql-analysis.yml",
                 policy.SERVER_CORE + "backend/cache/CachedSchemaTransaction.java",
                 policy.SERVER_CORE + "backend/cache/CachedSchemaTransactionV2.java"]
        for path in paths:
            with self.subTest(path=path):
                self.assertTrue(self.plan_for([path])["security"])
        for path in [policy.SERVER_CORE + "api/Author.java", "hugegraph-pd/hg-pd-core/src/main/A.java",
                     "docker/Dockerfile", "helm/templates/service.yaml",
                     policy.SERVER_CORE + "backend/cache/CacheManager.java",
                     policy.SERVER_CORE + "backend/cache/CachedSchemaTransactionTest.java"]:
            self.assertFalse(self.plan_for([path])["security"])

    def test_documentation_and_nested_readmes_skip_every_test_lane(self):
        paths = ["README.md", "CONTRIBUTING.md", "notes.txt", "LICENSE", "NOTICE", "docs/ci.md",
                 ".github/outdated/APACHE_PROPOSAL.md", "hugegraph-pd/design.md",
                 "hugegraph-pd/docs/raft.md", "hugegraph-store/docs/guide.txt", "hugegraph-server/hugegraph-hstore/README.md",
                 "hugegraph-server/nested/component/README.md", "hugegraph-pd/hg-pd-core/AGENTS.md", "docker/README.md"]
        for event_name, event in [("pull_request", {}), ("push", {"ref": "refs/heads/master"})]:
            plan = self.plan_for(paths, event_name, event)
            self.assertEqual([], plan["selected"])
            self.assertEqual([], plan["expected"])
            self.assertFalse(any(plan[module] for module in policy.MODULES["server"]))
        for path in ["hugegraph-server/hugegraph-test/src/test/resources/README.md", "docs/example.java",
                     "docs/config.yml", "hugegraph-pd/docs/fixtures/example.txt", "helm/templates/README.md",
                     "hugegraph-store/hg-store-dist/src/assembly/static/conf/startup.txt"]:
            with self.subTest(path=path):
                self.assertTrue(policy.select("server", [path]))

    def test_master_push_runs_smoke_without_repeated_full_suites(self):
        event = {"before": "base", "ref": "refs/heads/master"}
        generic = self.plan_for(["hugegraph-server/hugegraph-core/src/main/A.java"], "push", event)
        self.assertEqual({"macos", "distributed_smoke"}, set(generic["selected"]))
        pd = self.plan_for(["hugegraph-pd/hg-pd-core/src/main/A.java"], "push", event)
        self.assertEqual({"distributed_smoke"}, set(pd["selected"]))
        for path in ["hugegraph-server/hugegraph-hbase/src/main/A.java", ".github/workflows/riscv64-ci.yml",
                     ".github/workflows/codeql-analysis.yml"]:
            self.assertEqual([], self.plan_for([path], "push", event)["expected"])
        native = self.plan_for(["hugegraph-server/hugegraph-rocksdb/src/main/A.java"], "push", event)
        self.assertTrue(native["macos"])
        self.assertFalse(native["macos_full"])
        self.assertTrue(self.plan_for(["docker/Dockerfile"], "push", event)["docker"])

    def test_manual_presets_weekly_and_release_branches(self):
        for preset, selected in policy.PRESETS.items():
            with self.subTest(preset=preset):
                plan = self.plan_for([], "workflow_dispatch", {"inputs": {"test-set": preset}})
                self.assertEqual(selected, set(plan["selected"]))
        default = self.plan_for([], "workflow_dispatch")
        self.assertEqual(policy.MAINLINE, set(default["selected"]))
        self.assertFalse(default["macos_full"])
        weekly = self.plan_for([], "schedule")
        self.assertEqual(set(policy.MODULES["server"]), set(weekly["selected"]))
        self.assertTrue(weekly["macos_full"])
        for branch in ["release-1.7", "test-ci", "tinkerpop-3.8"]:
            plan = self.plan_for(["hugegraph-server/hugegraph-core/src/main/A.java"], "push",
                                 {"before": "base", "ref": "refs/heads/" + branch})
            self.assertTrue(plan["server"])
            self.assertFalse(plan["hbase"])
            self.assertFalse(plan["riscv64"])

    def test_unknown_inputs_fall_back_to_mainline_without_expensive_noncore(self):
        for path in [".github/scripts/ci-policy.py", ".mvn/maven.config", "unknown"]:
            self.assertEqual(policy.MAINLINE, policy.select("server", [path]))
        with patch.object(policy, "git", side_effect=lambda *args: "merge" if args[0] == "rev-parse" else
                          (_ for _ in ()).throw(subprocess.CalledProcessError(1, "git"))):
            plan = policy.create_plan("server", {"before": "base"}, "apache/server", event_name="push")
        self.assertEqual(policy.MAINLINE, set(plan["selected"]))
        self.assertFalse(plan["macos_full"])
        self.assertFalse(plan["hbase"])
        self.assertFalse(plan["riscv64"])

    def test_deployment_and_specific_workflows_keep_specific_owners(self):
        for path in [".github/workflows/docker-build-ci.yml", ".github/scripts/check-docker-images.sh",
                     ".github/scripts/docker-deployment.py", ".github/scripts/test_docker_deployment.py",
                     "hugegraph-server/hugegraph-dist/docker/Dockerfile"]:
            self.assertEqual({"docker"}, policy.select("server", [path]))
        for path in [".asf.yaml", ".github/dependabot.yml", ".editorconfig"]:
            self.assertEqual(set(), policy.select("server", [path]))
        for module in ["pd", "store"]:
            selected = policy.select("server", [f"hugegraph-{module}/hg-{module}-dist/src/assembly/static/bin/start.sh"])
            self.assertTrue({module, "hstore", "cluster", "docker", "distributed_smoke"}.issubset(selected))
            self.assertNotIn("server", selected)
        version = "hugegraph-commons/hugegraph-common/src/main/resources/version.properties"
        self.assertTrue({"commons", "docker"}.issubset(policy.select("server", [version])))

    def test_toolchain_selection_and_fixture_gate_contract_remain_compatible(self):
        quiet = patch("builtins.print")
        quiet.start()
        self.addCleanup(quiet.stop)
        self.assertEqual({"client", "loader", "tools", "spark", "hubble"}, policy.select(
            "toolchain", ["hugegraph-client/src/A.java"]))
        self.assertEqual({"loader", "hubble"}, policy.select("toolchain", ["hugegraph-loader/src/A.java"]))
        self.assertEqual(set(policy.MODULES["toolchain"]), policy.select("toolchain", ["hugegraph-client/api.proto"]))
        self.assertIn("go", policy.select("toolchain", ["hugegraph-client/assembly/travis/start-hugegraph-servers.sh"]))
        plan = {"schema": 1, "repository": "apache/toolchain", "project": "toolchain", "pr": 0,
                "source": "apache/toolchain", "branch": "master", "base": "base", "head": "head",
                "testedMergeSHA": "head", "selected": ["client"], "expected": ["client"]}
        results = {"plan": {"result": "success"}, "client": {"result": "success"}, "fixture": {"result": "success"}}
        self.assertEqual(["client"], policy.gate(plan, results, lambda _: self.fail("No post-run API query"))["executed"])
        for state in ["failure", "cancelled", "skipped", None]:
            for job in ["plan", "client", "fixture"]:
                with self.subTest(state=state, job=job), self.assertRaises(policy.GateFailure):
                    policy.gate(plan, dict(results, **{job: {"result": state}}))

    def test_toolchain_gate_keeps_summary_current_pr_and_cli_all(self):
        plan = {"schema": 1, "repository": "apache/toolchain", "project": "toolchain", "pr": 7,
                "source": "alice/toolchain", "branch": "feature", "base_ref": "master",
                "base": "base", "head": "head",
                "testedMergeSHA": "merge", "selected": ["client"], "expected": ["client"]}
        live = {"state": "open", "head": {"sha": "head", "ref": "feature", "repo": {"full_name": "alice/toolchain"}},
                "base": {"sha": "base", "ref": "master", "repo": {"full_name": "apache/toolchain"}}}
        results = {"plan": {"result": "success"}, "client": {"result": "success"}, "fixture": {"result": "success"}}
        with tempfile.TemporaryDirectory() as directory, patch("builtins.print"), patch.object(
                policy, "git", return_value=""):
            root = Path(directory)
            summary = root / "summary.md"
            with patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(summary)}):
                policy.gate(plan, results, lambda _: live)
            self.assertIn("| client | yes | advisory | affected inputs | success |", summary.read_text())
            with self.assertRaises(policy.StaleInputError):
                policy.gate(plan, results, lambda _: dict(live, head=dict(live["head"], sha="new-head")))
            (root / "plan.json").write_text(json.dumps(dict(plan, pr=0)))
            (root / "results.json").write_text(json.dumps(results))
            outcome = subprocess.run(["python3", str(Path(policy.__file__).resolve()), "gate", "--mode", "all",
                                      "--plan", str(root / "plan.json"), "--results", str(root / "results.json"),
                                      "--output", str(root / "report.json")], capture_output=True, text=True)
            self.assertEqual(0, outcome.returncode, outcome.stderr)
            self.assertEqual(["client"], json.loads((root / "report.json").read_text())["executed"])

    def test_summary_has_only_advisory_checks(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(
                os.environ, {"GITHUB_STEP_SUMMARY": str(Path(directory) / "summary.md")}):
            plan = self.plan_for(["pom.xml"])
            summary = (Path(directory) / "summary.md").read_text()
            self.assertIn("| server_memory | yes | advisory |", summary)
            self.assertNotIn("| required |", summary)
            self.assertEqual([], plan["required"])
            self.assertEqual(1, summary.count("| dependency_license |"))

    def coordinator_jobs(self, plan, selection="success", java="success", result="success", cancelled=False):
        workflow = Path(__file__).resolve().parents[1] / "workflows/server-ci.yml"
        text = workflow.read_text().split("\njobs:\n", 1)[1]
        jobs = {}
        for match in re.finditer(r"^  ([\w-]+):\n(.*?)(?=^  [\w-]+:\n|\Z)", text, re.M | re.S):
            name, body = match.groups()
            if name == "preflight":
                continue
            condition = re.search(r"^    if: \$\{\{ (.+) \}\}$", body, re.M)
            self.assertIsNotNone(condition, "Caller needs an explicit cancellation/selection condition: " + name)
            expression = condition.group(1)
            # GitHub otherwise injects success(), which would hide tests after a license failure.
            self.assertIn("cancelled()", expression)
            outputs = {key: str(value).lower() for key, value in plan.items() if isinstance(value, bool)}
            outputs.update(selection_result=selection, java_result=java)
            expression = re.sub(r"needs\.preflight\.outputs\.([\w]+)",
                                lambda match: repr(outputs.get(match.group(1), "")), expression)
            expression = expression.replace("needs.preflight.result", repr(result))
            expression = expression.replace("needs.dependency_license.result", repr(result))
            expression = expression.replace("!cancelled()", "not cancelled")
            expression = expression.replace("&&", "and").replace("||", "or")
            jobs[name] = bool(eval(expression, {"__builtins__": {}}, {"cancelled": cancelled}))
        return {job for job, run in jobs.items() if run}

    def test_real_coordinator_keeps_selected_jobs_after_license_or_selftest_failure(self):
        workflow = (Path(__file__).resolve().parents[1] / "workflows/server-ci.yml").read_text()
        preflight = re.search(r"^  preflight:\n(.*?)(?=^  [\w-]+:|\Z)", workflow, re.M | re.S).group(1)
        self.assertEqual("check-license", re.search(r"^    name: (.+)$", preflight, re.M).group(1))
        full = self.plan_for([], "workflow_dispatch", {"inputs": {"test-set": "full"}})
        expected = {"build-server", "server-rocksdb", "commons", "pd_store", "cluster", "docker",
                    "dependency_license", "compatibility", "codeql", "result"}
        self.assertEqual(expected, self.coordinator_jobs(full))
        self.assertEqual(expected - {"result"}, self.coordinator_jobs(full, result="failure"))
        docs = self.plan_for(["hugegraph-pd/docs/guide.txt", "docker/README.md"])
        self.assertEqual(set(), self.coordinator_jobs(docs, result="failure"))
        source = self.plan_for(["hugegraph-server/hugegraph-core/src/main/A.java"])
        self.assertEqual({"build-server", "server-rocksdb", "compatibility", "result"},
                         self.coordinator_jobs(source))
        master = self.plan_for(["hugegraph-server/hugegraph-core/src/main/A.java"], "push",
                               {"before": "base", "ref": "refs/heads/master"})
        self.assertEqual({"docker", "compatibility", "result"}, self.coordinator_jobs(master))

    def test_real_coordinator_blocks_selection_runtime_failure_and_cancellation(self):
        full = self.plan_for([], "schedule")
        for state in ["failure", "cancelled", "skipped", ""]:
            with self.subTest(selection=state):
                self.assertEqual(set(), self.coordinator_jobs(full, selection=state, result="failure"))
            with self.subTest(java=state):
                self.assertEqual(set(), self.coordinator_jobs(full, java=state, result="failure"))
        self.assertEqual(set(), self.coordinator_jobs(full, cancelled=True))

    def test_contract_scripts_reach_their_actual_inner_jobs_and_steps(self):
        workflows = Path(__file__).resolve().parents[1] / "workflows"
        cases = [("test-stop-hugegraph-store.sh", {"struct"}),
                 ("test-check-java-runtime-logs.sh", {"struct"}),
                 ("test-check-jacoco-report.sh", {"struct"}),
                 ("test-codecov-upload-config.sh", {"struct"}),
                 ("test-riscv64-java-runtime.sh", {"server", "riscv64"}),
                 ("test-store-docker-entrypoint.sh", {"store"}),
                 ("test-start-hugegraph-store.sh", {"store"}),
                 ("test-start-server.sh", {"server"})]
        for name, suites in cases:
            script = policy.TRAVIS + name
            with self.subTest(script=script):
                plan = self.plan_for([script])
                self.assertEqual(suites, set(plan["selected"]))
                callers = self.coordinator_jobs(plan)
                if "struct" in suites or "store" in suites:
                    self.assertEqual({"pd_store", "result"}, callers)
                    root = (workflows / "server-ci.yml").read_text()
                    caller = re.search(r"^  pd_store:\n(.*?)(?=^  [\w-]+:|\Z)", root, re.M | re.S).group(1)
                    inputs = {}
                    for key in ["struct", "store"]:
                        binding = re.search(r"^      run-" + key + r": \$\{\{ (.+) \}\}$", caller, re.M).group(1)
                        binding = binding.replace("needs.preflight.outputs." + key, repr(str(plan[key]).lower()))
                        inputs[key] = eval(binding, {"__builtins__": {}})
                    workflow = (workflows / "pd-store-ci.yml").read_text()
                    job = "struct" if "struct" in suites else "store"
                    body = re.search(r"^  " + job + r":\n(.*?)(?=^  [\w-]+:|\Z)", workflow, re.M | re.S).group(1)
                    condition = re.search(r"^    if: (.+)$", body, re.M).group(1)
                    condition = condition.replace("inputs.run-struct", str(inputs["struct"]))
                    condition = condition.replace("inputs.run-store", str(inputs["store"]))
                    self.assertTrue(eval(condition.replace("||", "or").replace("&&", "and").replace("!", "not "),
                                         {"__builtins__": {}}))
                    step = next(step for step in body.split("\n      - ") if Path(script).name in step)
                    gate = re.search(r"(?m)^        if: (.+)$", step)
                    if gate:
                        # Only the job's own tool preflight may gate a contract step, and that
                        # preflight step must itself always run
                        self.assertEqual("steps.store-preflight.outputs.can_run == 'true'", gate.group(1))
                        preflight = next(s for s in body.split("\n      - ") if "id: store-preflight" in s)
                        self.assertNotRegex(preflight, r"(?m)^        if:")
                else:
                    self.assertIn("server-rocksdb", callers)
                    workflow = (workflows / "server-ci.yml").read_text()
                    # Read the backend from the actual caller rather than assuming a preset.
                    caller = re.search(r"^  server-rocksdb:\n(.*?)(?=^  [\w-]+:|\Z)",
                                       workflow, re.M | re.S).group(1)
                    backend = re.search(r"^      backend: (\w+)$", caller, re.M).group(1)
                    inner = (workflows / "server-tests.yml").read_text()
                    step = next(step for step in inner.split("\n      - ") if Path(script).name in step)
                    condition = re.search(r"^        if: (.+)$", step, re.M).group(1)
                    self.assertTrue(eval(condition.replace("inputs.backend", repr(backend)),
                                         {"__builtins__": {}}))
        mixed = self.plan_for([policy.TRAVIS + "test-stop-hugegraph-store.sh", "hugegraph-pd/src/A.java"])
        self.assertTrue({"struct", "pd", "store", "hstore", "cluster"}.issubset(mixed["selected"]))
        checker = self.plan_for([policy.TRAVIS + "check-java-runtime-logs.sh"])
        self.assertEqual({"build-server", "server-rocksdb", "commons", "pd_store", "cluster",
                          "compatibility", "result"},
                         self.coordinator_jobs(checker))
        self.assertTrue(checker["hbase"] and checker["riscv64"] and checker["macos_full"])
        master = {"ref": "refs/heads/master"}
        for script in policy.CONTRACT_SUITES:
            self.assertEqual([], self.plan_for([script], "push", master)["expected"])
        runtime = "hugegraph-server/hugegraph-core/src/main/A.java"
        self.assertEqual(self.plan_for([runtime], "push", master)["selected"],
                         self.plan_for([runtime, policy.TRAVIS + "check-java-runtime-logs.sh"],
                                       "push", master)["selected"])

    @staticmethod
    def workflow_expression(expression, values):
        expression = expression.strip().removeprefix("${{").removesuffix("}}").strip()
        expression = re.sub(r"\b(?:github|inputs|needs|steps)\.[\w.-]+",
                            lambda match: repr(values.get(match.group(), "")), expression)
        expression = expression.replace("&&", "and").replace("||", "or")
        expression = re.sub(r"!(?!=)", "not ", expression)
        return eval(expression, {"__builtins__": {}}, {"true": True, "false": False,
                    "cancelled": lambda: False, "format": lambda pattern, value: pattern.format(value),
                    "contains": lambda text, value: value in text})

    def test_shared_dependency_install_preserves_inventory_build_arguments(self):
        workflow = (Path(__file__).resolve().parents[1] / "workflows/check-dependencies.yml").read_text()
        step = next(step for step in workflow.split("\n      - ") if step.startswith("name: mvn install\n"))
        code = textwrap.dedent(step.split("        run: |\n", 1)[1])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            recorded = root / "arguments.jsonl"
            maven = root / "mvn"
            maven.write_text("#!/usr/bin/env python3\nimport json, os, sys\n"
                             "with open(os.environ['RECORDED_ARGS'], 'a') as output:\n"
                             "    output.write(json.dumps(sys.argv[1:]) + '\\n')\n")
            maven.chmod(0o755)
            for inventory in [True, False]:
                recorded.unlink(missing_ok=True)
                subprocess.run(["bash", "-e", "-c", code], check=True, env={**os.environ,
                    "PATH": str(root) + os.pathsep + os.environ["PATH"], "RECORDED_ARGS": str(recorded),
                    "CHECK_INVENTORY": str(inventory).lower()})
                commands = [json.loads(line) for line in recorded.read_text().splitlines()]
                with self.subTest(inventory=inventory):
                    self.assertEqual(1, len(commands))
                    self.assertEqual("install", commands[0][0])
                    self.assertIn("-Dmaven.test.skip=true", commands[0])
                    self.assertEqual(not inventory, "-Dmaven.javadoc.skip=true" in commands[0])

    def test_master_baseline_requires_push_or_explicit_dependency_run(self):
        workflow = (Path(__file__).resolve().parents[1] / "workflows/server-ci.yml").read_text()
        expression = re.search(r"^          ENABLED: (.+)$", workflow, re.M).group(1)
        values = {"github.repository": "apache/hugegraph", "github.event.repository.fork": False,
                  "github.ref": "refs/heads/master", "github.event_name": "push", "inputs.test-set": "mainline"}
        self.assertTrue(self.workflow_expression(expression, values))
        for field, value in [("github.event_name", "schedule"), ("github.event_name", "pull_request"),
                             ("github.event_name", "pull_request_target"),
                             ("github.ref", "refs/heads/release-1.7"), ("github.repository", "unknown/fork"),
                             ("github.event.repository.fork", True)]:
            with self.subTest(field=field, value=value):
                self.assertFalse(self.workflow_expression(expression, dict(values, **{field: value})))
        for preset in ["mainline", "full", "distributed", "codeql", "macos-arm", "hbase", "riscv64"]:
            self.assertFalse(self.workflow_expression(expression, dict(values, **{
                "github.event_name": "workflow_dispatch", "inputs.test-set": preset})))
        for preset in ["mainline", "full"]:
            plan = self.plan_for([], "workflow_dispatch", {"inputs": {"test-set": preset}})
            self.assertIn("dependency_license", self.coordinator_jobs(plan))
            self.assertNotIn("dependency_baseline", self.coordinator_jobs(plan))
        self.assertTrue(self.workflow_expression(expression, dict(values, **{
            "github.repository": "hugegraph/hugegraph", "github.event.repository.fork": True})))
        dependencies = self.plan_for([], "workflow_dispatch", {"inputs": {"test-set": "dependencies"}})
        self.assertEqual({"dependency_license"}, set(dependencies["selected"]))
        self.assertTrue(self.workflow_expression(expression, dict(values, **{
            "github.event_name": "workflow_dispatch", "inputs.test-set": "dependencies"})))
        plan = self.plan_for(["README.md"], "push", {"ref": "refs/heads/master"})
        plan["dependency_baseline"] = True
        self.assertEqual({"dependency_license", "dependency_baseline", "result"},
                         self.coordinator_jobs(plan))
        self.assertEqual(set(), self.coordinator_jobs(plan, result="failure"))

    def test_new_master_push_replaces_queued_work_without_cancelling_manual_or_weekly_runs(self):
        workflow = (Path(__file__).resolve().parents[1] / "workflows/server-ci.yml").read_text()
        template = re.search(r"^  group: (.+)$", workflow, re.M).group(1)
        cancellation = re.search(r"^  cancel-in-progress: (.+)$", workflow, re.M).group(1)

        def context(event, run, ref="refs/heads/master", action=""):
            return {"github.workflow": "HugeGraph-Server CI", "github.event_name": event,
                    "github.ref": ref, "github.run_id": run, "github.run_attempt": 1,
                    "github.event.action": action,
                    "github.event.pull_request.number": 42 if event == "pull_request" else ""}

        def group(values):
            return re.sub(r"\$\{\{(.*?)\}\}",
                          lambda match: str(self.workflow_expression(match.group(1), values)), template)

        for event in ["push", "pull_request"]:
            first, second = context(event, 100), context(event, 101)
            self.assertEqual(group(first), group(second))
            self.assertTrue(self.workflow_expression(cancellation, first))
        for event in ["workflow_dispatch", "schedule"]:
            first, second = context(event, 100), context(event, 101)
            self.assertNotEqual(group(first), group(second))
            self.assertFalse(self.workflow_expression(cancellation, first))
        release = context("push", 100, "refs/heads/release-1.7")
        self.assertFalse(self.workflow_expression(cancellation, release))
        self.assertNotEqual(group(release), group(context("push", 101, "refs/heads/release-1.7")))

    def test_pr_edits_stay_out_of_the_server_workflow(self):
        workflow = (Path(__file__).resolve().parents[1] / "workflows/server-ci.yml").read_text()
        types = re.search(r"^  pull_request:\n    types: \[(.+)\]$", workflow, re.M).group(1)
        self.assertEqual({"opened", "synchronize", "reopened"},
                         {value.strip() for value in types.split(",")})
        preflight = re.search(r"^  preflight:\n(.*?)(?=^  [\w-]+:|\Z)", workflow, re.M | re.S).group(1)
        # Skipping preflight on an edit would re-create every Server check as skipped.
        self.assertNotRegex(preflight, r"(?m)^    if:")
        self.assertRegex(workflow, r"(?m)^run-name: .*PR #\{0\}.*github\.event\.pull_request\.number")

    def test_target_guard_revalidates_retargets_under_its_own_check_name(self):
        workflows = Path(__file__).resolve().parents[1] / "workflows"
        guard = (workflows / "pr-target-guard.yml").read_text()
        types = re.search(r"^on:\n  pull_request:\n    types: \[(.+)\]$", guard, re.M).group(1)
        self.assertEqual(["opened", "synchronize", "reopened", "edited"],
                         [value.strip() for value in types.split(",")])
        self.assertIn("name: ${{ github.event_name == 'workflow_run' && 'recheck-pr-target' || 'check-pr-target' }}", guard)
        self.assertIn("actions: read", guard)
        self.assertIn("pull-requests: read", guard)
        self.assertIn("statuses: write", guard)
        self.assertIn("ci-policy.py verify", guard)
        self.assertIn('--name ci-plan', guard)
        self.assertIn("workflows/server-ci.yml/runs", guard)
        self.assertIn("workflow_run:", guard)
        self.assertIn('workflows: ["HugeGraph-Server CI"]', guard)
        self.assertIn("types: [completed]", guard)
        self.assertIn("display_title", guard)
        self.assertIn("contains(github.event.workflow_run.display_title, ' PR #')",
                      yaml.safe_load(guard)["jobs"]["target"]["if"])
        self.assertIn('endswith("PR #" + $pr)', guard)
        self.assertIn("legacy runs", guard)
        self.assertIn("Report recheck result on the PR head", guard)
        self.assertIn("repos/$GITHUB_REPOSITORY/statuses/$HEAD_SHA", guard)
        self.assertIn("context=\"check-pr-target\"", guard)
        self.assertIn("pulls/$pr", guard)
        self.assertIn(".head.sha", guard)
        self.assertIn('.conclusion // "none"', guard)
        self.assertIn("Push a commit (or reopen the PR)", guard)
        # The guard must not borrow the Server CI check names, or an edit would shadow them.
        self.assertNotRegex(guard, r"(?m)^    name: (check-license|server-result|preflight)$")
        self.assertEqual(set(), policy.select("server", [".github/workflows/pr-target-guard.yml"]))

    def run_target_guard(self, runs, plans=None, verify_exit=0, env=None):
        workflows = Path(__file__).resolve().parents[1] / "workflows"
        guard = (workflows / "pr-target-guard.yml").read_text()
        step = next(step for step in guard.split("\n      - ") if step.startswith(
            "name: Revalidate the recorded Server CI plan\n"))
        code = textwrap.dedent(step.split("        run: |\n", 1)[1])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / "bin"
            binary.mkdir()
            runner = root / "runner"
            runner.mkdir()
            calls = root / "gh-calls.jsonl"
            verify_calls = root / "verify-calls.txt"
            gh = binary / "gh"
            gh.write_text(
                f"#!{sys.executable}\n"
                "import json, os, pathlib, sys\n"
                "args = sys.argv[1:]\n"
                "with open(os.environ['GH_CALLS'], 'a') as output:\n"
                "    output.write(json.dumps(args) + '\\n')\n"
                "if args[0] == 'api':\n"
                "    sys.stdout.write(os.environ['RUNS_JSON'])\n"
                "elif args[0] == 'run' and args[1] == 'download':\n"
                "    plans = json.loads(os.environ['PLANS'])\n"
                "    if args[2] not in plans or plans[args[2]] is None:\n"
                "        sys.exit(1)\n"
                "    directory = pathlib.Path(args[args.index('--dir') + 1])\n"
                "    directory.mkdir(parents=True, exist_ok=True)\n"
                "    (directory / 'ci-plan.json').write_text(plans[args[2]])\n"
                "else:\n"
                "    sys.exit(2)\n")
            gh.chmod(0o755)
            python = binary / "python3"
            python.write_text(
                "#!/bin/sh\n"
                "printf '%s\\n' \"$*\" >> \"$VERIFY_CALLS\"\n"
                "if [ -n \"${VERIFY_OUTPUT:-}\" ]; then printf '%s\\n' \"$VERIFY_OUTPUT\" >&2; fi\n"
                "exit \"${VERIFY_EXIT:-0}\"\n")
            python.chmod(0o755)
            environment = {**os.environ,
                "PATH": str(binary) + os.pathsep + os.environ["PATH"],
                "GH_TOKEN": "token", "GITHUB_REPOSITORY": "apache/hugegraph",
                "HEAD_SHA": "head", "PR_NUMBER": "7",
                "HEAD_REPO": "alice/hugegraph", "HEAD_REF": "feature",
                "RUN_PR_NUMBER": "",
                "RUNNER_TEMP": str(runner), "RUNS_JSON": json.dumps({"workflow_runs": runs}),
                "PLANS": json.dumps(plans or {}), "GH_CALLS": str(calls),
                "VERIFY_CALLS": str(verify_calls), "VERIFY_EXIT": str(verify_exit),
                "VERIFY_OUTPUT": "", **(env or {})}
            result = subprocess.run(["bash", "-c", code], capture_output=True, text=True, env=environment)
            gh_calls = [json.loads(line) for line in calls.read_text().splitlines()] if calls.exists() else []
            verifies = verify_calls.read_text().splitlines() if verify_calls.exists() else []
            return result, gh_calls, verifies

    def test_target_guard_matches_pr_head_runs_and_fails_closed_without_fallback(self):
        def run(run_id, **fields):
            value = {"id": run_id, "status": "completed", "conclusion": "success",
                     "event": "pull_request", "head_branch": "feature",
                     "display_title": "HugeGraph-Server CI PR #7",
                     "head_repository": {"full_name": "alice/hugegraph"},
                     "pull_requests": [], "created_at": "2026-12-13T00:00:00Z"}
            value.update(fields)
            return value
        plan7 = json.dumps({"pr": 7})
        later = "2026-12-13T01:00:00Z"

        # Fork runs have an empty pull_requests list and still match this PR's head.
        result, gh_calls, verifies = self.run_target_guard([run(100)], {"100": plan7})
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual(1, len(verifies))
        self.assertIn("ci-policy.py verify --plan", verifies[0])
        self.assertIn("--pr 7", verifies[0])
        self.assertIn("head_sha=head", gh_calls[0][1])

        # Same-repo PR runs match the PR number recorded in the run name as well.
        same_repo = run(101, head_branch="shared", pull_requests=[{"number": 7}])
        result, _, verifies = self.run_target_guard([same_repo], {"101": plan7})
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual(1, len(verifies))

        # A pending run of this PR has a null conclusion and must not shift fields.
        pending = run(102, status="in_progress", conclusion=None, created_at=later)
        result, gh_calls, verifies = self.run_target_guard([pending])
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual([], verifies)
        self.assertFalse(any(call[:2] == ["run", "download"] for call in gh_calls))
        self.assertIn("run 102 for this PR is in_progress", result.stdout)
        self.assertIn("runs again when the workflow completes", result.stdout)

        # Another PR's pending run on the same head branch cannot skip this PR's stale plan.
        other_pending = run(103, status="queued", conclusion=None, head_branch="shared",
                            display_title="HugeGraph-Server CI PR #8",
                            created_at="2026-12-13T02:00:00Z")
        stale = run(104, created_at="2026-12-13T01:00:00Z")
        retarget = "ci_policy.StaleInputError: PR inputs changed; refresh the branch and start a new PR run"
        result, _, verifies = self.run_target_guard(
            [other_pending, stale], {"103": plan7, "104": plan7}, verify_exit=3,
            env={"VERIFY_OUTPUT": retarget})
        self.assertEqual(3, result.returncode, result.stdout + result.stderr)
        self.assertEqual(1, len(verifies))
        self.assertIn("plan-104", verifies[0])
        self.assertIn("PR inputs changed", result.stdout)
        self.assertIn("Push a commit (or reopen the PR)", result.stdout)

        # Two PRs from one head branch are separated by the PR number in the run name.
        shared_stale = run(110, head_branch="shared", created_at="2026-12-13T05:00:00Z")
        other_pr_pending = run(111, status="in_progress", conclusion=None, head_branch="shared",
                               display_title="HugeGraph-Server CI PR #8",
                               created_at="2026-12-13T06:00:00Z")
        result, _, verifies = self.run_target_guard(
            [other_pr_pending, shared_stale], {"111": plan7, "110": plan7}, verify_exit=3,
            env={"VERIFY_OUTPUT": retarget})
        self.assertEqual(3, result.returncode, result.stdout + result.stderr)
        self.assertEqual(1, len(verifies))
        self.assertIn("plan-110", verifies[0])

        # A newer completed run for another PR with the same head cannot shadow this PR's run.
        other_pr_newer = run(112, head_branch="shared", display_title="HugeGraph-Server CI PR #8",
                             created_at="2026-12-13T07:00:00Z")
        result, gh_calls, verifies = self.run_target_guard(
            [other_pr_newer, shared_stale], {"112": json.dumps({"pr": 8}), "110": plan7})
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual(1, len(verifies))
        self.assertIn("plan-110", verifies[0])
        self.assertEqual(["110"], [call[2] for call in gh_calls if call[:2] == ["run", "download"]])

        # A pending run for another PR only is not this PR's run at all.
        result, _, verifies = self.run_target_guard([other_pending], {"103": plan7})
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual([], verifies)
        self.assertIn("No HugeGraph-Server CI plan is recorded", result.stdout)

        # The newest completed plan is authoritative; never fall back to an older one.
        missing_plan = run(105, created_at="2026-12-13T02:00:00Z")
        result, gh_calls, verifies = self.run_target_guard(
            [missing_plan, stale], {"104": plan7})
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertEqual([], verifies)
        self.assertEqual(["105"], [call[2] for call in gh_calls if call[:2] == ["run", "download"]])
        self.assertIn("has no readable ci-plan artifact", result.stdout)
        self.assertIn("Push a commit (or reopen the PR)", result.stdout)

        wrong_pr = run(106, created_at="2026-12-13T03:00:00Z")
        result, _, verifies = self.run_target_guard(
            [wrong_pr, stale], {"106": json.dumps({"pr": 8}), "104": plan7})
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertEqual([], verifies)

        # An unapproved fork run has not produced a plan yet and does not false-fail.
        waiting = run(107, conclusion="action_required", created_at="2026-12-13T04:00:00Z")
        result, gh_calls, verifies = self.run_target_guard([waiting, stale], {"104": plan7})
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual([], verifies)
        self.assertFalse(any(call[:2] == ["run", "download"] for call in gh_calls))
        self.assertIn("run 107 for this PR awaits approval", result.stdout)

        # Push events and unrelated heads are ignored.
        push_run = run(108, event="push", created_at="2026-12-13T05:00:00Z")
        result, _, verifies = self.run_target_guard([push_run], {"108": plan7})
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual([], verifies)

        # A retarget or rewrite rejected by verify includes the verify message and remedy.
        result, _, verifies = self.run_target_guard(
            [run(109)], {"109": plan7}, verify_exit=1, env={"VERIFY_OUTPUT": retarget})
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertEqual(1, len(verifies))
        self.assertIn(retarget, result.stdout)
        self.assertIn("Push a commit (or reopen the PR)", result.stdout)

        # A transient verify failure reports its own error instead of asking for a push.
        transient = "ci_policy.StaleInputError: PR target branch could not be fetched; retry when it is available"
        result, _, verifies = self.run_target_guard(
            [run(113)], {"113": plan7}, verify_exit=1, env={"VERIFY_OUTPUT": transient})
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertEqual(1, len(verifies))
        self.assertIn(transient, result.stdout)
        self.assertNotIn("Push a commit (or reopen the PR)", result.stdout)

        # A workflow_run completion resolves the PR number from the run name and revalidates.
        result, _, verifies = self.run_target_guard(
            [run(114)], {"114": plan7},
            env={"PR_NUMBER": "", "RUN_TITLE": "HugeGraph-Server CI PR #7",
                 "RUN_PR_NUMBER": "177"})
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual(1, len(verifies))
        self.assertIn("plan-114", verifies[0])
        self.assertIn("--pr 7", verifies[0])

        # The pull_requests fallback applies only when the title has no PR suffix.
        result, _, verifies = self.run_target_guard(
            [run(115)], {"115": plan7},
            env={"PR_NUMBER": "", "RUN_TITLE": "HugeGraph-Server CI",
                 "RUN_PR_NUMBER": "7"})
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual(1, len(verifies))
        self.assertIn("plan-115", verifies[0])
        self.assertIn("--pr 7", verifies[0])

    def test_target_guard_handles_legacy_runs_and_reports_on_the_pr_head(self):
        def run(run_id, **fields):
            value = {"id": run_id, "status": "completed", "conclusion": "success",
                     "event": "pull_request", "head_branch": "feature",
                     "display_title": "HugeGraph-Server CI PR #7",
                     "head_repository": {"full_name": "alice/hugegraph"},
                     "pull_requests": [], "created_at": "2026-12-13T00:00:00Z"}
            value.update(fields)
            return value

        # A fresh PR with no Server CI run yet passes without needing a plan.
        result, _, verifies = self.run_target_guard([])
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual([], verifies)
        self.assertIn("No HugeGraph-Server CI plan is recorded", result.stdout)

        # A legacy run without the PR suffix cannot be attributed to a PR; fail closed.
        legacy = run(120, display_title="fix table: keep legacy run title")
        result, gh_calls, verifies = self.run_target_guard([legacy], {"120": json.dumps({"pr": 7})})
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertEqual([], verifies)
        self.assertFalse(any(call[:2] == ["run", "download"] for call in gh_calls))
        self.assertIn("legacy runs", result.stdout)
        self.assertIn("Push a commit (or reopen the PR)", result.stdout)

        # A matching run newer than a legacy run remains usable.
        matching = run(121, created_at="2026-12-13T01:00:00Z")
        result, _, verifies = self.run_target_guard(
            [matching, legacy], {"121": json.dumps({"pr": 7})})
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual(1, len(verifies))
        self.assertIn("plan-121", verifies[0])

        guard = (Path(__file__).resolve().parents[1] / "workflows/pr-target-guard.yml").read_text()
        # Read the value GitHub sees: a regex on the text misses that YAML cuts
        # an unquoted value at " #".
        job_if = yaml.safe_load(guard)["jobs"]["target"]["if"]
        base = {"github.event_name": "workflow_run",
                "github.event.pull_request.state": "open",
                "github.event.workflow_run.event": "pull_request"}
        self.assertFalse(self.workflow_expression(job_if, {
            **base, "github.event.workflow_run.display_title": "fix table: keep legacy run title"}))
        self.assertFalse(self.workflow_expression(job_if, {
            **base, "github.event.workflow_run.display_title": "PR # note before title"}))
        self.assertTrue(self.workflow_expression(job_if, {
            **base, "github.event.workflow_run.display_title": "HugeGraph-Server CI PR #7"}))
        self.assertIn("workflow_dispatch:", guard)
        self.assertIn("pr_number:", guard)
        self.assertIn("if: ${{ always() && github.event_name != 'pull_request' }}", guard)
        for outcome, state in (("success", "success"), ("failure", "failure")):
            result, logged, statuses = self.run_target_guard_report(outcome, "7", [])
            self.assertEqual(0, result.returncode, result.stdout + result.stderr)
            lookups = [call for call in logged
                       if call[:2] == ["api", "repos/apache/hugegraph/pulls/7"]]
            self.assertEqual(1, len(lookups))
            posts = [call for call in logged if call[:2] == ["api", "-X"]]
            self.assertEqual(2, len(posts))
            per_pr, aggregate = posts
            self.assertEqual(["api", "-X", "POST", "repos/apache/hugegraph/statuses/head"],
                             per_pr[:4])
            self.assertIn(f"state={state}", per_pr)
            self.assertIn("context=check-pr-target/pr-7", per_pr)
            self.assertIn("target_url=https://github.com/apache/hugegraph/actions/runs/99", per_pr)
            self.assertIn(f"state={state}", aggregate)
            self.assertIn("context=check-pr-target", aggregate)
            self.assertEqual(state, statuses[-1]["state"])
            self.assertEqual("check-pr-target", statuses[-1]["context"])

    def run_target_guard_report(self, outcome, pr_number, statuses, pulls=None):
        result, logged, statuses = self.run_target_guard_step(
            "target", "Report recheck result on the PR head", statuses, pulls,
            {"PR_NUMBER": pr_number, "VERIFY_OUTCOME": outcome})
        if result.returncode != 0:
            return result, logged, statuses
        result, more, statuses = self.run_target_guard_aggregate(statuses, pulls)
        return result, logged + more, statuses

    def run_target_guard_aggregate(self, statuses, pulls=None, after_read=None):
        return self.run_target_guard_step(
            "aggregate", "Report the aggregate result on the PR head", statuses, pulls,
            {"GH_AFTER_READ": json.dumps(after_read or [])})

    def run_target_guard_step(self, job, name, statuses, pulls, env):
        workflows = Path(__file__).resolve().parents[1] / "workflows"
        guard = yaml.safe_load((workflows / "pr-target-guard.yml").read_text())
        code = next(step["run"] for step in guard["jobs"][job]["steps"] if step["name"] == name)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / "bin"
            binary.mkdir()
            calls = root / "gh-calls.jsonl"
            state = root / "statuses.json"
            state.write_text(json.dumps(statuses))
            gh = binary / "gh"
            gh.write_text(
                f"#!{sys.executable}\n"
                "import json, os, pathlib, sys\n"
                "args = sys.argv[1:]\n"
                "with open(os.environ['GH_CALLS'], 'a') as output:\n"
                "    output.write(json.dumps(args) + '\\n')\n"
                "path = pathlib.Path(os.environ['GH_STATUSES'])\n"
                "items = json.loads(path.read_text())\n"
                "if args[0] == 'api' and 'POST' in args:\n"
                "    fields = {args[i + 1].split('=', 1)[0]: args[i + 1].split('=', 1)[1]\n"
                "              for i in range(len(args) - 1) if args[i] == '-f'}\n"
                "    next_id = max([item.get('id', 0) for item in items] + [0]) + 1\n"
                "    items.append({'context': fields['context'], 'state': fields['state'],\n"
                "                  'id': next_id, 'created_at': '2026-12-20T00:00:%02dZ' % next_id,\n"
                "                  'description': fields.get('description', ''),\n"
                "                  'target_url': fields.get('target_url', '')})\n"
                "    path.write_text(json.dumps(items))\n"
                "elif args[0] == 'api' and '/pulls/' in args[1]:\n"
                "    pulls = json.loads(os.environ['GH_PULLS'])\n"
                "    pr = args[1].rsplit('/', 1)[1]\n"
                "    if pr not in pulls:\n"
                "        value = {'state': 'open', 'head': {'sha': 'head'}}\n"
                "    elif pulls[pr] is None:\n"
                "        sys.exit(1)\n"
                "    else:\n"
                "        value = pulls[pr]\n"
                "    if '--jq' in args:\n"
                "        sys.stdout.write('%s\\t%s' % (value['state'], value['head']['sha']))\n"
                "    else:\n"
                "        sys.stdout.write(json.dumps(value))\n"
                "elif args[0] == 'api':\n"
                "    newest = items[::-1]\n"
                "    pages = [newest[i:i + 100] for i in range(0, len(newest), 100)] or [[]]\n"
                "    for page in pages if '--paginate' in args else pages[:1]:\n"
                "        sys.stdout.write(json.dumps(page))\n"
                "    path.write_text(json.dumps(items + json.loads(os.environ['GH_AFTER_READ'])))\n"
                "else:\n"
                "    sys.exit(2)\n")
            gh.chmod(0o755)
            environment = {
                **os.environ, "PATH": str(binary) + os.pathsep + os.environ["PATH"],
                "GH_TOKEN": "token", "GITHUB_REPOSITORY": "apache/hugegraph",
                "GITHUB_SERVER_URL": "https://github.com", "GITHUB_RUN_ID": "99",
                "HEAD_SHA": "head", "RUN_TITLE": "", "RUN_PR_NUMBER": "",
                "GITHUB_OUTPUT": str(root / "output"), "GH_AFTER_READ": "[]",
                "GH_CALLS": str(calls), "GH_STATUSES": str(state),
                "GH_PULLS": json.dumps(pulls or {}), **env}
            result = subprocess.run(["bash", "-c", code], capture_output=True, text=True,
                                    env=environment)
            logged = [json.loads(line) for line in calls.read_text().splitlines()] if calls.exists() else []
            return result, logged, json.loads(state.read_text())

    def test_target_guard_keeps_shared_head_aggregate_failed_until_fixed(self):
        # PR 7 fails on a shared head: the aggregate required status fails.
        result, _, statuses = self.run_target_guard_report("failure", "7", [])
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        aggregate = next(s for s in reversed(statuses) if s["context"] == "check-pr-target")
        self.assertEqual("failure", aggregate["state"])

        # PR 8 then passes on the same head: its success must not clear PR 7's failure.
        result, _, statuses = self.run_target_guard_report("success", "8", statuses)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        aggregate = next(s for s in reversed(statuses) if s["context"] == "check-pr-target")
        self.assertEqual("failure", aggregate["state"])
        pr8 = next(s for s in reversed(statuses) if s["context"] == "check-pr-target/pr-8")
        self.assertEqual("success", pr8["state"])

        # A later successful check for PR 7 clears the failed status on both contexts.
        result, _, statuses = self.run_target_guard_report("success", "7", statuses)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        aggregate = next(s for s in reversed(statuses) if s["context"] == "check-pr-target")
        self.assertEqual("success", aggregate["state"])
        pr7 = next(s for s in reversed(statuses) if s["context"] == "check-pr-target/pr-7")
        self.assertEqual("success", pr7["state"])

    def test_target_guard_serializes_the_aggregate_per_head(self):
        workflows = Path(__file__).resolve().parents[1] / "workflows"
        jobs = yaml.safe_load((workflows / "pr-target-guard.yml").read_text())["jobs"]
        self.assertEqual({"group": "pr-target-aggregate-${{ needs.target.outputs.head_sha }}",
                          "cancel-in-progress": False}, jobs["aggregate"]["concurrency"])
        self.assertEqual("target", jobs["aggregate"]["needs"])
        self.assertNotIn('context="check-pr-target"',
                         "".join(step.get("run", "") for step in jobs["target"]["steps"]))

        # PR 7 records its failure after PR 8's aggregate has read the statuses.
        passed = {"context": "check-pr-target/pr-8", "state": "success", "id": 1,
                  "created_at": "2026-12-20T00:00:01Z"}
        failed = {"context": "check-pr-target/pr-7", "state": "failure", "id": 2,
                  "created_at": "2026-12-20T00:00:02Z"}
        result, _, statuses = self.run_target_guard_aggregate([passed], after_read=[failed])
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn(failed, statuses)

        # PR 7's own aggregate runs after it, and its failure is the last word.
        result, _, statuses = self.run_target_guard_aggregate(statuses)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual(("check-pr-target", "failure"),
                         (statuses[-1]["context"], statuses[-1]["state"]))

    def test_target_guard_aggregate_reads_every_status_page(self):
        failed = {"context": "check-pr-target/pr-7", "state": "failure", "id": 1,
                  "created_at": "2026-12-19T00:00:00Z"}
        newer = [{"context": "check-pr-target/pr-8", "state": "success", "id": 2 + i,
                  "created_at": "2026-12-20T00:%02d:%02dZ" % divmod(i, 60)} for i in range(150)]
        result, _, statuses = self.run_target_guard_report("success", "8", [failed] + newer)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual(("check-pr-target", "failure"),
                         (statuses[-1]["context"], statuses[-1]["state"]))

    def test_target_guard_ignores_closed_and_retargeted_pr_statuses(self):
        # PR 7 fails on the shared head, then closes; PR 8 passing clears the aggregate.
        result, _, statuses = self.run_target_guard_report("failure", "7", [])
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        result, _, statuses = self.run_target_guard_report(
            "success", "8", statuses,
            {"7": {"state": "closed", "head": {"sha": "head"}}})
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        aggregate = next(s for s in reversed(statuses) if s["context"] == "check-pr-target")
        self.assertEqual("success", aggregate["state"])

        # A failure from another PR no longer on this head does not block this head.
        result, _, statuses = self.run_target_guard_report("failure", "7", [])
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        result, _, statuses = self.run_target_guard_report(
            "success", "8", statuses,
            {"7": {"state": "open", "head": {"sha": "old-head"}}})
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        aggregate = next(s for s in reversed(statuses) if s["context"] == "check-pr-target")
        self.assertEqual("success", aggregate["state"])

        # If a PR lookup fails, the aggregate fails closed instead of dropping it.
        result, _, statuses = self.run_target_guard_report("failure", "7", [])
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        result, _, statuses = self.run_target_guard_report(
            "success", "8", statuses,
            {"7": None})
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        aggregate = next(s for s in reversed(statuses) if s["context"] == "check-pr-target")
        self.assertEqual("failure", aggregate["state"])

    def test_distributed_checks_keep_exactly_one_host_and_preserve_struct_fallback(self):
        workflow = (Path(__file__).resolve().parents[1] / "workflows/pd-store-ci.yml").read_text()
        jobs = dict(re.findall(r"^  ([\w-]+):\n(.*?)(?=^  [\w-]+:\n|\Z)",
                               workflow.split("\njobs:\n", 1)[1], re.M | re.S))
        for mask in range(16):
            values = {"inputs.run-" + name: bool(mask & (1 << index))
                      for index, name in enumerate(["struct", "pd", "store", "hstore"])}
            active = {name: body for name, body in jobs.items() if self.workflow_expression(
                re.search(r"^    if: (.+)$", body, re.M).group(1), values)}
            hosts = []
            for name, body in active.items():
                for step in body.split("\n      - "):
                    if "uses: ./.github/actions/rocksdb-compatibility" in step:
                        condition = re.search(r"^        if: (.+)$", step, re.M).group(1)
                        if self.workflow_expression(condition, values):
                            hosts.append(name)
            with self.subTest(inputs=values):
                expected = [name for name in ["pd", "store", "hstore"] if values["inputs.run-" + name]][:1]
                self.assertEqual(expected, hosts)
                self.assertEqual(values["inputs.run-struct"] and not values["inputs.run-store"], "struct" in active)
                if values["inputs.run-struct"] or values["inputs.run-store"]:
                    host = active["store" if values["inputs.run-store"] else "struct"]
                    for script in ["test-stop-hugegraph-store.sh", "test-check-java-runtime-logs.sh",
                                   "test-check-jacoco-report.sh", "test-codecov-upload-config.sh",
                                   "test-tinkerpop-reports.sh"]:
                        self.assertIn(script, host)
                        if values["inputs.run-store"]:
                            step = next(step for step in host.split("\n      - ") if script in step)
                            self.assertIn("if: ${{ !cancelled() }}", step)
                    self.assertIn("Run hugegraph-struct test", host)

    def test_store_upload_cannot_contaminate_later_maven_checks(self):
        workflow = (Path(__file__).resolve().parents[1] / "workflows/pd-store-ci.yml").read_text()
        store = workflow.split("\n  store:\n", 1)[1].split("\n  hstore:\n", 1)[0]
        upload = store.index("      - name: Upload coverage to Codecov\n")
        self.assertLess(store.index("      - name: Run hugegraph-struct test\n"), upload)
        self.assertNotIn("mvn ", store[upload:])
        self.assertIn("id: store-coverage", store)
        condition = re.search(r"^        if: (.+)$", store[upload:], re.M).group(1)
        self.assertIn("!cancelled()", condition)
        for outcome in ["success", "failure", "skipped", ""]:
            self.assertEqual(outcome == "success", self.workflow_expression(condition,
                             {"steps.store-coverage.outcome": outcome}))

    def test_rocksdb_created_ref_skips_comparison_but_rejects_invalid_revisions(self):
        action = (Path(__file__).resolve().parents[1] / "actions/rocksdb-compatibility/action.yml").read_text()
        steps = action.split("\n    - ")[1:]
        code = textwrap.dedent(steps[0].split("      run: |\n", 1)[1])
        zero, before, after = "0" * 40, "a" * 40, "b" * 40
        cases = [("push", before, after, "true"), ("pull_request", before, after, "true"),
                 ("push", zero, after, "false"), ("pull_request", zero, after, None),
                 ("push", "0" * 39, after, None), ("push", "bad", after, None),
                 ("push", zero, "bad", None), ("push", zero, zero, None),
                 ("push", before, zero, None), ("push", before, "", None)]
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output"
            for event, base, head, compare in cases:
                output.write_text("")
                result = subprocess.run(["bash", "-e", "-c", code], capture_output=True, text=True,
                                        env={**os.environ, "GITHUB_EVENT_NAME": event, "BEFORE_SHA": base,
                                             "AFTER_SHA": head, "GITHUB_OUTPUT": str(output)})
                with self.subTest(event=event, before=base, after=head):
                    self.assertEqual(compare is not None, result.returncode == 0, result.stderr)
                    self.assertEqual("" if compare is None else f"compare={compare}\n", output.read_text())
                    self.assertEqual(compare == "false", "::notice::" in result.stdout)
                    for step in steps[1:]:
                        condition = re.search(r"^      if: (.+)$", step, re.M).group(1)
                        enabled = self.workflow_expression(condition.replace("always()", "true"),
                            {"steps.revisions.outputs.compare": compare or ""})
                        self.assertEqual(compare == "true", enabled, step.splitlines()[0])

    def test_coordinator_reads_and_validates_real_java_input(self):
        workflow = (Path(__file__).resolve().parents[1] / "workflows/server-ci.yml").read_text()
        code = workflow.split("python3 - <<'PYTHON'\n", 1)[1].split("\n          PYTHON", 1)[0]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            java = root / ".github/workflows/.java-version"
            java.parent.mkdir(parents=True)
            output = root / "outputs.txt"
            for version in ["17", "17.0.20", "21.0.1", "", "bad", '17\n21']:
                java.write_text(version)
                result = subprocess.run(["python3", "-c", textwrap.dedent(code)], cwd=root,
                                        env={**os.environ, "GITHUB_OUTPUT": str(output)}, capture_output=True, text=True)
                with self.subTest(version=version):
                    self.assertEqual(version in {"17", "17.0.20", "21.0.1"}, result.returncode == 0, result.stderr)
            self.assertEqual(['versions=["17"]', 'versions=["17.0.20"]', 'versions=["21.0.1"]'],
                             output.read_text().splitlines())

    def test_real_git_document_modes_renames_and_cli_outputs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture = GitFixture(root)
            base = fixture.commit("README.md", "base", "base")
            fixture.commit("README.md", "docs", "docs")
            self.assertEqual([], fixture.plan({"before": base, "ref": "refs/heads/master"})["expected"])
            (root / "README.md").chmod(0o755)
            fixture.git("add", ".")
            fixture.git("commit", "-qm", "executable prose")
            unsafe = fixture.plan({"before": base, "ref": "refs/heads/feature"})
            self.assertEqual(policy.MAINLINE, set(unsafe["selected"]))
            (root / "README.md").unlink()
            (root / "README.md").symlink_to("target.txt")
            fixture.git("add", ".")
            fixture.git("commit", "-qm", "symlink prose")
            self.assertEqual(policy.MAINLINE, set(fixture.plan({"before": base})["selected"]))
            before = fixture.commit("hugegraph-server/A.java", "source", "source")
            (root / "docs").mkdir()
            fixture.git("mv", "hugegraph-server/A.java", "docs/renamed.md")
            fixture.git("commit", "-qm", "rename source to prose")
            self.assertTrue(fixture.plan({"before": before})["server"])
            event = root / "event.json"
            event.write_text("{}")
            output = root / "outputs.txt"
            subprocess.run(["python3", str(Path(policy.__file__).resolve()), "plan", "--project", "server",
                            "--repository", "apache/server", "--event-path", str(event), "--event-name", "schedule",
                            "--output", str(root / "plan.json")], cwd=root, check=True,
                           env={**os.environ, "GITHUB_OUTPUT": str(output)})
            self.assertIn("macos_full=true\n", output.read_text())
            self.assertIn("pd_store=true\n", output.read_text())
            self.assertNotIn("compatibility=", output.read_text())
            self.assertEqual(set(policy.MODULES["server"]), set(json.loads((root / "plan.json").read_text())["selected"]))

    def test_cumulative_pr_snapshot_keeps_source_after_document_commit_and_checks_current_head(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture = GitFixture(Path(directory))
            base = fixture.commit("README.md", "base", "base")
            fixture.git("checkout", "-qb", "feature")
            fixture.commit("hugegraph-server/A.java", "source", "source")
            head = fixture.commit("README.md", "docs after source", "docs")
            merge = fixture.git("commit-tree", fixture.git("rev-parse", "HEAD^{tree}"),
                                "-p", base, "-p", head, "-m", "PR merge")
            fixture.git("checkout", "--detach", "-q", merge)
            live = {"number": 7, "state": "open", "head": {"sha": head, "ref": "feature",
                    "repo": {"full_name": "alice/server"}},
                    "base": {"sha": base, "ref": "master", "repo": {"full_name": "apache/server"}}}
            calls = []
            def fetch(path):
                calls.append(path)
                return live
            with patch.object(policy, "target_tip", return_value=base):
                plan = fixture.plan({"pull_request": live}, fetch)
            self.assertEqual(["repos/apache/server/pulls/7"], calls)
            self.assertTrue(plan["server"])
            self.assertFalse(plan["pd_store"])
            self.assertFalse(plan["security"])
            self.assertIn("hugegraph-server/A.java", plan["changedPaths"])
            for section, field, value in [("head", "sha", "new-head"), ("head", "ref", "other"),
                                          ("head", "repo", {"full_name": "other/fork"}),
                                          ("base", "ref", "other"),
                                          ("base", "repo", {"full_name": "other/target"})]:
                changed = dict(live, **{section: dict(live[section], **{field: value})})
                with self.subTest(section=section, field=field), self.assertRaises(policy.StaleInputError):
                    fixture.plan({"pull_request": live}, lambda _: changed)
            advanced = fixture.git("commit-tree", fixture.git("rev-parse", f"{base}^{{tree}}"),
                                   "-p", base, "-m", "target advanced")
            with patch.object(policy, "target_tip", return_value=advanced):
                advanced_plan = fixture.plan({"pull_request": live},
                                             lambda _: dict(live, base=dict(live["base"], sha=advanced)))
            self.assertEqual(base, advanced_plan["base"])
            rewritten = fixture.git("commit-tree", fixture.git("rev-parse", f"{base}^{{tree}}"),
                                    "-m", "target rewritten")
            with patch.object(policy, "target_tip", return_value=rewritten), \
                    self.assertRaises(policy.StaleInputError):
                fixture.plan({"pull_request": live},
                             lambda _: dict(live, base=dict(live["base"], sha=rewritten)))
            with self.assertRaises(policy.StaleInputError):
                fixture.plan({"pull_request": live}, lambda _: dict(live, state="closed"))
            fixture.git("checkout", "--detach", "-q", head)
            with self.assertRaises(policy.StaleInputError):
                fixture.plan({"pull_request": live}, fetch)

    def test_verify_target_fetches_advanced_target_and_rejects_rewrite(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "remote").mkdir()
            (root / "local").mkdir()
            remote = GitFixture(root / "remote")
            remote.git("symbolic-ref", "HEAD", "refs/heads/master")
            base = remote.commit("README.md", "base", "base")
            local = GitFixture(root / "local")
            local.git("remote", "add", "origin", str(root / "remote"))
            local.git("fetch", "--quiet", "origin", "master")

            advanced = remote.commit("README.md", "advanced", "target advanced")
            plan = {"base": base, "base_ref": "master", "pr": 7}
            live = {"base": {"sha": advanced, "ref": "master"}}
            with patch.object(policy, "git", side_effect=local.git):
                policy.verify_target(plan, live)
                self.assertTrue(policy.is_ancestor(base, advanced))

            rewritten = remote.git("commit-tree",
                                   remote.git("rev-parse", "master^{tree}"),
                                   "-m", "target rewritten")
            remote.git("update-ref", "refs/heads/master", rewritten)
            live = {"base": {"sha": rewritten, "ref": "master"}}
            with patch.object(policy, "git", side_effect=local.git), \
                    self.assertRaises(policy.StaleInputError):
                policy.verify_target(plan, live)

    def test_verify_target_ignores_stale_recorded_base_sha(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "remote").mkdir()
            (root / "local").mkdir()
            remote = GitFixture(root / "remote")
            remote.git("symbolic-ref", "HEAD", "refs/heads/master")
            base = remote.commit("README.md", "base", "base")
            advanced = remote.commit("README.md", "advanced", "target advanced")
            local = GitFixture(root / "local")
            local.git("remote", "add", "origin", str(root / "remote"))
            local.git("fetch", "--quiet", "origin", "master")

            # The API keeps the PR's recorded base, which can be older than the tested tip.
            plan = {"base": advanced, "base_ref": "master", "pr": 7}
            live = {"base": {"sha": base, "ref": "master"}}
            with patch.object(policy, "git", side_effect=local.git):
                policy.verify_target(plan, live)

    def test_verify_target_fails_closed_when_the_target_cannot_be_fetched(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture = GitFixture(Path(directory))
            base = fixture.commit("README.md", "base", "base")
            advanced = fixture.commit("README.md", "advanced", "target advanced")

            def git(*args):
                if args[0] == "fetch":
                    raise subprocess.CalledProcessError(1, args)
                return fixture.git(*args)

            plan = {"base": advanced, "base_ref": "master", "pr": 7}
            live = {"base": {"sha": base, "ref": "master"}}
            with patch.object(policy, "git", side_effect=git), \
                    self.assertRaises(policy.StaleInputError):
                policy.verify_target(plan, live)

    def test_is_ancestor_does_not_report_a_git_error_as_rewrite(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture = GitFixture(Path(directory))
            base = fixture.commit("README.md", "base", "base")
            with patch.object(policy, "git", side_effect=fixture.git), \
                    self.assertRaises(subprocess.CalledProcessError):
                policy.is_ancestor(base, "0" * 40)

    def test_verify_current_rejects_changed_target_ref(self):
        plan = {"pr": 7, "repository": "apache/server", "source": "alice/server",
                "branch": "feature", "base_ref": "master", "base": "base", "head": "head"}
        live = {"state": "open", "head": {"sha": "head", "ref": "feature",
                "repo": {"full_name": "alice/server"}},
                "base": {"sha": "base", "ref": "master",
                         "repo": {"full_name": "apache/server"}}}
        with patch.object(policy, "git", return_value=""):
            self.assertEqual(plan, policy.verify_current(plan, lambda _: live))
            changed = dict(live, base=dict(live["base"], ref="other"))
            with self.assertRaises(policy.StaleInputError):
                policy.verify_current(plan, lambda _: changed)

    def test_verify_current_rejects_a_plan_for_another_pr(self):
        plan = {"pr": 7, "repository": "apache/server", "source": "alice/server",
                "branch": "feature", "base_ref": "master", "base": "base", "head": "head"}
        live = {"state": "open", "head": {"sha": "head", "ref": "feature",
                "repo": {"full_name": "alice/server"}},
                "base": {"sha": "base", "ref": "master",
                         "repo": {"full_name": "apache/server"}}}
        with patch.object(policy, "git", return_value=""), \
                self.assertRaises(policy.StaleInputError):
            policy.verify_current(plan, lambda _: live, expected_pr=8)

    def test_verify_current_rejects_a_plan_without_base_ref(self):
        plan = {"pr": 7, "repository": "apache/server", "source": "alice/server",
                "branch": "feature", "base": "base", "head": "head"}
        live = {"state": "open", "head": {"sha": "head", "ref": "feature",
                "repo": {"full_name": "alice/server"}},
                "base": {"sha": "base", "ref": "master",
                         "repo": {"full_name": "apache/server"}}}
        with self.assertRaises(policy.StaleInputError):
            policy.verify_current(plan, lambda _: live)

    def test_queued_merge_uses_actual_target_parent_and_api_outage_keeps_pr_identity(self):
        live = {"number": 7, "state": "open", "head": {"sha": "head", "ref": "feature",
                "repo": {"full_name": "alice/server"}},
                "base": {"sha": "event-base", "ref": "master", "repo": {"full_name": "apache/server"}}}
        def git(*args):
            if args[0] == "show":
                return "current-base head"
            if args[0] == "diff":
                return "README.md"
            return "merge"
        with patch.dict(os.environ, {"GITHUB_SHA": "merge", "GITHUB_EVENT_NAME": ""}), patch.object(
                policy, "git", side_effect=git), patch.object(policy, "unsafe_documentation", return_value=False):
            plan = policy.create_plan("server", {"pull_request": live}, "apache/server", lambda _: live)
            self.assertEqual("current-base", plan["base"])
            self.assertEqual([], plan["expected"])
            def unavailable(_):
                raise subprocess.CalledProcessError(1, "gh")
            fallback = policy.create_plan("server", {"pull_request": live}, "apache/server", unavailable)
            self.assertEqual(policy.MAINLINE, set(fallback["selected"]))
            self.assertEqual((7, "alice/server", "feature", "current-base", "head"),
                             tuple(fallback[key] for key in ["pr", "source", "branch", "base", "head"]))
            for malformed in [{"pull_request": None}, {"pull_request": {}},
                              {"pull_request": dict(live, head=dict(live["head"], repo=None))}]:
                with self.subTest(event=malformed), self.assertRaises(policy.StaleInputError):
                    policy.create_plan("server", malformed, "apache/server", lambda _: self.fail("Invalid identity"))


if __name__ == "__main__":
    unittest.main()
