#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Check release preparation with tiny local files."""

import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import unittest
from xml.etree import ElementTree


ROOT = Path(__file__).resolve().parents[2]
VERSION = "0.0.0-fixture"
NAME = f"apache-hugegraph-{VERSION}"
MAVEN = {"m": "http://maven.apache.org/POM/4.0.0"}
MAVEN_FLAGS = ["mvn", "-B", "-ntp"]


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(value, encoding="utf-8")


def shim(directory, name, content):
    command = directory / name
    write(command, f"#!/usr/bin/env bash\n{content}\n")
    command.chmod(0o755)


def archive_members(archive):
    with tarfile.open(archive, "r:gz") as package:
        return {
            member.name: package.extractfile(member).read()
            for member in package
            if member.isfile()
        }


class ReleasePackagingTest(unittest.TestCase):

    def test_repack_uses_only_current_inputs(self):
        with tempfile.TemporaryDirectory(prefix="hugegraph release ") as directory:
            root = Path(directory)
            model = root / "effective.xml"
            result = subprocess.run(
                [*MAVEN_FLAGS, "-pl", "install-dist", "help:effective-pom", f"-Doutput={model}"],
                cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            )
            self.assertEqual(result.returncode, 0, result.stdout)
            plugins = ElementTree.parse(model).findall("./m:build/m:plugins/m:plugin", MAVEN)
            antrun = next(plugin for plugin in plugins
                          if plugin.findtext("m:artifactId", namespaces=MAVEN) == "maven-antrun-plugin")
            version = antrun.findtext("m:version", namespaces=MAVEN)
            write(root / "pom.xml", f"""
<project xmlns="{MAVEN['m']}">
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.apache.hugegraph</groupId>
  <artifactId>hugegraph</artifactId>
  <version>${{revision}}</version>
  <packaging>pom</packaging>
  <properties>
    <revision>{VERSION}</revision>
    <release.name>hugegraph</release.name>
    <shell-executable>bash</shell-executable>
  </properties>
</project>
""")
            module = root / "install-dist"
            module.mkdir()
            shutil.copyfile(ROOT / "install-dist/pom.xml", module / "pom.xml")
            goal = f"org.apache.maven.plugins:maven-antrun-plugin:{version}:run@default"
            command = [*MAVEN_FLAGS, "-f", str(module / "pom.xml"), f"-Drevision={VERSION}", goal]

            def build(env=None):
                return subprocess.run(command, cwd=root, env=env, text=True,
                                      stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

            components = {kind: f"apache-hugegraph-{kind}-{VERSION}"
                          for kind in ("pd", "store", "server")}
            for kind, name in components.items():
                write(root / f"hugegraph-{kind}" / name / "README", f"{kind} fixture")
            stale = root / "hugegraph-server" / components["server"] / "obsolete.jar"
            write(stale, "old library fixture")
            write(module / "release-docs/LICENSE", "current license fixture")
            obsolete_license = module / "release-docs/licenses/obsolete.txt"
            write(obsolete_license, "old license fixture")
            archive = root / "target" / f"{NAME}.tar.gz"
            result = build()
            self.assertEqual(result.returncode, 0, result.stdout)
            first = archive_members(archive)
            self.assertIn(f"./{NAME}/{components['server']}/obsolete.jar", first)
            self.assertIn(f"./{NAME}/licenses/obsolete.txt", first)

            stale.unlink()
            write(module / "release-docs/licenses/current.txt", "new license fixture")
            obsolete_license.unlink()
            write(root / "hugegraph-store" / components["store"] / "README", "updated store")
            local_runtime = root / NAME / components["server"] / "local-runtime.txt"
            write(local_runtime, "local runtime fixture")
            result = build()
            self.assertEqual(result.returncode, 0, result.stdout)
            second = archive_members(archive)
            self.assertEqual(second, {
                f"./{NAME}/{components['pd']}/README": b"pd fixture",
                f"./{NAME}/{components['store']}/README": b"updated store",
                f"./{NAME}/{components['server']}/README": b"server fixture",
                f"./{NAME}/LICENSE": b"current license fixture",
                f"./{NAME}/licenses/current.txt": b"new license fixture",
            })
            self.assertEqual(local_runtime.read_text(), "local runtime fixture")
            self.assertEqual((root / NAME / components["store"] / "README").read_text(),
                             "updated store")

            original_archive = archive.read_bytes()
            shims = root / "shims"
            shim(shims, "tar",
                 'printf "partial archive" > "$2"; printf "fixture tar failure\n" >&2; exit 23')
            env = dict(os.environ, PATH=f"{shims}{os.pathsep}{os.environ['PATH']}")
            result = build(env)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("fixture tar failure", result.stdout)
            self.assertEqual(archive.read_bytes(), original_archive)
            self.assertEqual(list(archive.parent.iterdir()), [archive])
            self.assertFalse(list((module / "target").glob("package-dist-*.sh")))

            checkout_dist = root / NAME
            checkout_dist.rename(root / "previous-checkout-copy")
            write(checkout_dist, "unexpected file")
            result = build(env)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("Checkout distribution path must be a real directory", result.stdout)
            self.assertNotIn("fixture tar failure", result.stdout)
            self.assertEqual(checkout_dist.read_text(), "unexpected file")
            self.assertEqual(archive.read_bytes(), original_archive)
            self.assertEqual(list(archive.parent.iterdir()), [archive])

    def test_invalid_release_inputs_preserve_previous_stage(self):
        with tempfile.TemporaryDirectory(prefix="hugegraph release ") as directory:
            root = Path(directory)
            scripts = root / "install-dist/scripts"
            scripts.mkdir(parents=True)
            release = scripts / "apache-release.sh"
            shutil.copyfile(ROOT / "install-dist/scripts/apache-release.sh", release)
            sentinel = scripts / "dist/apache-hugegraph" / f"{NAME}-src.tar.gz.asc"
            write(sentinel, "previous release fixture")
            shims = root / "shims"
            marker = root / "unexpected-command"
            for name in ("git", "gpg", "shasum", "svn"):
                shim(shims, name, 'printf "unexpected call\n" > "$UNEXPECTED_COMMAND"; exit 99')
            env = dict(os.environ, PATH=f"{shims}{os.pathsep}{os.environ['PATH']}",
                       UNEXPECTED_COMMAND=str(marker), GPG_OPT="")
            command = ["bash", str(release), VERSION]
            result = subprocess.run(command, cwd=root, env=env, text=True, capture_output=True)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn(f"Required HugeGraph binary archive is missing or unreadable: "
                          f"../../target/{NAME}.tar.gz", result.stderr)
            self.assertEqual(sentinel.read_text(), "previous release fixture")
            self.assertFalse(marker.exists())

            binary = root / "target" / f"{NAME}.tar.gz"
            write(binary, "existing binary fixture")
            shim(shims, "git",
                 f'''if [[ "$*" == "rev-parse --verify --quiet release-{VERSION}^{{commit}}" ]]; then
    exit 1
fi
printf "unexpected call\n" > "$UNEXPECTED_COMMAND"
exit 99''')
            result = subprocess.run(command, cwd=root, env=env, text=True, capture_output=True)
            self.assertEqual(sentinel.read_text(), "previous release fixture")
            self.assertEqual(binary.read_text(), "existing binary fixture")
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn(f"Unable to resolve local release branch 'release-{VERSION}'", result.stderr)
            self.assertFalse(marker.exists())


if __name__ == "__main__":
    unittest.main()
