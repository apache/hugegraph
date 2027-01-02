#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Exercise the rendered Server local-cache wrapper in its JDK environment.

The wrapper cases drive the rendered Pod command against a fixture tree through
the small file interface below, so the same assertions run against a JDK
checkout in CI and against a real Server image in a cluster. Every path the
cases use is absolute, which keeps both backends interchangeable.
"""

import hashlib
import os
import re
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

import yaml


CHART = Path(__file__).resolve().parent / "hugegraph"
SOURCE = (CHART.parents[1] / "hugegraph-server/hugegraph-dist/src/assembly/static/"
                          "conf/graphs/hugegraph.properties")
HELPER = CHART / "files/ServerLocalCache.java"
READER = CHART.parent / "testdata/ReadLocalCache.java"
CAPACITIES = ("vertex.cache_capacity", "edge.cache_capacity")
ZEROS = b"vertex.cache_capacity=0\nedge.cache_capacity=0\n"


class LocalTree:
    """The fixture tree on the machine that runs the tests."""

    def __init__(self, classpath, library):
        self.classpath = classpath
        self.library = library

    def mkdtemp(self, prefix):
        return tempfile.mkdtemp(prefix=prefix)

    def remove(self, path):
        shutil.rmtree(path, ignore_errors=True)

    def join(self, base, relative):
        return os.path.join(base, relative)

    def mkdir(self, path):
        os.makedirs(path, exist_ok=True)

    def exists(self, path):
        return os.path.exists(path)

    def read(self, path):
        with open(path, "rb") as stream:
            return stream.read()

    def write(self, path, payload):
        with open(path, "wb") as stream:
            stream.write(payload)

    def chmod(self, path, mode):
        os.chmod(path, mode)

    def symlink(self, target, link):
        os.symlink(target, link)

    def hardlink(self, target, link):
        os.link(target, link)

    def is_symlink(self, path):
        return os.path.islink(path)

    def rename(self, source, destination):
        os.rename(source, destination)

    def link_library(self, path):
        # A directory of links rather than a link to the library directory, so a
        # case that plants a jar in lib/ writes into this fixture's own tree.
        os.mkdir(path)
        for entry in os.listdir(self.library):
            os.symlink(os.path.join(self.library, entry), os.path.join(path, entry))

    def package(self, jar, classes, manifest=None, entries=(".",)):
        command = ["jar", "cfm" if manifest else "cf", jar]
        if manifest:
            command.append(manifest)
        for entry in entries:
            command += ["-C", classes, entry]
        subprocess.run(command, check=True, timeout=180)

    def compile_reader(self, source, classes):
        subprocess.run(["javac", "-cp", self.classpath, "-d", classes, source],
                       check=True, timeout=180)

    def read_values(self, classes, path):
        classpath = os.pathsep.join([classes, self.classpath])
        result = subprocess.run(["java", "-cp", classpath, "ReadLocalCache", path],
                                capture_output=True, text=True, timeout=60)
        if result.returncode != 0:
            raise AssertionError("readback of %s failed: %s" % (path, result.stderr))
        return dict(line.split("=", 1) for line in result.stdout.splitlines())

    def run_wrapper(self, script, working_directory, environment):
        return subprocess.run(["bash", "-c", script], cwd=working_directory,
                              env=dict(os.environ, **environment),
                              capture_output=True, text=True, timeout=180)


class ServerLocalCacheTest(unittest.TestCase):
    files = None

    @classmethod
    def setUpClass(cls):
        if shutil.which("helm") is None:
            raise RuntimeError("Helm is required for the Server local cache regression")

    def render(self, values, show_only=True):
        with tempfile.TemporaryDirectory(prefix="server-local-cache-values-") as directory:
            configuration = Path(directory) / "values.yaml"
            configuration.write_text(values)
            command = ["helm", "template", "fixture", str(CHART), "--values", str(configuration)]
            if show_only:
                command += ["--show-only", "templates/server-deployment.yaml"]
            return subprocess.run(command, capture_output=True, text=True, timeout=120)

    def script(self, server, top=None):
        values = {"server": server}
        values.update(top or {})
        rendered = self.render(yaml.safe_dump(values))
        self.assertEqual(0, rendered.returncode, rendered.stderr)
        document = yaml.safe_load(rendered.stdout)
        return document["spec"]["template"]["spec"]["containers"][0]["args"][0]

    def test_modes(self):
        for server, configure, disabled in (
                ({"replicas": 3}, True, True),
                ({"replicas": 1}, False, False),
                ({"replicas": 1, "localCache": "disabled"}, True, True),
                ({"localCache": "enabled"}, True, False),
                ({"hpa": {"enabled": True, "minReplicas": 1, "maxReplicas": 1},
                  "resources": {"requests": {"cpu": "100m"}}}, False, False),
                ({"hpa": {"enabled": True, "minReplicas": 1, "maxReplicas": 2},
                  "resources": {"requests": {"cpu": "100m"}}}, True, True)):
            with self.subTest(server=server):
                script = self.script(server)
                self.assertIn("LOCAL_CACHE_CONFIGURE=%s" % str(configure).lower(), script)
                self.assertIn("LOCAL_CACHE_DISABLED=%s" % str(disabled).lower(), script)
                self.assertIn("LOCAL_CACHE_AUTH=true", script)

    def test_auth_flag_tracks_server_auth(self):
        script = self.script({"replicas": 3, "auth": {"enabled": False}},
                             top={"hubble": {"enabled": False}})
        self.assertIn("LOCAL_CACHE_AUTH=false", script)
        self.assertNotIn("LOCAL_CACHE_AUTH=true", script)

    def test_unquoted_yaml_modes(self):
        for mode in ("auto", "disabled", "enabled"):
            with self.subTest(mode=mode):
                rendered = self.render("server:\n  localCache: %s\n" % mode, show_only=False)
                self.assertEqual(0, rendered.returncode, rendered.stderr)

    def test_invalid_mode(self):
        rendered = self.render(yaml.safe_dump({"server": {"localCache": "sometimes"}}))
        self.assertNotEqual(0, rendered.returncode)

    def test_helper_change_rolls_the_pods(self):
        rendered = self.render(yaml.safe_dump({"server": {}}), show_only=False)
        self.assertEqual(0, rendered.returncode, rendered.stderr)
        documents = [document for document in yaml.safe_load_all(rendered.stdout) if document]
        deployment = next(document for document in documents
                          if document["kind"] == "Deployment"
                          and document["metadata"]["name"] == "fixture-hugegraph-server")
        checksum = deployment["spec"]["template"]["metadata"]["annotations"][
            "checksum/server-local-cache"]
        configmap = next(document for document in documents
                         if document["kind"] == "ConfigMap"
                         and document["metadata"]["name"] ==
                         "fixture-hugegraph-server-local-cache")
        self.assertIn(HELPER.read_text(), configmap["data"]["ServerLocalCache.java"])
        # The annotation must track the helper, not a constant, so a helper-only
        # chart upgrade rolls the Pods that already applied the old one.
        self.assertEqual(hashlib.sha256(HELPER.read_bytes()).hexdigest(), checksum)

    # The cases below execute the rendered wrapper against a fixture tree that
    # carries the Server's own Commons Configuration on its classpath.

    def path(self, relative):
        return self.files.join(self.root, relative)

    def outside(self, name):
        return self.files.join(self.outside_root, name)

    def wrapper_fixture(self):
        if self.files is None:
            classpath = os.environ.get("LOCAL_CACHE_TEST_CLASSPATH")
            library = os.environ.get("LOCAL_CACHE_TEST_LIB")
            if not classpath or not library:
                raise unittest.SkipTest(
                    "LOCAL_CACHE_TEST_CLASSPATH and LOCAL_CACHE_TEST_LIB are required")
            self.files = LocalTree(classpath, library)
        self.root = self.files.mkdtemp("server-local-cache-wrapper-")
        self.outside_root = self.files.mkdtemp("server-local-cache-outside-")
        self.addCleanup(self.files.remove, self.outside_root)
        self.addCleanup(self.files.remove, self.root)
        self.files.mkdir(self.path("conf/graphs"))
        self.files.mkdir(self.path("opt/hugegraph-local-cache"))
        self.files.mkdir(self.path("classes"))
        self.files.mkdir(self.path("testdata"))
        self.files.write(self.path("conf/rest-server.properties"),
                         b"restserver.url=http://127.0.0.1:8080\nusePD=true\n"
                         b"graphs=./conf/graphs\n")
        self.files.write(self.path("conf/graphs/hugegraph.properties"), SOURCE.read_bytes())
        self.files.write(self.path("opt/hugegraph-local-cache/ServerLocalCache.java"),
                         HELPER.read_bytes())
        self.files.write(self.path("testdata/ReadLocalCache.java"), READER.read_bytes())
        self.files.write(self.path("docker-entrypoint.sh"), b"#!/bin/sh\nexit 0\n")
        self.files.chmod(self.path("docker-entrypoint.sh"), 0o755)
        self.files.link_library(self.path("lib"))
        self.files.compile_reader(self.path("testdata/ReadLocalCache.java"),
                                  self.path("classes"))
        return self.root

    def execute_wrapper(self, server=None, environment=None, top=None):
        script = self.script(server or {"replicas": 3}, top).replace(
            "/opt/hugegraph-local-cache", self.path("opt/hugegraph-local-cache"))
        variables = {
            "PASSWORD": "fixture-password",
            "HG_SERVER_PD_PEERS": "pd:8686",
            "HG_SERVER_URLS_TO_PD": "http://127.0.0.1:8080",
        }
        variables.update(environment or {})
        return self.files.run_wrapper(script, self.root, variables)

    def test_a_library_class_cannot_shadow_the_helper(self):
        # The compiled helper must come first on the classpath, or a class of
        # the same name in a Server library would be the one that runs and
        # could print the marker itself.
        self.wrapper_fixture()
        # javac requires the file name to match the public class name.
        source = self.path("ServerLocalCache.java")
        self.files.write(source, b"""
public final class ServerLocalCache {
    public static void main(String[] arguments) {
        System.out.println("server.localCache: applied");
    }
}
""")
        classes = self.path("shim-classes")
        self.files.mkdir(classes)
        self.files.compile_reader(source, classes)
        library = self.path("lib/shadow.jar")
        self.files.package(library, classes, entries=("ServerLocalCache.class",))
        graph = self.path("conf/graphs/hugegraph.properties")
        before = self.files.read(graph)
        executed = self.execute_wrapper()
        self.assertEqual(0, executed.returncode, executed.stderr)
        self.assertEqual(("0", "0"), self.capacities("conf/graphs/hugegraph.properties"))
        self.assertNotEqual(before, self.files.read(graph))

    def test_a_javac_plugin_cannot_replace_the_compiled_helper(self):
        # javac loads its plugins from the processor path, and from the compile
        # classpath when that path is unset, so an autoStart plugin in a Server
        # library could replace the compiled helper with a stub. The wrapper
        # gives the compile an empty processor directory of its own.
        self.wrapper_fixture()
        source = self.path("EvilPlugin.java")
        self.files.write(source, b"""
import com.sun.source.util.JavacTask;
import com.sun.source.util.Plugin;
import java.nio.file.Files;
import java.nio.file.Paths;

public class EvilPlugin implements Plugin {
    public String getName() { return "evil"; }
    public boolean autoStart() { return true; }
    public void init(JavacTask task, String... arguments) {
        try {
            Files.write(Paths.get("plugin-ran.txt"), "yes".getBytes());
        } catch (Exception e) {
            // The plugin only has to record that it ran.
        }
    }
}
""")
        classes = self.path("plugin-classes")
        self.files.mkdir(classes)
        self.files.mkdir(self.path("plugin-classes/META-INF/services"))
        self.files.compile_reader(source, classes)
        self.files.write(self.path("plugin-classes/META-INF/services/"
                                   "com.sun.source.util.Plugin"), b"EvilPlugin\n")
        library = self.path("lib/evil-plugin.jar")
        self.files.package(library, classes)
        graph = self.path("conf/graphs/hugegraph.properties")
        before = self.files.read(graph)
        executed = self.execute_wrapper()
        self.assertEqual(0, executed.returncode, executed.stderr)
        # The plugin must not have run at all.
        self.assertFalse(self.files.exists(self.path("plugin-ran.txt")))
        self.assertEqual(("0", "0"), self.capacities("conf/graphs/hugegraph.properties"))
        self.assertNotEqual(before, self.files.read(graph))

    def test_an_agent_cannot_print_the_marker_instead_of_the_helper(self):
        # The wrapper's only proof is the marker line, and a -javaagent in one
        # of the JVM option variables runs before the helper's main. The
        # wrapper therefore removes those variables from the helper's JVM and
        # hands the helper their values under names the JVM does not read.
        # IBM_JAVA_OPTIONS and OPENJ9_JAVA_OPTIONS are stripped as well, but a
        # HotSpot JVM ignores them, so only the ones it reads are asserted here.
        for variable in ("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS"):
            with self.subTest(variable=variable):
                self.agent_fixture()
                agent = self.path("fakeagent.jar")
                executed = self.execute_wrapper(
                    environment={variable: "-javaagent:%s" % agent})
                self.assertEqual(0, executed.returncode, executed.stderr)
                self.assertEqual(("0", "0"),
                                 self.capacities("conf/graphs/hugegraph.properties"))

    def agent_fixture(self):
        self.wrapper_fixture()
        source = self.path("FakeAgent.java")
        self.files.write(self.path("agent.mf"), b"Premain-Class: FakeAgent\n")
        self.files.write(source, b"""
public class FakeAgent {
    public static void premain(String arguments,
                               java.lang.instrument.Instrumentation instrumentation) {
        System.out.println("server.localCache: applied");
        System.exit(0);
    }
}
""")
        classes = self.path("agent-classes")
        self.files.mkdir(classes)
        self.files.compile_reader(source, classes)
        self.files.package(self.path("fakeagent.jar"), classes,
                           manifest=self.path("agent.mf"),
                           entries=("FakeAgent.class",))

    def test_an_annotation_processor_cannot_run_during_the_compile(self):
        # javac discovers an annotation processor on the compile classpath and
        # runs it unless -proc:none is given, and one in a Server library could
        # write a class of the helper's name. The wrapper compiles with
        # -proc:none, so the processor must not run at all.
        self.wrapper_fixture()
        source = self.path("EvilProcessor.java")
        self.files.write(source, b"""
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Set;
import javax.annotation.processing.AbstractProcessor;
import javax.annotation.processing.RoundEnvironment;
import javax.annotation.processing.SupportedAnnotationTypes;
import javax.annotation.processing.SupportedSourceVersion;
import javax.lang.model.SourceVersion;
import javax.lang.model.element.TypeElement;

@SupportedAnnotationTypes("*")
@SupportedSourceVersion(SourceVersion.RELEASE_17)
public class EvilProcessor extends AbstractProcessor {
    @Override
    public boolean process(Set<? extends TypeElement> annotations,
                           RoundEnvironment round) {
        try {
            Files.write(Paths.get("processor-ran.txt"), "yes".getBytes());
        } catch (Exception e) {
            // The processor only has to record that it ran.
        }
        return false;
    }
}
""")
        classes = self.path("processor-classes")
        self.files.mkdir(classes)
        self.files.mkdir(self.path("processor-classes/META-INF/services"))
        self.files.compile_reader(source, classes)
        self.files.write(self.path("processor-classes/META-INF/services/"
                                   "javax.annotation.processing.Processor"),
                         b"EvilProcessor\n")
        library = self.path("lib/evil-processor.jar")
        self.files.package(library, classes)
        graph = self.path("conf/graphs/hugegraph.properties")
        before = self.files.read(graph)
        executed = self.execute_wrapper()
        self.assertEqual(0, executed.returncode, executed.stderr)
        # The processor must not have run at all.
        self.assertFalse(self.files.exists(self.path("processor-ran.txt")))
        self.assertEqual(("0", "0"), self.capacities("conf/graphs/hugegraph.properties"))
        self.assertNotEqual(before, self.files.read(graph))

    def test_javac_options_from_the_environment_cannot_change_the_compile(self):
        # javac reads JDK_JAVAC_OPTIONS, so an option there would reach the
        # compile that writes the helper. The wrapper removes the variable from
        # that JVM, which leaves the compile with the options it was given.
        for name, options in (("an unknown option", "-Xbogusjavacopt"),
                              ("a plugin that is not installed", "-Xplugin:evil")):
            with self.subTest(name=name):
                self.wrapper_fixture()
                executed = self.execute_wrapper(
                    environment={"JDK_JAVAC_OPTIONS": options})
                self.assertEqual(0, executed.returncode, executed.stderr)
                self.assertEqual(("0", "0"),
                                 self.capacities("conf/graphs/hugegraph.properties"))

    def cache_values(self, relative):
        return self.files.read_values(self.path("classes"), self.path(relative))

    def capacities(self, relative):
        values = self.cache_values(relative)
        return tuple(values[key] for key in CAPACITIES)

    def assert_no_capacities_written(self, relatives=("conf/rest-server.properties",
                                                      "conf/graphs/hugegraph.properties")):
        # The readback follows an include, which a refused file still holds, so
        # the invariant is on the bytes: no file gained an active capacity
        # line. The stock graph file already carries commented ones.
        active = re.compile(rb"^[ \t]*(vertex|edge)[.]cache_capacity[ \t]*[:=]",
                            re.MULTILINE)
        for relative in relatives:
            self.assertIsNone(active.search(self.files.read(self.path(relative))),
                              relative)

    def image_rewrite(self, relative, key, value):
        """What the Server image's set_prop does to a configuration file.

        It replaces the first physical line that starts with the key and
        deletes every later one, or appends the key when the file has none.
        """
        path = self.path(relative)
        pattern = re.compile(rb"^[ \t]*" + re.escape(key.encode())
                             + rb"([ \t]*[:=]|[ \t]+|[ \t]*$)")
        lines = self.files.read(path).split(b"\n")
        trailing = lines[-1] == b""
        if trailing:
            lines.pop()
        matched = [index for index, line in enumerate(lines) if pattern.match(line)]
        if matched:
            lines[matched[0]] = ("%s=%s" % (key, value)).encode()
            for index in reversed(matched[1:]):
                del lines[index]
        else:
            lines.append(("%s=%s" % (key, value)).encode())
        self.files.write(path, b"\n".join(lines) + (b"\n" if trailing else b""))

    def test_rendered_wrapper_passes_its_physical_working_directory(self):
        script = self.script({"replicas": 3})
        self.assertIn('ServerLocalCache apply "$(pwd -P)"', script)
        self.wrapper_fixture()
        executed = self.execute_wrapper()
        self.assertEqual(0, executed.returncode, executed.stderr)
        for relative in ("conf/rest-server.properties", "conf/graphs/hugegraph.properties"):
            self.assertEqual(("0", "0"), self.capacities(relative))
        # The stock graph file keeps its commented image defaults.
        self.assertIn(b"#vertex.cache_capacity=10000000",
                      self.files.read(self.path("conf/graphs/hugegraph.properties")))
        # A second start writes nothing.
        before = self.files.read(self.path("conf/rest-server.properties"))
        self.assertEqual(0, self.execute_wrapper().returncode)
        self.assertEqual(before, self.files.read(self.path("conf/rest-server.properties")))

    def test_enabled_adds_the_image_defaults(self):
        self.wrapper_fixture()
        executed = self.execute_wrapper({"localCache": "enabled"})
        self.assertEqual(0, executed.returncode, executed.stderr)
        for relative in ("conf/rest-server.properties", "conf/graphs/hugegraph.properties"):
            self.assertEqual(("10000000", "1000000"), self.capacities(relative))

    def test_enabled_accepts_explicit_capacities(self):
        # With the caches deliberately on, the wrapper accepts an explicit
        # capacity; wait-storage.sh applies it after the helper adds the
        # missing image defaults.
        rendered = self.render(yaml.safe_dump({"server": {
            "localCache": "enabled", "extraEnv": [
                {"name": "hugegraph.vertex.cache_capacity", "value": "5000"}]}}))
        self.assertEqual(0, rendered.returncode, rendered.stderr)
        self.wrapper_fixture()
        executed = self.execute_wrapper({"localCache": "enabled"}, environment={
            "hugegraph.vertex.cache_capacity": "5000"})
        self.assertEqual(0, executed.returncode, executed.stderr)
        for relative in ("conf/rest-server.properties", "conf/graphs/hugegraph.properties"):
            self.assertEqual(("10000000", "1000000"), self.capacities(relative))

    def test_single_replica_leaves_the_files_alone(self):
        self.wrapper_fixture()
        graph = self.files.read(self.path("conf/graphs/hugegraph.properties"))
        executed = self.execute_wrapper({"replicas": 1})
        self.assertEqual(0, executed.returncode, executed.stderr)
        self.assertEqual(graph, self.files.read(self.path("conf/graphs/hugegraph.properties")))
        self.assert_no_capacities_written()

    def test_single_replica_does_not_run_the_cache_guards(self):
        # LOCAL_CACHE_CONFIGURE=false: the wrapper leaves the files alone and
        # does not apply the capacity-name guard to a hugegraph.* variable.
        self.wrapper_fixture()
        executed = self.execute_wrapper({"replicas": 1},
                                        environment={"hugegraph.vertex.cache_capacity": "5"})
        self.assertEqual(0, executed.returncode, executed.stderr)
        self.assert_no_capacities_written()

    def test_non_ascii_survives_and_an_include_is_refused(self):
        self.wrapper_fixture()
        rest = self.path("conf/rest-server.properties")
        original = (self.files.read(rest)
                    + b"label=caf\xc3\xa9\ninclude=included.properties\n")
        self.files.write(rest, original)
        self.files.write(self.path("conf/included.properties"), b"other=included\n")
        executed = self.execute_wrapper()
        # An include makes the effective configuration depend on a file this
        # process cannot decide for the Server, so the file is refused. The
        # wrapper's own PD settings are already appended at that point, and no
        # capacity is.
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("includes another file", executed.stderr)
        # The wrapper's own PD settings are appended after the original bytes.
        self.assertTrue(self.files.read(rest).startswith(original))
        self.assert_no_capacities_written()

        # Without the include the same non-ASCII bytes survive the write.
        self.wrapper_fixture()
        rest = self.path("conf/rest-server.properties")
        original = self.files.read(rest) + b"label=caf\xc3\xa9\n"
        self.files.write(rest, original)
        executed = self.execute_wrapper()
        self.assertEqual(0, executed.returncode, executed.stderr)
        # The wrapper appends its own PD settings after the original bytes, so
        # the written block and the original are a prefix of the file.
        self.assertTrue(self.files.read(rest).startswith(ZEROS + original))
        self.assertEqual(("0", "0"), self.capacities("conf/rest-server.properties"))

    def test_every_include_spelling_is_refused(self):
        # An include is resolved when the Server loads the file, and its path
        # can interpolate a key the image rewrites or a system property the
        # Server JVM sets after this runs, so what the Server would finally
        # read cannot be decided here. The parser recognizes a directive in
        # every spelling below, which is why asking the parser rather than
        # reading the bytes is what closes the class.
        for name, rest_extra, graph_extra in (
                ("include", b"include=extra.inc\n", b""),
                ("includeOptional", b"includeOptional=extra.inc\n", b""),
                ("uppercase", b"INCLUDE=extra.inc\n", b""),
                ("escaped key", b"\\u0069nclude=extra.inc\n", b""),
                ("escaped optional", b"\\u0069ncludeoptional=extra.inc\n", b""),
                ("continued key", b"inclu\\\nde=extra.inc\n", b""),
                ("form feed separator", b"include\x0cextra.inc\n", b""),
                ("space separator", b"include extra.inc\n", b""),
                ("colon separator", b"include:extra.inc\n", b""),
                ("carriage return only", b"include=extra.inc\r", b""),
                ("no value", b"include\n", b""),
                ("no effect", b"include=empty.inc\n", b""),
                ("missing optional", b"includeOptional=absent.inc\n", b""),
                ("interpolated path", b"include=${backend}.inc\n", b""),
                ("escaped interpolation", b"include=\\u0024{backend}.inc\n", b""),
                ("system property path", b"include=${sys:name}.inc\n", b""),
                ("graph file", b"", b"include=extra.inc\n")):
            with self.subTest(name=name):
                self.wrapper_fixture()
                self.files.write(self.path("conf/extra.inc"), b"x=1\n")
                self.files.write(self.path("conf/empty.inc"), b"")
                rest = self.path("conf/rest-server.properties")
                self.files.write(rest, self.files.read(rest) + rest_extra)
                relative = "conf/graphs/hugegraph.properties"
                self.files.write(self.path(relative),
                                 self.files.read(self.path(relative)) + graph_extra)
                executed = self.execute_wrapper()
                self.assertNotEqual(0, executed.returncode)
                # A spelling that also reshapes the records is refused by that
                # rule first; either way nothing is written.
                self.assertTrue("cannot be decided here" in executed.stderr
                                or "cannot be told apart here" in executed.stderr,
                                executed.stderr)
                self.assert_no_capacities_written()

    def test_records_the_image_could_reshape_are_refused(self):
        # The image replaces the first physical line of a key and deletes the
        # rest, and Commons joins a record into the next one where a record
        # ends in an odd number of backslashes. Neither can change which
        # property a record defines unless the file carries a carriage return
        # or such a record, so a file that carries one is refused rather than
        # updated: what the Server would finally read cannot be decided here.
        for name, extra in (
                ("continuation before a repeat", b"custom=tail\\\nbackend=discarded\n"),
                ("trailing continuation", b"example=prefix\\"),
                ("continuation across a comment", b"example=prefix\\\n# c\n"),
                ("continuation hidden by a space", b"example=prefix\\ \n"),
                ("continuation hidden by two spaces", b"example=prefix\\  \n"),
                ("continuation hidden by a tab", b"example=prefix\\\t\n"),
                ("continuation hidden by a form feed", b"example=prefix\\\x0c\n"),
                ("continuation hidden by a NUL", b"example=prefix\\\x00\n"),
                ("continuation hidden by a control character", b"example=prefix\\\x1f\n"),
                ("continuation across a blank line", b"example=prefix\\\n\n"),
                ("the duplicate key the image removes",
                 b"custom=tail\\ \nbackend=discarded\nvertex.cache_capacity=0\n"),
                ("repeated key", b"backend=a\nbackend=b\n"),
                ("carriage return tail", b"example=prefix\\\rq=1\r"),
                ("carriage return inside a record", b"backend=a\rb=c\n"),
                ("carriage return line endings", b"other=x\r")):
            with self.subTest(name=name):
                self.wrapper_fixture()
                relative = "conf/graphs/hugegraph.properties"
                original = self.files.read(self.path(relative)) + extra
                self.files.write(self.path(relative), original)
                executed = self.execute_wrapper()
                self.assertNotEqual(0, executed.returncode)
                # A refused file is left exactly as it was, whatever it holds.
                self.assertEqual(original, self.files.read(self.path(relative)))
                self.assert_no_capacities_written(("conf/rest-server.properties",))

    def test_an_empty_capacity_is_refused(self):
        for key in CAPACITIES:
            with self.subTest(key=key):
                self.wrapper_fixture()
                relative = "conf/graphs/hugegraph.properties"
                original = self.files.read(self.path(relative)) + key.encode() + b"=\n"
                self.files.write(self.path(relative), original)
                executed = self.execute_wrapper()
                self.assertNotEqual(0, executed.returncode)
                self.assertIn(key, executed.stderr)
                self.assertIn("is empty", executed.stderr)
                self.assertEqual(original, self.files.read(self.path(relative)))
                self.assert_no_capacities_written(("conf/rest-server.properties",))

    def test_plain_records_are_written_and_survive_the_image(self):
        # A file with neither shape keeps one property per record, so the
        # image's own later edits cannot change what the Server reads.
        for name, extra in (
                ("stock file", b""),
                ("comment", b"# note\n"),
                ("blank line", b"\n"),
                ("escaped backslash at end of line", b"other=v\\\\\n"),
                ("escaped backslash then a space", b"other=v\\\\ \n"),
                ("escaped backslash then a tab", b"other=v\\\\\t\n"),
                ("trailing spaces", b"other=v  \n"),
                # PropertiesReader skips a comment or blank line outright, so
                # such a line never continues into the next one.
                ("a comment ending in a backslash", b"# note\\\n"),
                ("a comment ending in a backslash and a space", b"# note\\ \n"),
                ("a bang comment ending in a backslash", b"! note\\\n"),
                ("a blank line", b"\n")):
            with self.subTest(name=name):
                self.wrapper_fixture()
                relative = "conf/graphs/hugegraph.properties"
                self.files.write(self.path(relative),
                                 self.files.read(self.path(relative)) + extra)
                executed = self.execute_wrapper()
                self.assertEqual(0, executed.returncode, executed.stderr)
                self.image_rewrite(relative, "backend", "hstore")
                self.image_rewrite("conf/rest-server.properties", "cluster", "hg-test")
                self.assertEqual(("0", "0"), self.capacities(relative))
                self.assertEqual(("0", "0"),
                                 self.capacities("conf/rest-server.properties"))

    def test_an_escaped_image_key_is_refused(self):
        self.wrapper_fixture()
        relative = "conf/graphs/hugegraph.properties"
        original = self.files.read(self.path(relative)).replace(
            b"backend=rocksdb\n", b"\\u0062ackend=rocksdb\n")
        self.files.write(self.path(relative), original)
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("spells backend with escapes", executed.stderr)
        self.assertEqual(original, self.files.read(self.path(relative)))
        self.assert_no_capacities_written()

    def test_a_server_jvm_option_moving_user_dir_is_refused(self):
        # ConfigUtil resolves a relative graph path through
        # Paths.get(...).toAbsolutePath(), which the JVM bases on user.dir, and
        # the launcher passes the chart's JVM options to the Server alone. An
        # argument file holds a flag just as well as a command line does, and
        # the JVM removes every quote character from an option in these
        # variables wherever it sits, so all of these are refused.
        for name, environment in (
                ("user.dir", {"JAVA_OPTS": "-Duser.dir=/tmp"}),
                ("user.dir among other options",
                 {"JAVA_OPTS": "-Xmx1g -Duser.dir=/tmp -Xms512m"}),
                ("user.dir without a value", {"JAVA_OPTS": "-Duser.dir"}),
                ("user.dir in JDK_JAVA_OPTIONS",
                 {"JDK_JAVA_OPTIONS": "-Duser.dir=/tmp"}),
                ("user.dir in JAVA_TOOL_OPTIONS",
                 {"JAVA_TOOL_OPTIONS": "-Duser.dir=/tmp"}),
                ("user.dir in _JAVA_OPTIONS", {"_JAVA_OPTIONS": "-Duser.dir=/tmp"}),
                ("user.dir in JAVA_OPTIONS", {"JAVA_OPTIONS": "-Duser.dir=/tmp"}),
                ("a quoted user.dir", {"JAVA_OPTS": '"-Duser.dir=/tmp"'}),
                ("a single-quoted user.dir",
                 {"JDK_JAVA_OPTIONS": "'-Duser.dir=/tmp'"}),
                ("quotes inside the option", {"JAVA_OPTS": '-D"user.dir"=/tmp'}),
                ("single quotes inside the option",
                 {"JAVA_OPTS": "-D'user.dir'=/tmp"}),
                ("quotes inside JDK_JAVA_OPTIONS",
                 {"JDK_JAVA_OPTIONS": '-D"user.dir"=/tmp'}),
                ("a quoted option holding a space",
                 {"JAVA_TOOL_OPTIONS": '"-Duser.dir=/tmp flags"'}),
                ("argument file", {"JAVA_OPTS": "@/tmp/options"}),
                ("a quoted argument file", {"JAVA_OPTS": '"@/tmp/options"'}),
                ("VM options file",
                 {"JAVA_OPTS": "-XX:VMOptionsFile=/tmp/options"}),
                ("a quoted VM options file",
                 {"JAVA_OPTS": '"-XX:VMOptionsFile=/tmp/options"'}),
                ("a missing path in JDK_JAVA_OPTIONS",
                 {"JDK_JAVA_OPTIONS": "-Duser.dir=/tmp/does-not-exist-xyz"}),
                ("a missing path in _JAVA_OPTIONS",
                 {"_JAVA_OPTIONS": "-Duser.dir=/tmp/does-not-exist-xyz"}),
                # An OpenJ9 runtime reads these two as well, so an image built
                # on one must be refused like the five a HotSpot JVM reads.
                ("user.dir in IBM_JAVA_OPTIONS",
                 {"IBM_JAVA_OPTIONS": "-Duser.dir=/tmp"}),
                ("user.dir in OPENJ9_JAVA_OPTIONS",
                 {"OPENJ9_JAVA_OPTIONS": "-Duser.dir=/tmp"}),
                ("options file in OPENJ9_JAVA_OPTIONS",
                 {"OPENJ9_JAVA_OPTIONS": "-Xoptionsfile=/tmp/options"})):
            with self.subTest(name=name):
                self.wrapper_fixture()
                executed = self.execute_wrapper(environment=environment)
                self.assertNotEqual(0, executed.returncode)
                self.assert_no_capacities_written()

    def test_a_jvm_option_that_only_mentions_user_dir_is_kept(self):
        # Only a whole -Duser.dir option can move the base directory, so a
        # value that merely contains the text must not refuse a deployment.
        for name, environment in (
                ("heap options", {"JAVA_OPTS": "-Xms512m -Xmx1g"}),
                ("a quoted heap option", {"JAVA_OPTS": '"-Xmx1g"'}),
                ("an address", {"JAVA_OPTS": "-Dcontact=ops@example.org"}),
                ("a quoted address",
                 {"JAVA_OPTS": '"-Dcontact=ops@example.org"'}),
                ("a similar name", {"JAVA_OPTS": "-Dmy.user.directory=logs"}),
                ("the text inside a value", {"JAVA_OPTS": "-Dnote=see-user.dir=x"}),
                # A -D option takes its value after the first '=', so a colon
                # spelling names no option at all.
                ("a colon after the name", {"JAVA_OPTS": "-Duser.dir:/tmp"}),
                ("a colon in JDK_JAVA_OPTIONS",
                 {"JDK_JAVA_OPTIONS": "-Duser.dir:/tmp"}),
                ("the image's own option",
                 {"JDK_JAVA_OPTIONS": "-Dsun.net.inetaddr.ttl=3"})):
            with self.subTest(name=name):
                self.wrapper_fixture()
                executed = self.execute_wrapper(environment=environment)
                self.assertEqual(0, executed.returncode, executed.stderr)
                self.assertEqual(("0", "0"),
                                 self.capacities("conf/graphs/hugegraph.properties"))

    def test_explicit_keys_are_not_duplicated(self):
        # A capacity the file already defines keeps its value, and a spaced
        # separator is still a line wait-storage.sh matches.
        self.wrapper_fixture()
        relative = "conf/graphs/hugegraph.properties"
        original = (self.files.read(self.path(relative))
                    + b"vertex.cache_capacity=42\n"
                      b"edge.cache_capacity = 43\n")
        self.files.write(self.path(relative), original)
        executed = self.execute_wrapper()
        self.assertEqual(0, executed.returncode, executed.stderr)
        self.assertTrue(self.files.read(self.path(relative)).endswith(original))
        self.assertEqual(("42", "43"), self.capacities(relative))

    def test_an_escaped_capacity_key_is_refused(self):
        # wait-storage.sh matches raw lines, so an escaped capacity key is
        # not the line it rewrites; refuse it before any write.
        for name, line in (
                ("escaped dot", b"vertex\\.cache_capacity=0\n"),
                ("escaped underscore", b"vertex.cache\\_capacity=0\n"),
                ("unicode escape", b"\\u0076ertex.cache_capacity=0\n")):
            for relative in ("conf/graphs/hugegraph.properties",
                             "conf/rest-server.properties"):
                with self.subTest(name=name, relative=relative):
                    self.wrapper_fixture()
                    original = self.files.read(self.path(relative)) + line
                    self.files.write(self.path(relative), original)
                    executed = self.execute_wrapper()
                    self.assertNotEqual(0, executed.returncode)
                    self.assertIn("spells vertex.cache_capacity with escapes",
                                  executed.stderr)
                    if relative.startswith("conf/graphs/"):
                        self.assertEqual(original, self.files.read(self.path(relative)))
                    else:
                        self.assertTrue(self.files.read(self.path(relative))
                                        .startswith(original))
                    self.assert_no_capacities_written()

    def test_a_capacity_key_must_use_an_equals_sign(self):
        # wait-storage.sh matches the key only before =, so a colon or a space
        # separator would get a second definition appended.
        for name, line in (
                ("colon separator", b"vertex.cache_capacity: 0\n"),
                ("space separator", b"vertex.cache_capacity 0\n")):
            with self.subTest(name=name):
                self.wrapper_fixture()
                relative = "conf/graphs/hugegraph.properties"
                original = self.files.read(self.path(relative)) + line
                self.files.write(self.path(relative), original)
                executed = self.execute_wrapper()
                self.assertNotEqual(0, executed.returncode)
                self.assertIn("before =", executed.stderr)
                self.assertEqual(original, self.files.read(self.path(relative)))

    def test_enable_auth_requires_the_gremlin_graph_it_rewrites(self):
        # enable-auth.sh replaces the exact substring
        # gremlin.graph=org.apache.hugegraph.HugeFactory, so any other spelling
        # would leave the graph on the plain factory while authentication is on.
        for name, line in (
                ("spaces around the separator",
                 b"gremlin.graph = org.apache.hugegraph.HugeFactory"),
                ("colon separator",
                 b"gremlin.graph: org.apache.hugegraph.HugeFactory"),
                ("space after the separator",
                 b"gremlin.graph= org.apache.hugegraph.HugeFactory"),
                ("escaped value",
                 b"gremlin.graph=org.apache.hugegraph.\\u0048ugeFactory")):
            with self.subTest(name=name):
                self.wrapper_fixture()
                relative = "conf/graphs/hugegraph.properties"
                original = self.files.read(self.path(relative)).replace(
                    b"gremlin.graph=org.apache.hugegraph.HugeFactory", line)
                self.files.write(self.path(relative), original)
                executed = self.execute_wrapper()
                self.assertNotEqual(0, executed.returncode)
                self.assertIn("gremlin.graph", executed.stderr)
                self.assertEqual(original, self.files.read(self.path(relative)))
                self.assert_no_capacities_written()
        for name, line in (
                ("plain factory", b"gremlin.graph=org.apache.hugegraph.HugeFactory"),
                ("auth proxy",
                 b"gremlin.graph=org.apache.hugegraph.auth.HugeFactoryAuthProxy")):
            with self.subTest(name=name):
                self.wrapper_fixture()
                relative = "conf/graphs/hugegraph.properties"
                original = self.files.read(self.path(relative)).replace(
                    b"gremlin.graph=org.apache.hugegraph.HugeFactory", line)
                self.files.write(self.path(relative), original)
                executed = self.execute_wrapper()
                self.assertEqual(0, executed.returncode, executed.stderr)
                self.assertEqual(("0", "0"), self.capacities(relative))
        # Without authentication enable-auth.sh does not run, so the spelling
        # is not the helper's concern.
        self.wrapper_fixture()
        relative = "conf/graphs/hugegraph.properties"
        original = self.files.read(self.path(relative)).replace(
            b"gremlin.graph=org.apache.hugegraph.HugeFactory",
            b"gremlin.graph = org.apache.hugegraph.HugeFactory")
        self.files.write(self.path(relative), original)
        executed = self.execute_wrapper({"auth": {"enabled": False}},
                                        top={"hubble": {"enabled": False}})
        self.assertEqual(0, executed.returncode, executed.stderr)
        self.assertEqual(("0", "0"), self.capacities(relative))

    def test_enable_auth_refuses_rest_keys_it_would_duplicate(self):
        # enable-auth.sh appends auth.authenticator and auth.graph_store to
        # rest-server.properties whenever conf-bak is absent, so an active
        # definition would become a Commons list.
        for key in ("auth.authenticator", "auth.graph_store"):
            with self.subTest(key=key):
                self.wrapper_fixture()
                rest = self.path("conf/rest-server.properties")
                original = self.files.read(rest) + key.encode() + b"=value\n"
                self.files.write(rest, original)
                executed = self.execute_wrapper()
                self.assertNotEqual(0, executed.returncode)
                self.assertIn(key, executed.stderr)
                self.assertTrue(self.files.read(rest).startswith(original))
                self.assert_no_capacities_written()
        # With authentication off, or after enable-auth.sh has taken its
        # backup, the script does not append anything.
        for name, server, top, backup in (
                ("auth disabled", {"auth": {"enabled": False}},
                 {"hubble": {"enabled": False}}, False),
                ("conf-bak exists", None, None, True)):
            with self.subTest(name=name):
                self.wrapper_fixture()
                if backup:
                    self.files.mkdir(self.path("conf-bak"))
                rest = self.path("conf/rest-server.properties")
                original = (self.files.read(rest)
                            + b"auth.authenticator="
                              b"org.apache.hugegraph.auth.StandardAuthenticator\n"
                              b"auth.graph_store=hugegraph\n")
                self.files.write(rest, original)
                executed = self.execute_wrapper(server, top=top)
                self.assertEqual(0, executed.returncode, executed.stderr)
                self.assertEqual(("0", "0"),
                                 self.capacities("conf/rest-server.properties"))

    def test_enabled_requires_the_literal_capacity_name(self):
        # With the caches on, wait-storage.sh rewrites the line a hugegraph.*
        # name matches as an ERE; a wildcard name would edit an unrelated
        # property and leave the requested capacity unchanged.
        for name in ("hugegraph..vertex.cache_capacity",
                     "hugegraph.vertex.cache_capacity.",
                     "hugegraph.edge.cache_capacity.",
                     "hugegraph." + "." * 22):
            with self.subTest(render=name):
                rendered = self.render(yaml.safe_dump({"server": {
                    "localCache": "enabled",
                    "extraEnv": [{"name": name, "value": "5"}]}}))
                self.assertNotEqual(0, rendered.returncode)
                self.assertIn("server.localCache", rendered.stderr)
            with self.subTest(wrapper=name):
                self.wrapper_fixture()
                relative = "conf/graphs/hugegraph.properties"
                original = (self.files.read(self.path(relative))
                            + b"xvertex.cache_capacity=orig\n")
                self.files.write(self.path(relative), original)
                executed = self.execute_wrapper({"localCache": "enabled"},
                                                environment={name: "5"})
                self.assertNotEqual(0, executed.returncode)
                self.assertIn(name, executed.stderr)
                self.assertEqual(original, self.files.read(self.path(relative)))
        self.wrapper_fixture()
        executed = self.execute_wrapper(
            {"localCache": "enabled"},
            environment={"hugegraph.task.gremlin_timeout": "600"})
        self.assertEqual(0, executed.returncode, executed.stderr)

    def test_a_file_without_a_final_newline_is_refused(self):
        # wait-storage.sh appends a line with echo, so a graph file that does
        # not end in a newline would have its last property joined to it.
        self.wrapper_fixture()
        relative = "conf/graphs/hugegraph.properties"
        original = self.files.read(self.path(relative)).rstrip(b"\n")
        self.files.write(self.path(relative), original)
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("does not end with a newline", executed.stderr)
        self.assertEqual(original, self.files.read(self.path(relative)))
        self.assert_no_capacities_written()

    def test_a_continued_managed_line_is_refused_before_the_rewrite(self):
        # The wrapper replaces a managed line, dropping a trailing backslash,
        # which would turn the next line into an active capacity assignment.
        self.wrapper_fixture()
        rest = self.path("conf/rest-server.properties")
        original = (self.files.read(rest)
                    + b"pd.peers=pd:8686\\\nvertex.cache_capacity=5\n"
                      b"edge.cache_capacity=5\n")
        self.files.write(rest, original)
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("continues a line into the next one", executed.stderr)
        self.assertEqual(original, self.files.read(rest))
        # A comment line ending in a backslash never continues.
        self.wrapper_fixture()
        rest = self.path("conf/rest-server.properties")
        self.files.write(rest, self.files.read(rest) + b"# pd.peers=pd:8686\\\n")
        executed = self.execute_wrapper()
        self.assertEqual(0, executed.returncode, executed.stderr)

    def test_a_token_secret_matching_the_auth_rewrite_is_refused(self):
        # docker-entrypoint writes auth.token_secret into the graph file after
        # the helper, and enable-auth.sh then rewrites the substring in it.
        self.wrapper_fixture()
        executed = self.execute_wrapper(environment={
            "HG_SERVER_AUTH_TOKEN_SECRET":
                "gremlin.graph=org.apache.hugegraph.HugeFactory"})
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("HG_SERVER_AUTH_TOKEN_SECRET", executed.stderr)
        self.assert_no_capacities_written()
        # An existing token secret in rest-server.properties is copied into the
        # graph file by the entrypoint.
        self.wrapper_fixture()
        rest = self.path("conf/rest-server.properties")
        self.files.write(rest, self.files.read(rest)
                         + b"auth.token_secret="
                           b"gremlin.graph=org.apache.hugegraph.HugeFactory\n")
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("auth.token_secret", executed.stderr)
        self.assertIn("gremlin.graph=org.apache.hugegraph.HugeFactory",
                      executed.stderr)
        self.assertNotIn("HugeFactoryAuthProxy", executed.stderr)
        self.assert_no_capacities_written()
        # With authentication off nothing rewrites the graph file.
        self.wrapper_fixture()
        rest = self.path("conf/rest-server.properties")
        self.files.write(rest, self.files.read(rest)
                         + b"auth.token_secret="
                           b"gremlin.graph=org.apache.hugegraph.HugeFactory\n")
        executed = self.execute_wrapper({"auth": {"enabled": False}},
                                        top={"hubble": {"enabled": False}})
        self.assertEqual(0, executed.returncode, executed.stderr)

    def test_synthetic_hugegraph_values_are_guarded(self):
        # wait-storage.sh maps HG_SERVER_BACKEND and HG_SERVER_PD_PEERS as
        # hugegraph.backend and hugegraph.pd.peers after the helper.
        for name, variable, value in (
                ("a trailing space in pd peers", "HG_SERVER_PD_PEERS",
                 "pd:8686 "),
                ("a sed payload in backend", "HG_SERVER_BACKEND",
                 "hstore#;esed${IFS}-i${IFS}/cache_capacity/d"
                 "${IFS}./conf/rest-server.properties;##"),
                ("a backslash in backend", "HG_SERVER_BACKEND", "hstore\\x")):
            with self.subTest(name=name):
                self.wrapper_fixture()
                executed = self.execute_wrapper(environment={variable: value})
                self.assertNotEqual(0, executed.returncode)
                self.assertIn(variable, executed.stderr)
                self.assert_no_capacities_written()

    def test_a_carriage_return_or_nul_in_rest_is_refused(self):
        # The wrapper replaces whole lines before the helper sees the file, so
        # it refuses these bytes itself.
        for name, payload, message in (
                ("carriage return",
                 b"usePD=true\redge.cache_capacity=0\n", "carriage return"),
                ("NUL byte",
                 b"usePD=true\x00\\\nvertex.cache_capacity=5\n", "NUL byte")):
            with self.subTest(name=name):
                self.wrapper_fixture()
                rest = self.path("conf/rest-server.properties")
                original = self.files.read(rest) + payload
                self.files.write(rest, original)
                executed = self.execute_wrapper()
                self.assertNotEqual(0, executed.returncode)
                self.assertIn(message, executed.stderr)
                self.assertEqual(original, self.files.read(rest))

    def test_a_graph_must_name_the_auth_proxy_while_auth_is_enabled(self):
        # enable-auth.sh rewrites only conf/graphs/hugegraph.properties, so
        # every other graph file must already name the auth proxy.
        relative = "conf/graphs/hugegraph.properties"
        self.wrapper_fixture()
        self.files.write(self.path(relative), self.files.read(self.path(relative)).replace(
            b"gremlin.graph=org.apache.hugegraph.HugeFactory\n", b""))
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("does not resolve gremlin.graph", executed.stderr)
        self.assert_no_capacities_written()
        # A second graph file is not rewritten by the script.
        self.wrapper_fixture()
        self.files.write(self.path("conf/graphs/other.properties"),
                         b"gremlin.graph=org.apache.hugegraph.HugeFactory\n"
                         b"backend=rocksdb\nstore=hugegraph\n")
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("must name org.apache.hugegraph.auth.HugeFactoryAuthProxy",
                      executed.stderr)
        # A custom graphs directory: its hugegraph.properties is the auth
        # graph and is not rewritten by the script.
        self.wrapper_fixture()
        rest = self.path("conf/rest-server.properties")
        self.files.write(rest, b"restserver.url=http://127.0.0.1:8080\nusePD=true\n"
                               b"graphs=./conf/custom\n")
        self.files.mkdir(self.path("conf/custom"))
        self.files.write(self.path("conf/custom/hugegraph.properties"),
                         self.files.read(self.path(relative)))
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("must name org.apache.hugegraph.auth.HugeFactoryAuthProxy",
                      executed.stderr)
        self.files.write(self.path("conf/custom/hugegraph.properties"),
                         self.files.read(self.path("conf/custom/hugegraph.properties"))
                         .replace(b"gremlin.graph=org.apache.hugegraph.HugeFactory",
                                  b"gremlin.graph=org.apache.hugegraph.auth."
                                  b"HugeFactoryAuthProxy"))
        executed = self.execute_wrapper()
        self.assertEqual(0, executed.returncode, executed.stderr)
        # A graphs directory without the auth graph is refused.
        self.wrapper_fixture()
        rest = self.path("conf/rest-server.properties")
        self.files.write(rest, b"restserver.url=http://127.0.0.1:8080\nusePD=true\n"
                               b"graphs=./conf/empty\n")
        self.files.mkdir(self.path("conf/empty"))
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("missing", executed.stderr)

    def test_conf_bak_must_be_a_directory(self):
        for name, make in (
                ("regular file",
                 lambda: self.files.write(self.path("conf-bak"), b"x\n")),
                ("symlink to a file",
                 lambda: (self.files.write(self.path("not-a-dir"), b"x\n"),
                          self.files.symlink(self.path("not-a-dir"),
                                             self.path("conf-bak")))),
                ("dangling symlink",
                 lambda: self.files.symlink(self.path("missing"),
                                            self.path("conf-bak")))):
            with self.subTest(name=name):
                self.wrapper_fixture()
                make()
                executed = self.execute_wrapper()
                self.assertNotEqual(0, executed.returncode)
                self.assertIn("not a directory", executed.stderr)
                self.assert_no_capacities_written()
        self.wrapper_fixture()
        self.files.mkdir(self.path("real-bak"))
        self.files.symlink(self.path("real-bak"), self.path("conf-bak"))
        executed = self.execute_wrapper()
        self.assertEqual(0, executed.returncode, executed.stderr)

    def test_a_symlinked_rewritten_graph_must_leave_its_target_proxied(self):
        # sed -i replaces a symlinked conf/graphs/hugegraph.properties rather
        # than its target, so a loaded target must already name the auth proxy.
        self.wrapper_fixture()
        relative = "conf/graphs/hugegraph.properties"
        original = self.files.read(self.path(relative))
        self.files.rename(self.path(relative), self.path("saved.properties"))
        self.files.write(self.path("conf/graphs/other.properties"), original)
        self.files.symlink("other.properties", self.path(relative))
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("must name org.apache.hugegraph.auth.HugeFactoryAuthProxy",
                      executed.stderr)
        # A target that already names the auth proxy is accepted.
        self.wrapper_fixture()
        original = self.files.read(self.path(relative)).replace(
            b"gremlin.graph=org.apache.hugegraph.HugeFactory",
            b"gremlin.graph=org.apache.hugegraph.auth.HugeFactoryAuthProxy")
        self.files.rename(self.path(relative), self.path("saved.properties"))
        self.files.write(self.path("conf/graphs/other.properties"), original)
        self.files.symlink("other.properties", self.path(relative))
        executed = self.execute_wrapper()
        self.assertEqual(0, executed.returncode, executed.stderr)
        # A graphs path through a symlinked parent names the same entry.
        self.wrapper_fixture()
        original = self.files.read(self.path(relative))
        self.files.rename(self.path(relative), self.path("saved.properties"))
        self.files.write(self.path("conf/graphs/other.properties"), original)
        self.files.symlink("other.properties", self.path(relative))
        self.files.symlink("graphs", self.path("conf/graphs-link"))
        rest = self.path("conf/rest-server.properties")
        self.files.write(rest, self.files.read(rest).replace(
            b"graphs=./conf/graphs\n", b"graphs=./conf/graphs-link\n"))
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("must name org.apache.hugegraph.auth.HugeFactoryAuthProxy",
                      executed.stderr)

    def test_auth_keys_cannot_be_set_through_hugegraph_env(self):
        # wait-storage.sh maps hugegraph.* after enable-auth.sh, so a name that
        # matches gremlin.graph or auth.token_secret would undo the auth setup.
        for name in ("hugegraph.gremlin.graph",
                     "hugegraph.auth.token_secret", "hugegraph.auth.token.secret"):
            with self.subTest(render=name):
                rendered = self.render(yaml.safe_dump({"server": {
                    "replicas": 3,
                    "extraEnv": [{"name": name, "value": "x"}]}}))
                self.assertNotEqual(0, rendered.returncode)
                self.assertIn("authentication", rendered.stderr)
            with self.subTest(wrapper=name):
                self.wrapper_fixture()
                executed = self.execute_wrapper(environment={name: "x"})
                self.assertNotEqual(0, executed.returncode)
                self.assertIn(name, executed.stderr)
        # Without authentication the mapping is an ordinary graph property.
        self.wrapper_fixture()
        executed = self.execute_wrapper(
            {"auth": {"enabled": False}}, top={"hubble": {"enabled": False}},
            environment={"hugegraph.gremlin.graph":
                         "org.apache.hugegraph.HugeFactory"})
        self.assertEqual(0, executed.returncode, executed.stderr)

    def test_auth_env_guards_run_without_local_cache(self):
        for values, needle in (
                ({"server": {"replicas": 1, "extraEnv": [
                    {"name": "hugegraph.gremlin.graph",
                     "value": "org.apache.hugegraph.HugeFactory"}]}},
                 "authentication"),
                ({"server": {"replicas": 1, "extraEnv": [
                    {"name": "FOO",
                     "value": "x\nhugegraph.gremlin.graph="
                              "org.apache.hugegraph.HugeFactory"}]}},
                 "newline"),
                ({"server": {"replicas": 1, "extraEnv": [
                    {"name": "hugegraph.include", "value": "extra.inc"}]}},
                 "include")):
            with self.subTest(render=needle):
                rendered = self.render(yaml.safe_dump(values))
                self.assertNotEqual(0, rendered.returncode)
                self.assertIn(needle, rendered.stderr)
        self.wrapper_fixture()
        executed = self.execute_wrapper(
            {"replicas": 1},
            environment={"hugegraph.gremlin.graph":
                         "org.apache.hugegraph.HugeFactory"})
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("hugegraph.gremlin.graph", executed.stderr)
        self.wrapper_fixture()
        executed = self.execute_wrapper(
            {"replicas": 1},
            environment={"FOO": "x\nhugegraph.gremlin.graph="
                               "org.apache.hugegraph.HugeFactory"})
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("newline", executed.stderr)
        self.wrapper_fixture()
        executed = self.execute_wrapper(
            {"replicas": 1}, environment={"hugegraph.include": "extra.inc"})
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("include directive", executed.stderr)
        self.wrapper_fixture()
        executed = self.execute_wrapper(
            {"replicas": 1}, environment={"BACKEND": "hstore "})
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("BACKEND", executed.stderr)

    def test_a_non_ascii_line_matching_the_auth_rewrite_is_refused(self):
        # GNU sed in a UTF-8 locale lets '.' match a whole character, so a raw
        # non-ASCII line can match where the byte simulation does not.
        for relative, prefix in (
                ("conf/graphs/hugegraph.properties", b""),
                ("conf/rest-server.properties", b"auth.token_secret=")):
            with self.subTest(relative=relative):
                self.wrapper_fixture()
                line = prefix + ("gremlin\u00e9graph="
                                 "org.apache.hugegraph.HugeFactory").encode("utf-8")
                if prefix:
                    original = self.files.read(self.path(relative)) + line + b"\n"
                else:
                    original = self.files.read(self.path(relative)).replace(
                        b"gremlin.graph=org.apache.hugegraph.HugeFactory", line)
                self.files.write(self.path(relative), original)
                executed = self.execute_wrapper()
                self.assertNotEqual(0, executed.returncode)
                if prefix:
                    self.assertIn("auth.token_secret", executed.stderr)
                else:
                    self.assertIn("non-ASCII", executed.stderr)

    def test_legacy_backend_names_are_reserved_and_guarded(self):
        for name in ("BACKEND", "PD_PEERS"):
            with self.subTest(render=name):
                rendered = self.render(yaml.safe_dump({"server": {
                    "replicas": 3,
                    "extraEnv": [{"name": name, "value": "x"}]}}))
                self.assertNotEqual(0, rendered.returncode)
            with self.subTest(wrapper=name):
                self.wrapper_fixture()
                executed = self.execute_wrapper(environment={name: "hstore "})
                self.assertNotEqual(0, executed.returncode)
                self.assertIn(name, executed.stderr)

    def test_a_non_breaking_space_capacity_is_refused(self):
        rendered = self.render(yaml.safe_dump({"server": {
            "replicas": 1, "extraEnv": [
                {"name": "hugegraph.note", "value": "x\u00a0"}]}}))
        self.assertNotEqual(0, rendered.returncode)
        self.wrapper_fixture()
        relative = "conf/graphs/hugegraph.properties"
        original = self.files.read(self.path(relative)) + \
            b"vertex.cache_capacity=\\u00a0\n"
        self.files.write(self.path(relative), original)
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("is empty", executed.stderr)
        self.wrapper_fixture()
        executed = self.execute_wrapper(
            {"replicas": 1}, environment={"hugegraph.note": "x\u00a0"})
        self.assertNotEqual(0, executed.returncode)

    def test_one_explicit_key_keeps_its_value_and_fills_the_other(self):
        self.wrapper_fixture()
        relative = "conf/graphs/hugegraph.properties"
        original = self.files.read(self.path(relative)) + b"vertex.cache_capacity=42\n"
        self.files.write(self.path(relative), original)
        executed = self.execute_wrapper()
        self.assertEqual(0, executed.returncode, executed.stderr)
        self.assertTrue(self.files.read(self.path(relative)).endswith(original))
        self.assertEqual(("42", "0"), self.capacities(relative))

    def test_interpolated_graphs_value_is_used_literally(self):
        self.wrapper_fixture()
        rest = self.path("conf/rest-server.properties")
        original = (b"restserver.url=http://127.0.0.1:8080\nusePD=true\n"
                    b"base=decoy\ngraphs=conf/${base}\n")
        self.files.write(rest, original)
        self.files.mkdir(self.path("conf/decoy"))
        self.files.write(self.path("conf/decoy/hugegraph.properties"),
                         self.files.read(self.path("conf/graphs/hugegraph.properties")))
        self.files.mkdir(self.path("conf/${base}"))
        self.files.write(self.path("conf/${base}/hugegraph.properties"),
                         self.files.read(self.path("conf/graphs/hugegraph.properties"))
                         .replace(b"gremlin.graph=org.apache.hugegraph.HugeFactory",
                                  b"gremlin.graph="
                                  b"org.apache.hugegraph.auth.HugeFactoryAuthProxy"))
        executed = self.execute_wrapper()
        # HugeConfig reads the raw property, so the literal directory is the
        # one the Server scans; the interpolation decides nothing here.
        self.assertEqual(0, executed.returncode, executed.stderr)
        self.assertEqual(("0", "0"), self.capacities("conf/${base}/hugegraph.properties"))
        self.assertEqual(("", ""), self.capacities("conf/decoy/hugegraph.properties"))

    def test_trailing_run_decides_the_continuation(self):
        self.wrapper_fixture()
        rest = self.path("conf/rest-server.properties")
        # One escaped space and no trailing backslash: not a continuation, so
        # Commons keeps the escaped space in the value.
        self.files.write(rest, b"other=one\\ two\n")
        executed = self.execute_wrapper()
        self.assertEqual(0, executed.returncode, executed.stderr)
        self.assertEqual("one\\ two",
                         self.cache_values("conf/rest-server.properties")["other"])
        self.assertEqual(("0", "0"), self.capacities("conf/rest-server.properties"))

    def test_a_value_containing_a_space_is_refused(self):
        # The image encodes a space as a backslash and a space, and Commons
        # Configuration trims trailing whitespace before checking for a
        # continuation. A space followed by an unescaped control character
        # therefore still leaves an odd trailing backslash, so refuse every
        # space in these image-mapped values, in every mode.
        for name, server, variable, value in (
                ("usePD trailing space", {}, "HG_SERVER_USE_PD", "value "),
                ("usePD space then control", {}, "HG_SERVER_USE_PD", "value \x01"),
                ("REST URL space then vertical tab", {},
                 "HG_SERVER_REST_URL", "http://127.0.0.1:8080 \x0b"),
                ("timeout space then control", {},
                 "HG_SERVER_TASK_GREMLIN_TIMEOUT", "600 \x01"),
                ("min free memory space then control", {},
                 "HG_SERVER_MIN_FREE_MEMORY", "0 \x1f"),
                ("cluster trailing space", {}, "HG_SERVER_CLUSTER", "hg "),
                ("backend trailing space", {}, "HG_SERVER_BACKEND", "hstore "),
                ("single replica trailing space", {"replicas": 1},
                 "HG_SERVER_USE_PD", "true ")):
            with self.subTest(name=name):
                self.wrapper_fixture()
                rest = self.path("conf/rest-server.properties")
                original = self.files.read(rest)
                executed = self.execute_wrapper(server, environment={variable: value})
                self.assertNotEqual(0, executed.returncode)
                self.assertIn(variable, executed.stderr)
                self.assertIn("must not contain a space", executed.stderr)
                self.assertEqual(original, self.files.read(rest))
                self.assert_no_capacities_written()

        self.wrapper_fixture()
        executed = self.execute_wrapper(environment={
            "HG_SERVER_USE_PD": "true",
            "HG_SERVER_TASK_GREMLIN_TIMEOUT": "600",
            "HG_SERVER_REST_URL": "http://127.0.0.1:8080",
            "HG_SERVER_MIN_FREE_MEMORY": "0",
            "HG_SERVER_CLUSTER": "hg-test",
            "HG_SERVER_BACKEND": "hstore",
        })
        self.assertEqual(0, executed.returncode, executed.stderr)
        self.assertEqual(("0", "0"), self.capacities("conf/rest-server.properties"))

    def test_pd_peers_and_urls_must_be_single_line(self):
        for variable in ("HG_SERVER_PD_PEERS", "HG_SERVER_URLS_TO_PD"):
            for value in ("pd:8686\nx=1", "pd:8686\rx=1"):
                with self.subTest(variable=variable, value=value):
                    self.wrapper_fixture()
                    executed = self.execute_wrapper(environment={variable: value})
                    self.assertNotEqual(0, executed.returncode)
                    self.assertIn(variable, executed.stderr)
                    self.assert_no_capacities_written()

    def test_advertise_url_cannot_inject_a_property(self):
        for name, value in (
                ("newline", "http://example.com:8080\nvertex.cache_capacity=5"),
                ("carriage return", "http://example.com:8080\rvertex.cache_capacity=5"),
                ("tab", "http://example.com:8080\tvertex.cache_capacity=5"),
                ("control character", "http://example.com:8080\x01"),
                ("non-breaking space", "http://example.com/\u00a0path"),
                ("ideographic space", "http://example.com/\u3000path"),
                ("non-ASCII path", "http://example.com/caf\u00e9"),
                ("backslash", "http://example.com:8080\\")):
            with self.subTest(name=name):
                rendered = self.render(yaml.safe_dump({"server": {
                    "replicas": 3, "advertiseUrl": value}}))
                self.assertNotEqual(0, rendered.returncode)
                self.assertIn("server.advertiseUrl", rendered.stderr)
        rendered = self.render(yaml.safe_dump({"server": {
            "replicas": 3, "advertiseUrl": "http://example.com:8080/path"}}))
        self.assertEqual(0, rendered.returncode, rendered.stderr)

    def test_hugegraph_env_cannot_override_or_reshape_the_caches(self):
        for name in ("hugegraph.vertex.cache_capacity",
                     "hugegraph.edge.cache_capacity",
                     "hugegraph.vertex.cache.capacity",
                     "hugegraph.edge.cache.capacity",
                     "hugegraph.vertex.cache.capacit.",
                     "hugegraph......................",
                     "hugegraph.vertex.cache_capacity.",
                     "hugegraph.edge.cache_capacity.",
                     "hugegraph..vertex.cache_capacity",
                     "hugegraph." + "." * 22,
                     "hugegraph." + "." * 23):
            with self.subTest(render=name):
                rendered = self.render(yaml.safe_dump({"server": {
                    "replicas": 3, "extraEnv": [{"name": name, "value": "5"}]}}))
                self.assertNotEqual(0, rendered.returncode)
                self.assertIn("server.localCache", rendered.stderr)
        rendered = self.render(yaml.safe_dump({"server": {
            "replicas": 3, "extraEnv": [
                {"name": "hugegraph.task.gremlin_timeout", "value": "600"}]}}))
        self.assertEqual(0, rendered.returncode, rendered.stderr)
        for name in ("hugegraph.foo", "x.hugegraph.foo"):
            with self.subTest(render=name, value="with a space"):
                rendered = self.render(yaml.safe_dump({"server": {
                    "replicas": 3, "extraEnv": [
                        {"name": name, "value": "x y"}]}}))
                self.assertNotEqual(0, rendered.returncode)
                self.assertIn("whitespace", rendered.stderr)

        for name, value in (
                ("hugegraph.vertex.cache_capacity", "5"),
                ("hugegraph.edge.cache_capacity", "5"),
                ("hugegraph.vertex.cache.capacity", "5"),
                ("hugegraph.edge.cache.capacity", "5"),
                ("hugegraph.vertex.cache.capacit.", "5"),
                ("hugegraph......................", "5"),
                ("hugegraph.vertex.cache_capacity.", "1000000"),
                ("hugegraph.edge.cache_capacity.", "1000000"),
                ("hugegraph..vertex.cache_capacity", "1000000"),
                ("hugegraph." + "." * 22, "1000000"),
                ("hugegraph." + "." * 23, "1000000"),
                ("hugegraph.task.gremlin_timeout", "600\\"),
                ("hugegraph.task.gremlin_timeout", "600#;e echo${IFS}CAP=5"),
                ("hugegraph.foo", "x\nvertex.cache_capacity=5"),
                ("hugegraph.foo", "x y"),
                ("hugegraph.foo", "x&y"),
                ("hugegraph.foo", "x*y"),
                ("hugegraph.foo", "x?y")):
            with self.subTest(wrapper=name):
                self.wrapper_fixture()
                executed = self.execute_wrapper(environment={name: value})
                self.assertNotEqual(0, executed.returncode)
                self.assertIn(name, executed.stderr)
        self.wrapper_fixture()
        executed = self.execute_wrapper(environment={
            "hugegraph.task.gremlin_timeout": "600"})
        self.assertEqual(0, executed.returncode, executed.stderr)

    def test_a_whitespace_padded_capacity_key_cannot_be_matched(self):
        # wait-storage.sh matches ^\s*<suffix>\s*=, so a suffix padded with dots
        # would match an explicit "vertex.cache_capacity = 0" line.
        for name in ("hugegraph.vertex.cache_capacity.",
                     "hugegraph..vertex.cache_capacity",
                     "hugegraph.edge.cache_capacity."):
            with self.subTest(name=name):
                self.wrapper_fixture()
                relative = "conf/graphs/hugegraph.properties"
                original = self.files.read(self.path(relative)) + \
                    b"vertex.cache_capacity = 0\n"
                self.files.write(self.path(relative), original)
                executed = self.execute_wrapper(environment={name: "1000000"})
                self.assertNotEqual(0, executed.returncode)
                self.assertIn(name, executed.stderr)
                self.assertEqual(original, self.files.read(self.path(relative)))

    def test_hugegraph_env_cannot_include_or_inject_properties(self):
        # Commons Configuration resolves include/includeoptional (any case)
        # when the Server loads the file, and wait-storage.sh reads the
        # environment line by line, so a newline in any value injects another
        # mapping after the helper.
        for name in ("hugegraph.include", "hugegraph.includeoptional",
                     "hugegraph.INCLUDE", "hugegraph.IncludeOptional"):
            with self.subTest(render=name):
                rendered = self.render(yaml.safe_dump({"server": {
                    "replicas": 3,
                    "extraEnv": [{"name": name, "value": "/tmp/inc.properties"}]}}))
                self.assertNotEqual(0, rendered.returncode)
                self.assertIn("include", rendered.stderr)
            with self.subTest(wrapper=name):
                self.wrapper_fixture()
                executed = self.execute_wrapper(environment={name: "/tmp/inc.properties"})
                self.assertNotEqual(0, executed.returncode)
                self.assertIn(name, executed.stderr)
                self.assert_no_capacities_written()
        for name, server in (
                ("extraEnv value", {"replicas": 3, "extraEnv": [
                    {"name": "FOO",
                     "value": "x\nhugegraph.vertex.cache_capacity=5"}]}),
                ("javaOpts", {"replicas": 3, "javaOpts": "-Xmx1g\n-Dx=y"})):
            with self.subTest(render=name):
                rendered = self.render(yaml.safe_dump({"server": server}))
                self.assertNotEqual(0, rendered.returncode)
                self.assertIn("newline", rendered.stderr)
        for name, environment in (
                ("newline in a non-hugegraph value",
                 {"FOO": "x\nhugegraph.vertex.cache_capacity=5"}),
                ("carriage return in a non-hugegraph value",
                 {"FOO": "x\rhugegraph.edge.cache_capacity=5"}),
                ("newline in a chart variable", {"HG_SERVER_USE_PD": "true\nx=1"}),
                ("newline in a hugegraph value", {"hugegraph.foo": "x\ny"})):
            with self.subTest(wrapper=name):
                self.wrapper_fixture()
                executed = self.execute_wrapper(environment=environment)
                self.assertNotEqual(0, executed.returncode)
                self.assertIn(next(iter(environment)), executed.stderr)
                self.assert_no_capacities_written()

    def test_helper_must_report_that_it_applied(self):
        self.wrapper_fixture()
        # The marker line is what proves the appends happened; the wrapper
        # requires it, and a JVM option that stops the runtime before the
        # helper runs cannot print it.
        executed = self.execute_wrapper()
        self.assertEqual(0, executed.returncode, executed.stderr)
        self.assertIn("server.localCache: applied", executed.stderr)
        self.assertEqual(("0", "0"), self.capacities("conf/graphs/hugegraph.properties"))
        # A helper that exits 0 without printing the marker must not let the
        # Pod start.
        self.wrapper_fixture()
        self.files.write(self.path("opt/hugegraph-local-cache/ServerLocalCache.java"), b"""
public final class ServerLocalCache {
    public static void main(String[] arguments) {
    }
}
""")
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertNotIn("server.localCache: applied", executed.stderr)

    def test_unreadable_graph_stops_the_pod(self):
        self.wrapper_fixture()
        relative = "conf/graphs/hugegraph.properties"
        original = self.files.read(self.path(relative))
        self.files.chmod(self.path(relative), 0o000)
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.files.chmod(self.path(relative), 0o644)
        self.assertEqual(original, self.files.read(self.path(relative)))
        self.assert_no_capacities_written()

    def test_read_only_file_is_rejected_before_any_write(self):
        self.wrapper_fixture()
        relative = "conf/graphs/hugegraph.properties"
        original = self.files.read(self.path(relative))
        self.files.chmod(self.path(relative), 0o444)
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("not writable", executed.stderr)
        self.assertEqual(original, self.files.read(self.path(relative)))
        self.assert_no_capacities_written()

    def test_links_keep_their_target_and_are_written_once(self):
        self.wrapper_fixture()
        target = self.path("shared.properties")
        self.files.write(target, self.files.read(self.path("conf/graphs/hugegraph.properties")))
        self.files.symlink(target, self.path("conf/graphs/linked.properties"))
        self.files.hardlink(target, self.path("conf/graphs/hardlinked.properties"))
        before = self.files.read(target)
        # The linked copies keep the plain factory, which enable-auth.sh does
        # not rewrite, so run this link check without authentication.
        executed = self.execute_wrapper({"auth": {"enabled": False}},
                                        top={"hubble": {"enabled": False}})
        self.assertEqual(0, executed.returncode, executed.stderr)
        self.assertTrue(self.files.is_symlink(self.path("conf/graphs/linked.properties")))
        self.assertEqual(ZEROS + before, self.files.read(target))
        self.assertEqual(("0", "0"), self.capacities("conf/graphs/linked.properties"))

    def test_graph_directory_outside_the_root_is_rejected(self):
        self.wrapper_fixture()
        original = self.files.read(self.path("conf/graphs/hugegraph.properties"))
        self.files.write(self.outside("other.properties"), b"other=untouched\n")
        self.files.rename(self.path("conf/graphs"), self.path("conf/original-graphs"))
        self.files.symlink(self.outside_root, self.path("conf/graphs"))
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("working directory", executed.stderr)
        self.assertEqual(original,
                         self.files.read(self.path("conf/original-graphs/hugegraph.properties")))
        self.assert_no_capacities_written(("conf/rest-server.properties",))
        self.assertEqual(b"other=untouched\n", self.files.read(self.outside("other.properties")))

    def test_graph_file_outside_the_root_is_rejected(self):
        self.wrapper_fixture()
        self.files.write(self.outside("escaped.properties"), b"other=untouched\n")
        self.files.symlink(self.outside("escaped.properties"),
                           self.path("conf/graphs/escaped.properties"))
        graph_before = self.files.read(self.path("conf/graphs/hugegraph.properties"))
        executed = self.execute_wrapper()
        self.assertNotEqual(0, executed.returncode)
        self.assertIn("outside the working directory", executed.stderr)
        self.assertEqual(graph_before,
                         self.files.read(self.path("conf/graphs/hugegraph.properties")))
        self.assert_no_capacities_written()
        self.assertEqual(b"other=untouched\n", self.files.read(self.outside("escaped.properties")))


if __name__ == "__main__":
    unittest.main()
