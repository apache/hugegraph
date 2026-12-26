/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hugegraph.unit.core;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.Assert;
import org.junit.Test;

public class PolicyServerModeTest {

    @Test
    public void testLegacyHttpWebSocketAndBytecode() throws Exception {
        run("legacy", null, true);
    }

    @Test
    public void testDefaultHttpWebSocketAndBytecode() throws Exception {
        run(null, null, true);
    }

    @Test
    public void testPolicyHttpWebSocketAndBytecode() throws Exception {
        run("policy", null, true);
    }

    @Test
    public void testInvalidModeAndInstalledManagerFailStartup() throws Exception {
        run("unknown", null, false);
        run("combined", null, false);
        run("policy-only", null, false);
        run("policy", "installed", false);
        run(null, "installed", false);
    }

    @Test
    public void testDirectServerEntryRejectsInstalledManager() throws Exception {
        run("policy", "direct", false);
    }

    private static void run(String mode, String installed, boolean success) throws Exception {
        Path output = Files.createTempFile("hg-policy-mode-", ".log");
        Path root = Path.of("").toAbsolutePath();
        while (root != null && !Files.isDirectory(root.resolve("hugegraph-server/hugegraph-dist"))) {
            root = root.getParent();
        }
        Assert.assertNotNull("repository root", root);
        List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "@" + root.resolve("hugegraph-server/hugegraph-dist/src/assembly/static/bin/jvm-module.options"),
                "-cp", System.getProperty("java.class.path"), PolicyServerModeProbe.class.getName()));
        if (mode != null) {
            command.add(2, "-Dhugegraph.script.security.mode=" + mode);
        }
        if (installed != null) {
            command.add(installed);
        }
        // Keep the reactor's compiled classes within HSM's existing launch-directory scope.
        Process process = new ProcessBuilder(command).directory(root.toFile()).redirectErrorStream(true)
                .redirectOutput(output.toFile()).start();
        try {
            Assert.assertTrue("mode probe timeout", process.waitFor(120, TimeUnit.SECONDS));
            String log = Files.readString(output, StandardCharsets.UTF_8);
            if (success) {
                Assert.assertEquals(log, 0, process.exitValue());
                Assert.assertTrue(log, log.contains("POLICY_MODE_VERIFIED " + (mode == null ? "policy" : mode)));
            } else {
                Assert.assertNotEquals(log, 0, process.exitValue());
                Assert.assertTrue(log, log.contains(installed != null ?
                        "policy requires a JVM without a SecurityManager" : "Unknown script security mode"));
            }
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            }
            Files.deleteIfExists(output);
        }
    }
}
