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

package org.apache.hugegraph.ct.node;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class AbstractNodeWrapperTest {

    private static final String START_LINE = "node is ready";

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void testStartedRequiresLiveProcess() throws Exception {
        TestNodeWrapper wrapper = new TestNodeWrapper(newNodeDirectory());
        Files.write(Paths.get(wrapper.getLogPath()),
                    START_LINE.getBytes(StandardCharsets.UTF_8));

        Assert.assertFalse(wrapper.isStarted());

        Process process = startSleeperProcess();
        wrapper.attach(process);
        try {
            Assert.assertTrue(process.isAlive());
            Assert.assertTrue(wrapper.isStarted());
        } finally {
            process.destroyForcibly();
            process.waitFor(10, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testRestartWaitsForForcedExit() throws Exception {
        TestNodeWrapper wrapper = new TestNodeWrapper(newNodeDirectory());
        TestProcess oldProcess = new TestProcess(true);
        TestProcess newProcess = new TestProcess(false);
        wrapper.attach(oldProcess);
        wrapper.replacement = newProcess;

        wrapper.restart();

        Assert.assertEquals(List.of(20L, 10L), oldProcess.waits);
        Assert.assertTrue(oldProcess.forceRequested);
        Assert.assertFalse(oldProcess.isAlive());
        Assert.assertSame(newProcess, wrapper.instance);
    }

    @Test
    public void testRestartRetainsProcessWhenForcedExitTimesOut() throws Exception {
        TestNodeWrapper wrapper = new TestNodeWrapper(newNodeDirectory());
        TestProcess oldProcess = new TestProcess(false);
        wrapper.attach(oldProcess);
        wrapper.replacement = new TestProcess(false);

        Assert.assertThrows(AssertionError.class, wrapper::restart);

        Assert.assertEquals(List.of(20L, 10L), oldProcess.waits);
        Assert.assertTrue(oldProcess.forceRequested);
        Assert.assertTrue(oldProcess.isAlive());
        Assert.assertSame(oldProcess, wrapper.instance);
    }

    @Test
    public void testStopDumpsLogOfUnexpectedlyExitedProcess() throws Exception {
        TestNodeWrapper wrapper = new TestNodeWrapper(newNodeDirectory());
        String failure = "fatal startup failure";
        Files.write(Paths.get(wrapper.getLogPath()),
                    failure.getBytes(StandardCharsets.UTF_8));
        Process process = startExitedProcess();
        wrapper.attach(process);

        PrintStream originalOut = System.out;
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try {
            System.setOut(new PrintStream(output, true,
                                          StandardCharsets.UTF_8.name()));
            wrapper.stop();
        } finally {
            System.setOut(originalOut);
        }

        String diagnostics = output.toString(StandardCharsets.UTF_8.name());
        Assert.assertTrue(diagnostics, diagnostics.contains(failure));
    }

    @Test
    public void testModuleOptionsRejectMissingFile() throws Exception {
        TestNodeWrapper wrapper = new TestNodeWrapper(newNodeDirectory());
        Path options = temporaryFolder.newFile("jvm-module.options").toPath();
        Assert.assertEquals("@" + options.toAbsolutePath(), wrapper.moduleOptions(options));
        Files.delete(options);
        Assert.assertThrows(IOException.class, () -> wrapper.moduleOptions(options));
    }

    @Test
    public void testStopForwardsStartupLogBeforeCleanup() throws Exception {
        File nodeDirectory = newNodeDirectory();
        TestNodeWrapper wrapper = new TestNodeWrapper(nodeDirectory);
        Files.writeString(Paths.get(wrapper.getLogPath()),
                          "startup diagnostic\n" + "operation succeeded\n".repeat(250));
        wrapper.attach(startSleeperProcess());
        PrintStream originalOut = System.out;
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try {
            System.setOut(new PrintStream(output, true, StandardCharsets.UTF_8.name()));
            wrapper.stop();
        } finally {
            System.setOut(originalOut);
        }
        Assert.assertTrue(output.toString(StandardCharsets.UTF_8.name()).contains("startup diagnostic"));
        Assert.assertFalse(nodeDirectory.exists());
    }

    @Test
    public void testStopRetainsDirectoryWhenLogIsUnavailable() throws Exception {
        for (boolean malformed : new boolean[]{false, true}) {
            File nodeDirectory = newNodeDirectory();
            TestNodeWrapper wrapper = new TestNodeWrapper(nodeDirectory);
            if (malformed) {
                Files.write(Paths.get(wrapper.getLogPath()), new byte[]{(byte) 0xff});
            }
            wrapper.attach(startSleeperProcess());
            PrintStream originalOut = System.out;
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            try {
                System.setOut(new PrintStream(output, true, StandardCharsets.UTF_8.name()));
                wrapper.stop();
            } finally {
                System.setOut(originalOut);
            }
            Assert.assertFalse(wrapper.isAlive());
            Assert.assertTrue(nodeDirectory.exists());
            Assert.assertTrue(output.toString(StandardCharsets.UTF_8.name())
                                    .contains("Unable to inspect cluster runtime logs:"));
        }
    }

    private File newNodeDirectory() throws Exception {
        File nodeDirectory = temporaryFolder.newFolder();
        File logDirectory = new File(nodeDirectory, "logs");
        Assert.assertTrue(logDirectory.mkdir());
        return nodeDirectory;
    }

    private static Process startSleeperProcess() throws Exception {
        String java = javaExecutable();
        String classpath = testClassesPath();
        return new ProcessBuilder(java, "-cp", classpath,
                                  Sleeper.class.getName()).start();
    }

    private static Process startExitedProcess() throws Exception {
        Process process = new ProcessBuilder(javaExecutable(), "-version").start();
        Assert.assertTrue(process.waitFor(10, TimeUnit.SECONDS));
        return process;
    }

    private static String javaExecutable() {
        String executable = System.getProperty("os.name").startsWith("Windows") ?
                            "java.exe" : "java";
        return Paths.get(System.getProperty("java.home"), "bin", executable)
                    .toString();
    }

    private static String testClassesPath() throws URISyntaxException {
        return Paths.get(AbstractNodeWrapperTest.class.getProtectionDomain()
                                                     .getCodeSource()
                                                     .getLocation()
                                                     .toURI())
                    .toString();
    }

    public static class Sleeper {

        public static void main(String[] args) throws Exception {
            TimeUnit.SECONDS.sleep(30);
        }
    }

    private static class TestNodeWrapper extends AbstractNodeWrapper {

        private File nodeDirectory;
        private Process replacement;

        private TestNodeWrapper(File nodeDirectory) {
            this.nodeDirectory = nodeDirectory;
            this.startLine = START_LINE;
        }

        private void attach(Process process) {
            this.instance = process;
        }

        @Override
        public void start() {
            this.instance = this.replacement;
        }

        @Override
        public String getID() {
            return "TestNode";
        }

        @Override
        public String getNodePath() {
            if (this.nodeDirectory == null) {
                return System.getProperty("java.io.tmpdir") + File.separator;
            }
            return this.nodeDirectory.getAbsolutePath() + File.separator;
        }
    }

    private static class TestProcess extends Process {

        private final boolean exitsAfterForce;
        private final List<Long> waits = new ArrayList<>();
        private boolean alive = true;
        private boolean forceRequested;

        private TestProcess(boolean exitsAfterForce) {
            this.exitsAfterForce = exitsAfterForce;
        }

        @Override
        public OutputStream getOutputStream() {
            return OutputStream.nullOutputStream();
        }

        @Override
        public InputStream getInputStream() {
            return InputStream.nullInputStream();
        }

        @Override
        public InputStream getErrorStream() {
            return InputStream.nullInputStream();
        }

        @Override
        public int waitFor() {
            throw new UnsupportedOperationException("Expected a bounded wait");
        }

        @Override
        public boolean waitFor(long timeout, TimeUnit unit) {
            this.waits.add(unit.toSeconds(timeout));
            if (this.forceRequested && this.exitsAfterForce) {
                this.alive = false;
            }
            return !this.alive;
        }

        @Override
        public int exitValue() {
            if (this.alive) {
                throw new IllegalThreadStateException();
            }
            return 0;
        }

        @Override
        public boolean isAlive() {
            return this.alive;
        }

        @Override
        public void destroy() {
            // Simulate a child that ignores graceful termination.
        }

        @Override
        public Process destroyForcibly() {
            this.forceRequested = true;
            return this;
        }
    }
}
