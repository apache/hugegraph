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

package org.apache.hugegraph.unit.cmd;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import org.apache.hugegraph.cmd.AuthConfigTool;
import org.apache.hugegraph.dist.RegisterUtil;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

public class AuthConfigToolTest {

    private static final String STANDARD =
            "org.apache.hugegraph.auth.StandardAuthenticator";
    private static final String ALLOW_ALL =
            "org.apache.tinkerpop.gremlin.server.auth" +
            ".AllowAllAuthenticator";

    private Path workDir;

    @BeforeClass
    public static void registerOptions() {
        RegisterUtil.registerServer();
    }

    @Before
    public void setup() throws IOException {
        this.workDir = Files.createTempDirectory("auth-config-tool-test");
    }

    @After
    public void teardown() throws IOException {
        try (Stream<Path> paths = Files.walk(this.workDir)) {
            for (Path pth : paths.sorted(Comparator.reverseOrder())
                                  .toArray(Path[]::new)) {
                Files.deleteIfExists(pth);
            }
        }
    }

    private String runTool(String... args) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        PrintStream original = System.out;
        System.setOut(new PrintStream(out, true, StandardCharsets.UTF_8));
        try {
            AuthConfigTool.main(args);
        } finally {
            System.setOut(original);
        }
        String captured = out.toString(StandardCharsets.UTF_8).trim();
        int lastBreak = captured.lastIndexOf('\n');
        // Logging may share stdout; the tool answer is the last line.
        return lastBreak >= 0 ? captured.substring(lastBreak + 1) : captured;
    }

    private Path writeProps(String... lines) throws IOException {
        Path file = this.workDir.resolve("rest-server.properties");
        Files.write(file, (String.join("\n", lines) + "\n")
                        .getBytes(StandardCharsets.UTF_8));
        return file;
    }

    private long countLines(Path file, String prefix) throws IOException {
        return Files.readAllLines(file, StandardCharsets.UTF_8).stream()
                    .filter(line -> line.startsWith(prefix)).count();
    }

    @Test
    public void testGetReturnsFirstDefinition() throws IOException {
        Path file = writeProps("auth.authenticator=" + STANDARD,
                               "auth.authenticator=" + ALLOW_ALL);
        String value = runTool("get", file.toString(),
                               "auth.authenticator");
        Assert.assertEquals(STANDARD, value);
        Assert.assertEquals("", runTool("get", file.toString(),
                                        "auth.graph_store"));
    }

    @Test
    public void testSetReplacesValue() throws IOException {
        Path file = writeProps("auth.token_secret=old-secret");
        runTool("set", file.toString(), "auth.token_secret",
                "new secret with spaces");
        Assert.assertEquals("new secret with spaces",
                            runTool("get", file.toString(),
                                    "auth.token_secret"));
        Assert.assertEquals(1, countLines(file, "auth.token_secret="));
    }

    @Test
    public void testEnsureSetsWhenAbsent() throws IOException {
        Path file = writeProps("restserver.url=http://localhost:8180");
        runTool("ensure", file.toString(), "auth.authenticator", STANDARD);
        Assert.assertEquals(STANDARD, runTool("get", file.toString(),
                                              "auth.authenticator"));
    }

    @Test
    public void testEnsureCollapsesDuplicates() throws IOException {
        Path file = writeProps("auth.authenticator=" + STANDARD,
                               "auth.authenticator=" + STANDARD);
        runTool("ensure", file.toString(), "auth.authenticator", STANDARD,
                "strict");
        Assert.assertEquals(1, countLines(file, "auth.authenticator="));
        Assert.assertEquals(STANDARD, runTool("get", file.toString(),
                                              "auth.authenticator"));
    }

    private Path shippedGremlinYaml() {
        return Paths.get("..", "hugegraph-dist", "src", "assembly",
                         "static", "conf", "gremlin-server.yaml")
                   .normalize();
    }

    @Test
    public void testYamlAuthNoneForShippedConfig() {
        Path shipped = shippedGremlinYaml();
        Assume.assumeTrue(Files.isRegularFile(shipped));
        Assert.assertEquals("none", runTool("yaml-auth",
                                            shipped.toString(), STANDARD));
    }

    @Test
    public void testYamlAuthMatchingAndNamed() throws IOException {
        Path shipped = shippedGremlinYaml();
        Assume.assumeTrue(Files.isRegularFile(shipped));
        String text = new String(Files.readAllBytes(shipped),
                                 StandardCharsets.UTF_8);
        Path copy = this.workDir.resolve("gremlin-server.yaml");
        Files.write(copy, (text + "\nauthentication:\n" +
                         "  authenticator: " + STANDARD + "\n")
                        .getBytes(StandardCharsets.UTF_8));
        Assert.assertEquals("matching",
                            runTool("yaml-auth", copy.toString(), STANDARD));
        Assert.assertEquals("named",
                            runTool("yaml-auth", copy.toString(), ALLOW_ALL));
    }

    @Test
    public void testSetKeepsSupplementaryCharactersAndEqualsSeparator()
            throws IOException {
        String secret = "s3cret-\uD83D\uDE00-\u65E5\u672C";
        Path file = writeProps("auth.token_secret=old-secret",
                               "restserver.url = http://localhost:8180");
        runTool("set", file.toString(), "auth.token_secret", secret);
        Assert.assertEquals(secret, runTool("get", file.toString(),
                                            "auth.token_secret"));
        List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        Assert.assertTrue(lines.contains("auth.token_secret=" +
                                         "s3cret-\\ud83d\\ude00-\\u65e5\\u672c"));
        // A key the entrypoint reads with read_property("restserver.url=")
        // has to come back in that shape after any save.
        Assert.assertTrue(lines.contains("restserver.url=http://localhost:8180"));
    }

    @Test
    public void testSetWritesAppendedKeyWithEqualsSeparator()
            throws IOException {
        Path file = writeProps("auth.token_secret=old-secret");
        runTool("set", file.toString(), "restserver.url",
                "http://localhost:8180");
        Assert.assertTrue(Files.readAllLines(file, StandardCharsets.UTF_8)
                               .contains("restserver.url=http://localhost:8180"));
    }

    @Test
    public void testSetKeepsDuplicatesUntilEnsureCollapses()
            throws IOException {
        Path file = writeProps("auth.authenticator=" + STANDARD,
                               "auth.authenticator=" + ALLOW_ALL,
                               "auth.graph_store=hugegraph",
                               "auth.graph_store=hugegraph");
        runTool("set", file.toString(), "auth.token_secret", "secret");
        Assert.assertEquals(2, countLines(file, "auth.authenticator="));
        Assert.assertEquals(2, countLines(file, "auth.graph_store="));
        Assert.assertEquals(STANDARD, runTool("get", file.toString(),
                                              "auth.authenticator"));
        runTool("ensure", file.toString(), "auth.graph_store", "hugegraph",
                "strict");
        Assert.assertEquals(1, countLines(file, "auth.graph_store="));
        Assert.assertEquals("hugegraph",
                            runTool("get", file.toString(),
                                    "auth.graph_store"));
    }

    @Test
    public void testSetKeepsDuplicatedEscapedKey() throws IOException {
        Path file = writeProps("plugin\\ key=first",
                               "plugin\\ key=second",
                               "a\\:b=one",
                               "a\\:b=two");
        runTool("set", file.toString(), "auth.token_secret", "secret");
        List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        Assert.assertTrue(lines.contains("plugin\\ key=first"));
        Assert.assertTrue(lines.contains("plugin\\ key=second"));
        Assert.assertTrue(lines.contains("a\\:b=one"));
        Assert.assertTrue(lines.contains("a\\:b=two"));
        Assert.assertEquals("first",
                            runTool("get", file.toString(), "plugin key"));
    }

    @Test
    public void testUtf8CommentSurvivesTwoSaves() throws IOException {
        String comment = "# \u4e2d\u6587\u6ce8\u91ca";
        Path file = writeProps(comment, "auth.token_secret=old");
        runTool("set", file.toString(), "auth.token_secret", "one");
        runTool("set", file.toString(), "auth.token_secret", "two");
        byte[] bytes = Files.readAllBytes(file);
        String text = new String(bytes, StandardCharsets.ISO_8859_1);
        String firstLine = text.substring(0, text.indexOf('\n'));
        Assert.assertArrayEquals(comment.getBytes(StandardCharsets.UTF_8),
                                 firstLine.getBytes(
                                         StandardCharsets.ISO_8859_1));
        Assert.assertEquals("two", runTool("get", file.toString(),
                                           "auth.token_secret"));
    }

    @Test
    public void testYamlAuthNamelessForNullAuthenticator()
            throws IOException {
        Path shipped = shippedGremlinYaml();
        Assume.assumeTrue(Files.isRegularFile(shipped));
        String text = new String(Files.readAllBytes(shipped),
                                 StandardCharsets.UTF_8);
        for (String spelling : new String[]{"null", "~"}) {
            Path copy = this.workDir.resolve("gremlin-null.yaml");
            Files.write(copy, (text + "\nauthentication:\n" +
                             "  authenticator: " + spelling + "\n")
                            .getBytes(StandardCharsets.UTF_8));
            Assert.assertEquals("nameless",
                                runTool("yaml-auth", copy.toString(),
                                        STANDARD));
        }
    }

    @Test
    public void testYamlAuthNamelessWhenNoAuthenticator()
            throws IOException {
        Path shipped = shippedGremlinYaml();
        Assume.assumeTrue(Files.isRegularFile(shipped));
        String text = new String(Files.readAllBytes(shipped),
                                 StandardCharsets.UTF_8);
        Path copy = this.workDir.resolve("gremlin-nameless.yaml");
        Files.write(copy, (text + "\nauthentication:\n" +
                         "  authenticationHandler: " +
                         "org.apache.hugegraph.auth.WsAndHttpBasicAuthHandler\n")
                        .getBytes(StandardCharsets.UTF_8));
        Assert.assertEquals("nameless",
                            runTool("yaml-auth", copy.toString(), STANDARD));
    }

}
