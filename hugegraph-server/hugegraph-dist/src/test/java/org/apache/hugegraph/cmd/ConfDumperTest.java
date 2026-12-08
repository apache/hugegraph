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

package org.apache.hugegraph.cmd;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;

import org.apache.commons.configuration2.builder.fluent.Configurations;
import org.apache.hugegraph.config.OptionSpace;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ConfDumperTest {

    @Rule
    public final TemporaryFolder directory = TemporaryFolder.builder().assureDeletion().build();

    @Test
    public void testKeepsPublicValuesAndRedactsCredentials() throws Exception {
        String source = """
                        task.schedule_period=23
                        auth.token_expire=42
                        restserver.url=127.0.0.1:9000
                        auth.admin_pa=admin-fixture-only
                        auth.token_secret=token-fixture-only
                        service.access_pd_token=pd-fixture-only
                        server.k8s_client_key=key-fixture-only
                        meta.client_key=meta-fixture-only
                        hbase.kerberos_keytab=keytab-fixture-only
                        gremlinserver.url=fixture-user:bare-fixture-only@127.0.0.1:8182
                        server.k8s_url=https://127.0.0.1:8888?key=url-fixture-only
                        server.urls_to_pd=https://user:userinfo-fixture-only@127.0.0.1:8080
                        unregistered.option=unknown-fixture-only
                        """;
        Path input = this.writeConfig("settings with spaces.properties", source);
        Path output = ConfDumper.dump(input);
        String snapshot = Files.readString(output);
        var properties = new Configurations().properties(output.toFile());

        assertEquals(Path.of(input + ".default"), output);
        assertEquals(source, Files.readString(input));
        assertEquals(23, properties.getInt("task.schedule_period"));
        assertEquals(42L, properties.getLong("auth.token_expire"));
        assertEquals("http://127.0.0.1:9000", properties.getString("restserver.url"));
        for (String name : List.of("auth.admin_pa", "auth.token_secret", "service.access_pd_token",
                                  "server.k8s_client_key", "meta.client_key",
                                  "gremlinserver.url",
                                  "server.k8s_url", "server.urls_to_pd", "ssl.keystore_password")) {
            assertEquals(name, "<redacted>", properties.getString(name));
        }
        if (OptionSpace.containKey("hbase.kerberos_keytab")) {
            assertEquals("<redacted>", properties.getString("hbase.kerberos_keytab"));
        }
        assertFalse(snapshot.contains("fixture-only"));
        assertFalse(properties.containsKey("unregistered.option"));

        List<String> names = new ArrayList<>();
        properties.getKeys().forEachRemaining(names::add);
        assertEquals(names.stream().sorted().toList(), names);
        if (Files.getFileStore(output).supportsFileAttributeView("posix")) {
            assertEquals(PosixFilePermissions.fromString("rw-------"),
                         Files.getPosixFilePermissions(output));
        }
    }

    @Test
    public void testRedactsSchemelessQueriesAndLaterAddresses() throws Exception {
        Path input = this.writeConfig("endpoints.properties", """
                restserver.url=127.0.0.1:8080?token=query-fixture-only
                gremlinserver.url=127.0.0.1:8182#fragment-fixture-only
                server.urls_to_pd=127.0.0.1:8080, user:list-fixture-only@127.0.0.1:8081
                k8s.hugegraph_url=127.0.0.1:8080?token=k8s-fixture-only
                """);
        Path output = ConfDumper.dump(input);
        var snapshot = new Configurations().properties(output.toFile());

        assertEquals("<redacted>", snapshot.getString("restserver.url"));
        assertEquals("<redacted>", snapshot.getString("gremlinserver.url"));
        assertEquals("<redacted>", snapshot.getString("server.urls_to_pd"));
        assertEquals("<redacted>", snapshot.getString("k8s.hugegraph_url"));
        assertFalse(Files.readString(output).contains("fixture-only"));
    }

    @Test
    public void testRepeatedExportReplacesTheSnapshot() throws Exception {
        Path input = this.writeConfig("repeat.properties", "task.schedule_period=7\n");
        Path output = ConfDumper.dump(input);
        String first = Files.readString(output);

        ConfDumper.dump(input);
        assertEquals(first, Files.readString(output));
        Files.writeString(input, "task.schedule_period=13\n");
        ConfDumper.dump(input);
        assertEquals(13, new Configurations().properties(output.toFile())
                                            .getInt("task.schedule_period"));
    }

    @Test
    public void testInvalidConfigurationKeepsExistingSnapshot() throws Exception {
        Path input = this.writeConfig("keep.properties", "task.schedule_period=9\n");
        Path output = ConfDumper.dump(input);
        String original = Files.readString(output);
        Files.writeString(input, "task.schedule_period=not-an-integer\n");

        assertThrows(RuntimeException.class, () -> ConfDumper.dump(input));
        assertEquals(original, Files.readString(output));
        try (var files = Files.list(output.getParent())) {
            assertFalse(files.anyMatch(p -> p.getFileName().toString().endsWith(".tmp")));
        }
    }

    @Test
    public void testFailedReplacementCleansTemporaryReport() throws Exception {
        String configuration = "task.schedule_period=7\n";
        Path input = this.writeConfig("blocked.properties", configuration);
        Path output = Files.createDirectory(Path.of(input + ".default"));
        Path sentinel = Files.writeString(output.resolve("existing.txt"), "keep me\n");

        assertThrows(IOException.class, () -> ConfDumper.dump(input));

        assertEquals(configuration, Files.readString(input));
        assertEquals("keep me\n", Files.readString(sentinel));
        try (var files = Files.list(output.getParent())) {
            assertFalse(files.anyMatch(p -> p.getFileName().toString().startsWith(".hugegraph-config-")));
        }
    }

    @Test
    public void testReadsYamlAndXml() throws Exception {
        Path yaml = this.writeConfig("source.yaml", "task:\n  schedule_period: 37\n");
        Path xml = this.writeConfig("source.xml", """
                <configuration>
                    <task><schedule_period>19</schedule_period></task>
                </configuration>
                """);

        assertEquals(37, new Configurations().properties(ConfDumper.dump(yaml).toFile())
                                            .getInt("task.schedule_period"));
        assertEquals(19, new Configurations().properties(ConfDumper.dump(xml).toFile())
                                            .getInt("task.schedule_period"));
    }

    @Test
    public void testEscapesMultilineValuesInReport() throws Exception {
        Path input = this.writeConfig("multiline.properties",
                                      "rocksdb.data_path=folder\\nrecognize.fake=other\n");
        Path output = ConfDumper.dump(input);
        var snapshot = new Configurations().properties(output.toFile());

        assertEquals("folder\nrecognize.fake=other", snapshot.getString("rocksdb.data_path"));
        assertFalse(snapshot.containsKey("recognize.fake"));
    }

    @Test
    public void testRejectsInputSymlinkPointingToReport() throws Exception {
        Path report = this.writeConfig("linked.properties.default", "task.schedule_period=23\n");
        assumeTrue(Files.getFileStore(report).supportsFileAttributeView("posix"));
        Path input = report.resolveSibling("linked.properties");
        Files.createSymbolicLink(input, report.getFileName());

        assertThrows(IOException.class, () -> ConfDumper.dump(input));

        assertTrue(Files.isSymbolicLink(input));
        assertEquals("task.schedule_period=23\n", Files.readString(report));
        assertEquals("task.schedule_period=23\n", Files.readString(input));
    }

    @Test
    public void testReplacesOutputSymlinkWithoutWritingItsTarget() throws Exception {
        Path input = this.writeConfig("source.properties", "task.schedule_period=7\n");
        assumeTrue(Files.getFileStore(input).supportsFileAttributeView("posix"));
        Path preserved = this.writeConfig("preserve.txt", "untouched\n");
        Path output = Path.of(input + ".default");
        Files.createSymbolicLink(output, preserved.getFileName());

        assertEquals(output, ConfDumper.dump(input));
        assertTrue(Files.isRegularFile(output));
        assertFalse(Files.isSymbolicLink(output));
        assertEquals("untouched\n", Files.readString(preserved));
    }

    private Path writeConfig(String name, String value) throws IOException {
        Path file = this.directory.getRoot().toPath().resolve(name);
        Files.writeString(file, value);
        return file;
    }
}
