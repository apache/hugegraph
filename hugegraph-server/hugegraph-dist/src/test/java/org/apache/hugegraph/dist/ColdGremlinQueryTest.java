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

package org.apache.hugegraph.dist;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;

import org.apache.commons.io.FileUtils;
import org.apache.hugegraph.HugeFactory;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.auth.HugeUser;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.query.ConditionQuery;
import org.apache.hugegraph.security.HugeSecurityManager;
import org.apache.hugegraph.security.script.ScriptPolicyRuntime;
import org.apache.hugegraph.type.HugeType;
import org.apache.hugegraph.util.Log;
import org.apache.hugegraph.util.StringEncoding;
import org.apache.tinkerpop.gremlin.driver.Client;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.RequestOptions;
import org.apache.tinkerpop.gremlin.groovy.jsr223.GremlinGroovyScriptEngine;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.junit.Assert;
import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public class ColdGremlinQueryTest {

    private enum Startup {
        LEGACY, DEFAULT, AUTHENTICATED, FORWARDED
    }

    @Test
    public void testEarlyInitializationOnConfigurationFailure() throws Exception {
        Path sourceRoot = Path.of(System.getProperty("basedir", System.getProperty("user.dir")))
                              .getParent().getParent();
        Path target = sourceRoot.resolve("hugegraph-server/hugegraph-dist/target");
        Path fixture = Files.createTempDirectory(Files.createDirectories(target), "cold-constructor-");
        Path output = fixture.resolve("constructor.log");
        Process process = null;
        try {
            process = startJvm(sourceRoot, output, "early", fixture.resolve("missing.yaml").toString());
            Assert.assertTrue("Constructor JVM timed out", process.waitFor(60, TimeUnit.SECONDS));
            Assert.assertEquals(Files.readString(output), 0, process.exitValue());
            Assert.assertTrue(Files.readString(output), Files.readString(output).contains("early-initialization-ok"));
        } finally {
            stop(process);
            FileUtils.deleteDirectory(fixture.toFile());
        }
    }

    @Test
    public void testFirstGremlinQueryThroughServerStartup() throws Exception {
        assertFirstQuery(Startup.LEGACY);
    }

    @Test
    public void testFirstGremlinQueryWithDefaultPolicy() throws Exception {
        assertFirstQuery(Startup.DEFAULT);
    }

    @Test
    public void testAuthenticatedDefaultPolicy() throws Exception {
        assertFirstQuery(Startup.AUTHENTICATED);
    }

    @Test
    public void testAuthenticatedForwardedPolicy() throws Exception {
        assertFirstQuery(Startup.FORWARDED);
    }

    private static void assertFirstQuery(Startup startup) throws Exception {
        boolean legacy = startup == Startup.LEGACY;
        boolean authenticated = startup == Startup.AUTHENTICATED || startup == Startup.FORWARDED;
        // A hostname keeps the HTTP forwarding route even on the same host.
        String gremlinHost = startup == Startup.FORWARDED ? "localhost" : "127.0.0.1";
        Path sourceRoot = Path.of(System.getProperty("basedir", System.getProperty("user.dir")))
                              .getParent().getParent();
        Path target = sourceRoot.resolve("hugegraph-server/hugegraph-dist/target");
        Path fixture = Files.createTempDirectory(Files.createDirectories(target), "cold-gremlin-");
        Path output = fixture.resolve("server.log");
        Process server = null;
        try {
            int restPort;
            int gremlinPort;
            try (ServerSocket rest = new ServerSocket(0, 0, InetAddress.getLoopbackAddress());
                 ServerSocket gremlin = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
                restPort = rest.getLocalPort();
                gremlinPort = gremlin.getLocalPort();
            }
            Path graphs = Files.createDirectory(fixture.resolve("graphs"));
            Path graphConfig = graphs.resolve("hugegraph.properties");
            Files.writeString(graphConfig, "gremlin.graph=org.apache.hugegraph.HugeFactory\n" +
                                           "backend=rocksdb\nserializer=binary\nstore=hugegraph\n" +
                                           "rocksdb.data_path=" + fixture.resolve("data") + "\n" +
                                           "rocksdb.wal_path=" + fixture.resolve("data") + "\n");
            Files.writeString(fixture.resolve("java.security"), "networkaddress.cache.ttl=60\n");
            // Seed in another JVM so neither schema creation nor a REST request
            // can initialize ConditionQuery in the server JVM under test.
            Path seedOutput = fixture.resolve("seed.log");
            Process seed = startJvm(sourceRoot, seedOutput, "seed", graphConfig.toString(),
                                    Boolean.toString(authenticated));
            try {
                Assert.assertTrue("Seed JVM timed out", seed.waitFor(60, TimeUnit.SECONDS));
                Assert.assertEquals(Files.readString(seedOutput), 0, seed.exitValue());
            } finally {
                stop(seed);
            }

            Path staticDir = sourceRoot.resolve("hugegraph-server/hugegraph-dist/src/assembly/static");
            Path gremlinConfig = fixture.resolve("gremlin-server.yaml");
            String yaml = Files.readString(staticDir.resolve("conf/gremlin-server.yaml"))
                               .replace("scripts/empty-sample.groovy",
                                        staticDir.resolve("scripts/empty-sample.groovy").toString());
            Path restConfig = fixture.resolve("rest-server.properties");
            String auth = "";
            if (authenticated) {
                Files.writeString(graphConfig, Files.readString(graphConfig).replace(
                        "org.apache.hugegraph.HugeFactory", "org.apache.hugegraph.auth.HugeFactoryAuthProxy"));
                auth = "auth.authenticator=org.apache.hugegraph.auth.StandardAuthenticator\n";
                yaml += "\nauthentication:\n" +
                        "  authenticator: org.apache.hugegraph.auth.StandardAuthenticator\n" +
                        "  authenticationHandler: org.apache.hugegraph.auth.WsAndHttpBasicAuthHandler\n" +
                        "  config: {tokens: '" + restConfig + "'}\n";
            }
            Files.writeString(gremlinConfig, yaml + "\nhost: 127.0.0.1\nport: " + gremlinPort + "\n");
            Files.writeString(restConfig, auth + "restserver.url=http://127.0.0.1:" + restPort + "\n" +
                                          "gremlinserver.url=http://" + gremlinHost + ":" + gremlinPort + "\n" +
                                          "graphs=" + graphs + "\n" +
                                          "memory_monitor.threshold=1.0\n");
            server = startJvm(sourceRoot, output, legacy ? "legacy" : "default",
                              gremlinConfig.toString(), restConfig.toString());
            HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                                          .connectTimeout(Duration.ofSeconds(3)).build();
            String restUrl = "http://127.0.0.1:" + restPort;
            waitForServer(client, restUrl, server, output);

            // /versions is a readiness probe, not a graph query. The first graph
            // request reaches real Gremlin workers after the production constructor.
            ObjectMapper mapper = new ObjectMapper();
            String gremlinUrl = "http://127.0.0.1:" + gremlinPort + "/gremlin";
            if (authenticated) {
                assertAuthenticatedQuery(client, gremlinUrl);
                assertAuthenticatedQuery(client, restUrl + "/gremlin");
                assertAuthenticatedJobs(client, restUrl + "/graphspaces/DEFAULT/graphs/hugegraph");
                String add = "g.addV('cold_start').property(T.id, 'bob').property('name', 'bob').iterate()";
                if (startup == Startup.AUTHENTICATED) {
                    commitInSession(gremlinPort, add);
                } else {
                    Response write = gremlin(client, restUrl + "/gremlin", add, "admin");
                    Assert.assertEquals(write.body(), 200, write.status());
                }
                // A separate request must see the committed vertex.
                Response read = gremlin(client, restUrl + "/gremlin", "g.V('bob').values('name')", "admin");
                Assert.assertEquals(read.body(), 200, read.status());
                Assert.assertEquals(read.body(), "bob", mapper.readTree(read.body())
                        .path("result").path("data").path(0).asText());
                return;
            }
            Response response = gremlin(client, gremlinUrl, "g.V().hasLabel('cold_start').count()");
            Assert.assertEquals(response.body() + "\n" + Files.readString(output), 200, response.status());
            JsonNode result = mapper.readTree(response.body());
            Assert.assertEquals(response.body(), 200, result.path("status").path("code").asInt());
            Assert.assertEquals(response.body(), 1, result.path("result").path("data").get(0).asInt());

            assertPropertyMap(client, gremlinUrl, null);
            response = send(client, HttpRequest.newBuilder(URI.create(restUrl +
                    "/graphspaces/DEFAULT/graphs/hugegraph/graph/vertices?label=cold_start"))
                    .timeout(Duration.ofSeconds(10)).GET().build());
            Assert.assertEquals(response.body(), 200, response.status());
            JsonNode vertices = mapper.readTree(response.body()).path("vertices");
            Assert.assertEquals(response.body(), 1, vertices.size());
            Assert.assertEquals(response.body(), "cold_start", vertices.get(0).path("label").asText());

            assertDenied(client, gremlinUrl, "System.getProperty('java.version')",
                         legacy ? "java.version" : "SCRIPT_COMPILE_DENIED");
            assertDenied(client, gremlinUrl, "System.setSecurityManager(null)",
                         legacy ? "denied permission" : "SCRIPT_COMPILE_DENIED");
        } finally {
            stop(server);
            FileUtils.deleteDirectory(fixture.toFile());
        }
    }

    public static void main(String[] args) throws Exception {
        if ("early".equals(args[0])) {
            assertEarlyInitialization(args[1]);
        } else if ("seed".equals(args[0])) {
            HugeGraphServer.register();
            HugeGraph graph = HugeFactory.open(args[1]);
            try {
                graph.initBackend();
                graph.schema().propertyKey("name").asText().create();
                graph.schema().vertexLabel("cold_start").properties("name").useCustomizeStringId().create();
                graph.schema().edgeLabel("knows").link("cold_start", "cold_start").properties("name").create();
                Vertex alice = graph.addVertex(T.id, "cold_start", T.label, "cold_start", "name", "alice");
                alice.addEdge("knows", alice, "name", "self");
                graph.tx().commit();
                if (Boolean.parseBoolean(args[2])) {
                    for (String name : List.of("admin", "unprivileged")) {
                        HugeUser user = new HugeUser(name);
                        user.password(StringEncoding.hashPassword("cold-query-fixture"));
                        user.creator("system");
                        graph.authManager().createUser(user);
                    }
                }
            } finally {
                graph.close();
                HugeFactory.shutdown(30L);
            }
        } else {
            HugeGraphServer.register();
            boolean legacy = "legacy".equals(args[0]);
            Assert.assertEquals(!legacy, ScriptPolicyRuntime.enabled());
            if (legacy) {
                System.setSecurityManager(new HugeSecurityManager());
            }
            SecurityManager expected = System.getSecurityManager();
            HugeGraphServer server = new HugeGraphServer(args[1], args[2]);
            Assert.assertSame(expected, System.getSecurityManager());
            HugeFactory.removeShutdownHook();
            Runtime.getRuntime().addShutdownHook(new Thread(server::stop));
            // REST starts before Gremlin inside the constructor. Publish readiness
            // only after the constructor returns and restores the sandbox.
            Files.writeString(Path.of(args[2]).getParent().resolve("ready"), "ready");
            new CountDownLatch(1).await();
        }
    }

    private static void assertEarlyInitialization(String missingConfig) throws Exception {
        GremlinGroovyScriptEngine engine = new GremlinGroovyScriptEngine();
        SecurityManager previous = System.getSecurityManager();
        String threadName = Thread.currentThread().getName();
        try {
            engine.eval("1 + 1");
            Log.logger(ColdGremlinQueryTest.class).warn("Initialize logging for {}", "cold constructor fixture");
            HugeSecurityManager security = new HugeSecurityManager();
            System.setSecurityManager(security);
            HugeException error = Assert.assertThrows(HugeException.class,
                    () -> new HugeGraphServer(missingConfig, missingConfig));
            Assert.assertEquals("Failed to load yaml config file '" + missingConfig + "'", error.getMessage());
            Assert.assertSame(security, System.getSecurityManager());

            // Stop before graph preparation can incidentally initialize query
            // classes. Only the production constructor can warm them here.
            Thread.currentThread().setName("gremlin-server-exec-cold-constructor");
            Assert.assertEquals(Boolean.TRUE,
                                engine.eval("org.apache.hugegraph.dist.ColdGremlinQueryTest.constructQuery()"));
            Assert.assertNotNull(new ConditionQuery(HugeType.VERTEX));
        } finally {
            Thread.currentThread().setName(threadName);
            System.setSecurityManager(previous);
            engine.reset();
        }
        System.out.println("early-initialization-ok");
    }

    public static boolean constructQuery() {
        return new ConditionQuery(HugeType.VERTEX).resultType() == HugeType.VERTEX;
    }

    private static Process startJvm(Path sourceRoot, Path output, String... args) throws IOException {
        Path staticDir = sourceRoot.resolve("hugegraph-server/hugegraph-dist/src/assembly/static");
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-Xms128m");
        command.add("-Xmx512m");
        if ("early".equals(args[0]) || "legacy".equals(args[0])) {
            command.add("-Dhugegraph.script.security.mode=legacy");
            command.add("-Djava.security.manager=allow");
        }
        command.add("-Djava.security.properties=" + output.getParent().resolve("java.security"));
        command.add("@" + staticDir.resolve("bin/jvm-module.options"));
        command.add("-cp");
        command.add(System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")));
        command.add(ColdGremlinQueryTest.class.getName());
        command.addAll(List.of(args));
        return new ProcessBuilder(command).directory(sourceRoot.toFile())
                   .redirectErrorStream(true).redirectOutput(output.toFile()).start();
    }

    private static void waitForServer(HttpClient client, String url, Process server, Path output) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (System.nanoTime() < deadline) {
            Assert.assertTrue(Files.readString(output), server.isAlive());
            try {
                HttpResponse<Void> response = client.send(HttpRequest.newBuilder(URI.create(url + "/versions"))
                        .timeout(Duration.ofSeconds(3)).GET().build(), HttpResponse.BodyHandlers.discarding());
                if (response.statusCode() == 200 && Files.exists(output.getParent().resolve("ready"))) {
                    return;
                }
            } catch (IOException ignored) {
                // The listener is not ready yet.
            }
            Thread.sleep(100L);
        }
        Assert.fail("Server startup timed out\n" + Files.readString(output));
    }

    private static Response gremlin(HttpClient client, String url, String script) throws Exception {
        return gremlin(client, url, script, null);
    }

    private static void assertPropertyMap(HttpClient client, String url, String user) throws Exception {
        Response response = gremlin(client, url, "g.V().propertyMap()", user);
        Assert.assertEquals(response.body(), 200, response.status());
        JsonNode data = new ObjectMapper().readTree(response.body()).path("result").path("data");
        Assert.assertEquals(response.body(), 1, data.size());
        JsonNode properties = data.path(0).path("name");
        Assert.assertTrue(response.body(), properties.isArray());
        Assert.assertEquals(response.body(), "alice", properties.path(0).path("value").asText());

        Response name = gremlin(client, url, "g.V().propertyMap('name').next()['name'][0].value()", user);
        Assert.assertEquals(name.body(), 200, name.status());
        Assert.assertEquals(name.body(), "alice", new ObjectMapper().readTree(name.body())
                .path("result").path("data").path(0).asText());

        Response edge = gremlin(client, url, "g.E().propertyMap('name')", user);
        Assert.assertEquals(edge.body(), 200, edge.status());
        JsonNode edges = new ObjectMapper().readTree(edge.body()).path("result").path("data");
        Assert.assertEquals(edge.body(), 1, edges.size());
        Assert.assertEquals(edge.body(), "self", edges.path(0).path("name").path("value").asText());
    }

    private static void commitInSession(int port, String script) throws Exception {
        Cluster cluster = Cluster.build("127.0.0.1").port(port).credentials("admin", "cold-query-fixture").create();
        try {
            Client session = cluster.connect("cold-start");
            try {
                RequestOptions aliases = RequestOptions.build().addAlias("g", "__g_DEFAULT-hugegraph").create();
                session.submit(script, aliases).all().get(10, TimeUnit.SECONDS);
                session.submit("g.tx().commit()", aliases).all().get(10, TimeUnit.SECONDS);
            } finally {
                session.close();
            }
        } finally {
            cluster.close();
        }
    }

    private static void assertAuthenticatedJobs(HttpClient client, String graph) throws Exception {
        String jobs = graph + "/jobs/gremlin";
        Response denied = postGremlin(client, jobs, "{\"gremlin\":\"1+1\"}", "unprivileged");
        Assert.assertEquals(denied.body(), 403, denied.status());

        ObjectMapper mapper = new ObjectMapper();
        // The graph in the REST path supplies the job's traversal source.
        String body = mapper.createObjectNode().put("gremlin", "g.V().hasLabel('cold_start').count()").toString();
        Response job = postGremlin(client, jobs, body, "admin");
        Assert.assertEquals(job.body(), 201, job.status());
        String id = mapper.readTree(job.body()).required("task_id").asText();
        HttpRequest poll = request(graph + "/tasks/" + id, "admin").timeout(Duration.ofSeconds(5)).GET().build();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            Response response = send(client, poll);
            Assert.assertEquals(response.body(), 200, response.status());
            JsonNode task = mapper.readTree(response.body());
            String status = task.required("task_status").asText();
            if ("success".equals(status)) {
                Assert.assertEquals(response.body(), mapper.readTree("[1]"),
                                    mapper.readTree(task.required("task_result").asText()));
                return;
            }
            if ("failed".equals(status) || "cancelled".equals(status) || System.nanoTime() >= deadline) {
                Assert.fail("Expected Gremlin job success, last task: " + response.body());
            }
            Thread.sleep(100);
        }
    }

    private static void assertAuthenticatedQuery(HttpClient client, String url) throws Exception {
        String query = "g.V().hasLabel('cold_start').count()";
        Response result = gremlin(client, url, query, "admin");
        Assert.assertEquals(result.body(), 200, result.status());
        Assert.assertEquals(result.body(), 1, new ObjectMapper().readTree(result.body())
                .path("result").path("data").get(0).asInt());
        assertPropertyMap(client, url, "admin");
        Response deniedMap = gremlin(client, url, "g.V().propertyMap()", "unprivileged");
        Assert.assertEquals(deniedMap.body(), 403, deniedMap.status());
        Response denied = gremlin(client, url, query, "unprivileged");
        Assert.assertEquals(denied.body(), 403, denied.status());
        Assert.assertTrue(denied.body(), denied.body().contains("Permission denied"));
        Response scalar = gremlin(client, url, "1+1", "unprivileged");
        Assert.assertEquals(scalar.body(), 403, scalar.status());
        Assert.assertEquals(200, gremlin(client, url, "1+1", "admin").status());
        Response blocked = gremlin(client, url, "Thread.sleep(1)", "admin");
        Assert.assertNotEquals(blocked.body(), 200, blocked.status());
        Assert.assertTrue(blocked.body(), blocked.body().contains("SCRIPT_COMPILE_DENIED"));
        Assert.assertEquals(200, gremlin(client, url, query, "admin").status());
    }

    private static Response gremlin(HttpClient client, String url, String script, String user)
            throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        String body = mapper.createObjectNode().put("gremlin", script).put("language", "gremlin-groovy")
                            .set("aliases", mapper.createObjectNode().put("g", "__g_DEFAULT-hugegraph")).toString();
        return postGremlin(client, url, body, user);
    }

    private static Response postGremlin(HttpClient client, String url, String body, String user)
            throws Exception {
        return send(client, request(url, user).timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build());
    }

    private static HttpRequest.Builder request(String url, String user) {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url));
        if (user != null) {
            String credentials = user + ":cold-query-fixture";
            request.header("Authorization", "Basic " + Base64.getEncoder()
                    .encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
        }
        return request;
    }

    private static Response send(HttpClient client, HttpRequest request) throws Exception {
        HttpResponse<byte[]> response = client.send(request, HttpResponse.BodyHandlers.ofByteArray());
        byte[] body = response.body();
        if ("gzip".equalsIgnoreCase(response.headers().firstValue("Content-Encoding").orElse(""))) {
            try (GZIPInputStream gzip = new GZIPInputStream(new ByteArrayInputStream(body))) {
                body = gzip.readAllBytes();
            }
        }
        return new Response(response.statusCode(), new String(body, StandardCharsets.UTF_8));
    }

    private static void assertDenied(HttpClient client, String url, String script, String message) throws Exception {
        Response response = gremlin(client, url, script);
        Assert.assertNotEquals(response.body(), 200, response.status());
        Assert.assertTrue(response.body(), response.body().contains(message));
    }

    private static void stop(Process process) throws InterruptedException {
        if (process != null && process.isAlive()) {
            process.destroy();
            if (!process.waitFor(45, TimeUnit.SECONDS)) {
                process.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
            }
        }
    }

    private record Response(int status, String body) {
    }
}
