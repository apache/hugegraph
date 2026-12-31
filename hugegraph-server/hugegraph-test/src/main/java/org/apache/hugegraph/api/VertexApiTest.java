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

package org.apache.hugegraph.api;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import jakarta.ws.rs.core.Response;

public class VertexApiTest extends BaseApiTest {

    private static final String PATH = "/graphspaces/DEFAULT/graphs/hugegraph/graph/vertices/";

    @Before
    public void prepareSchema() {
        initPropertyKey();
        initVertexLabel();
    }

    @Test
    public void testCreate() {
        String vertex = "{" +
                        "\"label\":\"person\"," +
                        "\"properties\":{" +
                        "\"name\":\"James\"," +
                        "\"city\":\"Beijing\"," +
                        "\"age\":19}" +
                        "}";
        Response r = client().post(PATH, vertex);
        assertResponseStatus(201, r);
    }

    @Test
    public void testGet() throws IOException {
        String vertex = "{" +
                        "\"label\":\"person\"," +
                        "\"properties\":{" +
                        "\"name\":\"James\"," +
                        "\"city\":\"Beijing\"," +
                        "\"age\":19}" +
                        "}";
        Response r = client().post(PATH, vertex);
        String content = assertResponseStatus(201, r);

        String id = parseId(content);
        id = String.format("\"%s\"", id);
        r = client().get(PATH, id);
        assertResponseStatus(200, r);
    }

    @Test
    public void testList() {
        String vertex = "{" +
                        "\"label\":\"person\"," +
                        "\"properties\":{" +
                        "\"name\":\"James\"," +
                        "\"city\":\"Beijing\"," +
                        "\"age\":19}" +
                        "}";
        Response r = client().post(PATH, vertex);
        assertResponseStatus(201, r);

        r = client().get(PATH);
        assertResponseStatus(200, r);
    }

    @Test
    public void testDelete() throws IOException {
        String vertex = "{" +
                        "\"label\":\"person\"," +
                        "\"properties\":{" +
                        "\"name\":\"James\"," +
                        "\"city\":\"Beijing\"," +
                        "\"age\":19}" +
                        "}";
        Response r = client().post(PATH, vertex);
        String content = assertResponseStatus(201, r);

        String id = parseId(content);
        id = String.format("\"%s\"", id);
        r = client().delete(PATH, id);
        assertResponseStatus(204, r);
    }

    @Test
    public void testConcurrentBatchSum() throws Exception {
        String vertex = """
                {"label":"person","properties":{"name":"%s","city":"Beijing","age":%d}}
                """;
        String first = parseId(assertResponseStatus(201, client().post(PATH, vertex.formatted("A", 0))));
        String second = parseId(assertResponseStatus(201, client().post(PATH, vertex.formatted("B", 0))));
        // Both clients increment A twice and B once, in opposite order.
        String batch = """
                {"vertices":[%s,%s,%s],"update_strategies":{"age":"SUM"}}
                """;
        String a = vertex.formatted("A", 1);
        String b = vertex.formatted("B", 1);
        int rounds = 10;
        CyclicBarrier start = new CyclicBarrier(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> left = pool.submit(() -> {
                addBatch(batch.formatted(a, a, b), start, rounds);
                return null;
            });
            Future<?> right = pool.submit(() -> {
                addBatch(batch.formatted(b, a, a), start, rounds);
                return null;
            });
            left.get(60, TimeUnit.SECONDS);
            right.get(60, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        for (String id : new String[]{first, second}) {
            String body = assertResponseStatus(200, client().get(PATH, "\"" + id + "\""));
            Map<?, ?> properties = assertJsonContains(body, "properties");
            int expected = id.equals(first) ? 4 * rounds : 2 * rounds;
            Assert.assertEquals(expected, properties.get("age"));
        }
    }

    private static void addBatch(String batch, CyclicBarrier start, int rounds) throws Exception {
        RestClient writer = newClient();
        try {
            for (int i = 0; i < rounds; i++) {
                start.await(10, TimeUnit.SECONDS);
                assertResponseStatus(200, writer.put(PATH, "batch", batch, Map.of()));
            }
        } finally {
            writer.close();
        }
    }
}
