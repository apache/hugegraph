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

import java.util.List;
import java.util.Map;

import org.apache.hugegraph.util.JsonUtil;
import org.apache.tinkerpop.shaded.jackson.core.type.TypeReference;
import org.junit.Assert;

import org.junit.Before;
import org.junit.Test;

import com.google.common.collect.ImmutableMap;

import jakarta.ws.rs.core.Response;

public class EdgeLabelApiTest extends BaseApiTest {

    private static final String PATH =
            "/graphspaces/DEFAULT/graphs/hugegraph/schema/edgelabels/";

    @Before
    public void prepareSchema() {
        BaseApiTest.initPropertyKey();
        BaseApiTest.initVertexLabel();
    }

    @Test
    public void testCreate() {
        String edgeLabel = "{" +
                           "\"name\": \"created\"," +
                           "\"source_label\": \"person\"," +
                           "\"target_label\": \"software\"," +
                           "\"frequency\": \"SINGLE\"," +
                           "\"properties\":[\"date\", \"city\"]," +
                           "\"nullable_keys\":[\"city\"]," +
                           "\"sort_keys\":[]" +
                           "}";
        Response r = client().post(PATH, edgeLabel);
        assertResponseStatus(201, r);
    }

    @Test
    public void testGeneralEdgeLabelRoundTrip() {
        String definition = JsonUtil.toJson(Map.of("name", "general", "edgelabel_type", "GENERAL",
                                                  "links", List.of(Map.of("person", "software"))));
        assertResponseStatus(201, client().post(PATH, definition));
        try (Response read = client().get(PATH, "general")) {
            Map<String, Object> schema = JsonUtil.fromJson(assertResponseStatus(200, read),
                    new TypeReference<Map<String, Object>>() {});
            Assert.assertEquals("GENERAL", schema.get("edgelabel_type"));
            schema.remove("id");
            schema.put("name", "general_restored");
            assertResponseStatus(201, client().post(PATH, JsonUtil.toJson(schema)));
        }
        String mismatched = JsonUtil.toJson(Map.of("name", "general", "edgelabel_type", "PARENT",
                                                   "user_data", Map.of("owner", "test")));
        assertResponseStatus(400, client().put(PATH, "general", mismatched, Map.of("action", "append")));
    }

    @Test
    public void testPartialUpdatesPreserveStoredEdgeLabelType() {
        String name = "general_partial";
        String definition = JsonUtil.toJson(Map.of("name", name, "edgelabel_type", "GENERAL",
                                                   "links", List.of(Map.of("person", "software"))));
        assertResponseStatus(201, client().post(PATH, definition));

        // Hubble builds a partial label with the Java client's default type.
        String append = JsonUtil.toJson(Map.of("name", name, "edgelabel_type", "NORMAL",
                                               "properties", List.of("city"), "nullable_keys", List.of("city"),
                                               "user_data", Map.of("owner", "test")));
        assertResponseStatus(200, client().put(PATH, name, append, Map.of("action", "append")));
        String eliminate = JsonUtil.toJson(Map.of("name", name, "edgelabel_type", "NORMAL",
                                                  "user_data", Map.of("owner", "test")));
        assertResponseStatus(200, client().put(PATH, name, eliminate, Map.of("action", "eliminate")));
        try (Response read = client().get(PATH, name)) {
            Map<String, Object> schema = JsonUtil.fromJson(assertResponseStatus(200, read),
                    new TypeReference<Map<String, Object>>() {});
            Assert.assertEquals("GENERAL", schema.get("edgelabel_type"));
            Assert.assertEquals(List.of("city"), schema.get("properties"));
            Assert.assertEquals(List.of("city"), schema.get("nullable_keys"));
            Assert.assertFalse(((Map<?, ?>) schema.get("user_data")).containsKey("owner"));
        }
    }

    @Test
    public void testAppend() {
        String edgeLabel = "{" +
                           "\"name\": \"created\"," +
                           "\"source_label\": \"person\"," +
                           "\"target_label\": \"software\"," +
                           "\"frequency\": \"SINGLE\"," +
                           "\"properties\":[\"date\", \"city\"]," +
                           "\"nullable_keys\":[\"city\"]," +
                           "\"sort_keys\":[]" +
                           "}";
        Response r = client().post(PATH, edgeLabel);
        assertResponseStatus(201, r);

        edgeLabel = "{" +
                    "\"name\": \"created\"," +
                    "\"source_label\": null," +
                    "\"target_label\": null," +
                    "\"frequency\": \"DEFAULT\"," +
                    "\"properties\":[\"lang\"]," +
                    "\"nullable_keys\":[\"lang\"]," +
                    "\"sort_keys\":[]" +
                    "}";
        Map<String, Object> params = ImmutableMap.of("action", "append");
        r = client().put(PATH, "created", edgeLabel, params);
        assertResponseStatus(200, r);
    }

    @Test
    public void testGet() {
        String edgeLabel = "{" +
                           "\"name\": \"created\"," +
                           "\"source_label\": \"person\"," +
                           "\"target_label\": \"software\"," +
                           "\"frequency\": \"SINGLE\"," +
                           "\"properties\":[\"date\", \"city\"]," +
                           "\"nullable_keys\":[\"city\"]," +
                           "\"sort_keys\":[]" +
                           "}";
        Response r = client().post(PATH, edgeLabel);
        assertResponseStatus(201, r);

        String name = "created";
        r = client().get(PATH, name);
        assertResponseStatus(200, r);
    }

    @Test
    public void testList() {
        String edgeLabel = "{" +
                           "\"name\": \"created\"," +
                           "\"source_label\": \"person\"," +
                           "\"target_label\": \"software\"," +
                           "\"frequency\": \"SINGLE\"," +
                           "\"properties\":[\"date\", \"city\"]," +
                           "\"nullable_keys\":[\"city\"]," +
                           "\"sort_keys\":[]" +
                           "}";
        Response r = client().post(PATH, edgeLabel);
        assertResponseStatus(201, r);

        r = client().get(PATH);
        assertResponseStatus(200, r);
    }

    @Test
    public void testDelete() {
        String edgeLabel = "{" +
                           "\"name\": \"created\"," +
                           "\"source_label\": \"person\"," +
                           "\"target_label\": \"software\"," +
                           "\"frequency\": \"SINGLE\"," +
                           "\"properties\":[\"date\", \"city\"]," +
                           "\"nullable_keys\":[\"city\"]," +
                           "\"sort_keys\":[]" +
                           "}";
        Response r = client().post(PATH, edgeLabel);
        assertResponseStatus(201, r);

        String name = "created";
        r = client().delete(PATH, name);
        String content = assertResponseStatus(202, r);
        int task = assertJsonContains(content, "task_id");
        waitTaskSuccess(task);
    }
}
