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

package org.apache.hugegraph.api.traversers;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.hugegraph.api.BaseApiTest;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import jakarta.ws.rs.core.Response;

public class RaysApiTest extends BaseApiTest {

    static final String PATH = TRAVERSERS_API + "/rays";

    static final String EDGE_PATH = URL_PREFIX + "/graph/edges";
    static final String[] DIRECTIONS = {"OUT", "IN", "BOTH"};

    @Before
    public void prepareSchema() {
        BaseApiTest.initPropertyKey();
        BaseApiTest.initVertexLabel();
        BaseApiTest.initEdgeLabel();
        BaseApiTest.initVertex();
        BaseApiTest.initEdge();
    }

    @Test
    public void testGet() {
        Map<String, String> name2Ids = listAllVertexName2Ids();
        String markoId = name2Ids.get("marko");
        String vadasId = name2Ids.get("vadas");
        Response r = client().get(PATH, ImmutableMap.of("source", id2Json(markoId),
                                                        "max_depth", 10));
        String content = assertResponseStatus(200, r);
        List<Map<String, List<String>>> rays = assertJsonContains(content, "rays");
        Assert.assertNotNull(rays);
        Assert.assertEquals(2, rays.size());
        Object[] valuesArray = rays.get(0).values().toArray();
        Assert.assertNotEquals(0, valuesArray.length);
        @SuppressWarnings("unchecked")
        List<String> values = (List<String>) valuesArray[0];
        Assert.assertTrue(values.contains(vadasId));
    }

    @Test
    public void testGetWithSourceSelfLoop() {
        Map<String, String> name2Ids = listAllVertexName2Ids();
        String markoId = name2Ids.get("marko");
        Map<String, Set<Object>> expected = new HashMap<>();
        for (String direction : DIRECTIONS) {
            Set<Object> rays = this.rays(markoId, direction);
            /*
             * A self-loop never extends a path, so the other rays stay the
             * same. Only the ray [marko] of a source without edges goes
             * away, as for a self-loop on the last vertex of any path.
             */
            rays.remove(ImmutableMap.of("objects", ImmutableList.of(markoId)));
            expected.put(direction, rays);
        }

        this.createSelfLoop(markoId);
        for (String direction : DIRECTIONS) {
            Assert.assertEquals(expected.get(direction),
                                this.rays(markoId, direction));
        }
    }

    private Set<Object> rays(String sourceId, String direction) {
        Response r = client().get(PATH, ImmutableMap.of("source",
                                                        id2Json(sourceId),
                                                        "direction", direction,
                                                        "max_depth", 10));
        String content = assertResponseStatus(200, r);
        List<Map<String, List<String>>> rays = assertJsonContains(content,
                                                                  "rays");
        return new HashSet<>(rays);
    }

    private void createSelfLoop(String vertexId) {
        String edge = String.format("{" +
                                    "\"label\": \"knows\"," +
                                    "\"outV\": \"%s\"," +
                                    "\"inV\": \"%s\"," +
                                    "\"outVLabel\": \"person\"," +
                                    "\"inVLabel\": \"person\"," +
                                    "\"properties\": {" +
                                    " \"date\": \"2021-01-02\"," +
                                    " \"weight\": 0.6}}",
                                    vertexId, vertexId);
        Response r = client().post(EDGE_PATH, edge);
        assertResponseStatus(201, r);
    }
}
