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

import org.apache.hugegraph.api.BaseApiTest;
import org.apache.hugegraph.testutil.Assert;
import org.junit.Before;
import org.junit.Test;

import jakarta.ws.rs.core.Response;

public class CountApiTest extends BaseApiTest {

    public static String path = TRAVERSERS_API + "/count";

    @Before
    public void prepareSchema() {
        BaseApiTest.initPropertyKey();
        BaseApiTest.initVertexLabel();
        BaseApiTest.initEdgeLabel();
        BaseApiTest.initVertex();
        BaseApiTest.initEdge();
    }

    @Test
    public void testCount() {
        String markoId = listAllVertexName2Ids().get("marko");
        String reqBody = String.format("{ " +
                                       "\"source\": \"%s\", " +
                                       "\"steps\": [{ " +
                                       " \"labels\": []," +
                                       " \"degree\": 100," +
                                       " \"skip_degree\": 100},{ " +
                                       " \"labels\": []," +
                                       " \"degree\": 100," +
                                       " \"skip_degree\": 100},{ " +
                                       " \"labels\": []," +
                                       " \"degree\": 100," +
                                       " \"skip_degree\": 100}]}", markoId);
        Response r = client().post(path, reqBody);
        String content = assertResponseStatus(200, r);
        Integer count = assertJsonContains(content, "count");
        Assert.assertEquals(3, count);
    }

    @Test
    public void testCountRejectsMissingOrEmptySteps() {
        String source = listAllVertexName2Ids().get("marko");
        for (String steps : new String[]{"", ", \"steps\": null",
                                         ", \"steps\": []"}) {
            String request = String.format("{\"source\": \"%s\"%s}", source, steps);
            String error = assertResponseStatus(400, client().post(path, request));
            Assert.assertEquals("The steps of request can't be null or empty",
                                assertJsonContains(error, "message"));
        }
    }

    @Test
    public void testCountRejectsInvalidDedupSize() {
        String source = listAllVertexName2Ids().get("marko");
        String request = String.format("{\"source\": \"%s\", \"steps\": [{}], " +
                                       "\"dedup_size\": -2}", source);
        String error = assertResponseStatus(400, client().post(path, request));
        Assert.assertEquals("The dedup size of request must >= 0 or == -1, but got: '-2'",
                            assertJsonContains(error, "message"));
    }
}
