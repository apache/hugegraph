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

package org.apache.hugegraph.core;

import java.util.Map;
import java.util.concurrent.TimeoutException;

import org.apache.hugegraph.backend.store.BackendEntryIterator;
import org.apache.hugegraph.job.AlgorithmJob;
import org.apache.hugegraph.job.JobBuilder;
import org.apache.hugegraph.schema.SchemaManager;
import org.apache.hugegraph.task.HugeTask;
import org.apache.hugegraph.task.TaskScheduler;
import org.apache.hugegraph.task.TaskStatus;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.util.JsonUtil;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.junit.Before;
import org.junit.Test;

public class TriangleCountCoreTest extends BaseCoreTest {

    // The edges of a vertex are read in batches of at most this size
    private static final int BATCH = (int) BackendEntryIterator.INLINE_BATCH_SIZE;
    private static final int NO_LIMIT = -1;

    @Before
    public void initSchema() {
        SchemaManager schema = graph().schema();
        schema.vertexLabel("node").useCustomizeStringId().create();
        schema.edgeLabel("link").sourceLabel("node").targetLabel("node").create();
    }

    @Test
    public void testVertexWithOneBatchOfEdges() throws TimeoutException {
        this.testTriangleOfFirstAndLastNeighbor(BATCH);
    }

    @Test
    public void testVertexWithTwoBatchesOfEdges() throws TimeoutException {
        this.testTriangleOfFirstAndLastNeighbor(BATCH + 1);
    }

    @Test
    public void testClusterCoefficientWithTwoBatchesOfEdges() throws TimeoutException {
        int neighbors = BATCH + 1;
        double pairs = neighbors * (neighbors - 1) / 2D;
        for (String direction : new String[]{"OUT", "IN"}) {
            this.initHub(direction, neighbors, 0, neighbors - 1);

            String suffix = direction.toLowerCase();
            Assert.assertEquals(Map.of("edges_" + suffix, neighbors + 1,
                                       "vertices_" + suffix, 2,
                                       "cluster_coefficient", 1D / pairs),
                                this.runAlgorithm("cluster_coefficient", direction, NO_LIMIT));
        }
    }

    @Test
    public void testDegreeLimitsAllBatchesTogether() throws TimeoutException {
        for (String direction : new String[]{"OUT", "IN"}) {
            // The only triangle needs the last two neighbors, both in the second batch
            this.initHub(direction, BATCH + 2, BATCH, BATCH + 1);

            this.assertTriangles(0, direction, BATCH);
            this.assertTriangles(0, direction, BATCH + 1);
            this.assertTriangles(1, direction, BATCH + 2);
        }
    }

    private void testTriangleOfFirstAndLastNeighbor(int neighbors) throws TimeoutException {
        for (String direction : new String[]{"OUT", "IN"}) {
            this.initHub(direction, neighbors, 0, neighbors - 1);

            String suffix = direction.toLowerCase();
            Assert.assertEquals(Map.of("edges_" + suffix, neighbors + 1,
                                       "vertices_" + suffix, 2,
                                       "triangles", 1),
                                this.runAlgorithm("triangle_count", direction, NO_LIMIT));
        }
    }

    /**
     * Connect a hub with its neighbors, and two of the neighbors with each other
     */
    private void initHub(String direction, int neighbors, int from, int to) {
        this.clearData();

        Vertex hub = graph().addVertex(T.label, "node", T.id, "hub");
        Vertex[] nodes = new Vertex[neighbors];
        for (int i = 0; i < neighbors; i++) {
            nodes[i] = graph().addVertex(T.label, "node", T.id, String.format("n%04d", i));
            if (direction.equals("OUT")) {
                hub.addEdge("link", nodes[i]);
            } else {
                nodes[i].addEdge("link", hub);
            }
        }
        nodes[from].addEdge("link", nodes[to]);
        graph().tx().commit();
    }

    private void assertTriangles(int expected, String direction, int degree)
                                 throws TimeoutException {
        Map<?, ?> result = this.runAlgorithm("triangle_count", direction, degree);
        Assert.assertEquals(expected, result.get("triangles"));
    }

    private Map<?, ?> runAlgorithm(String name, String direction, int degree)
                                   throws TimeoutException {
        Map<String, Object> params = Map.of("direction", direction, "degree", degree);
        String input = JsonUtil.toJson(Map.of("algorithm", name, "parameters", params));
        TaskScheduler scheduler = graph().taskScheduler();
        HugeTask<Object> task = JobBuilder.of(graph())
                                          .name(name)
                                          .input(input)
                                          .job(new AlgorithmJob())
                                          .schedule();
        scheduler.waitUntilTaskCompleted(task.id(), 30);
        task = scheduler.task(task.id());
        Assert.assertEquals(task.result(), TaskStatus.SUCCESS, task.status());
        Map<?, ?> result = JsonUtil.fromJson(task.result(), Map.class);
        scheduler.delete(task.id(), true);
        return result;
    }
}
