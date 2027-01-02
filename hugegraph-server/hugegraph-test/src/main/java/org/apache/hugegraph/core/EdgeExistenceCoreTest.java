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

import java.util.Iterator;

import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.schema.SchemaManager;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.traversal.algorithm.EdgeExistenceTraverser;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.util.CloseableIterator;
import org.junit.Before;
import org.junit.Test;

public class EdgeExistenceCoreTest extends BaseCoreTest {

    private static final long NO_LIMIT = -1L;

    @Before
    public void initGraph() {
        SchemaManager schema = graph().schema();
        schema.vertexLabel("node").useCustomizeStringId().create();
        for (String label : new String[]{"link1", "link2", "link3"}) {
            schema.edgeLabel(label).sourceLabel("node").targetLabel("node")
                  .create();
        }

        // Each target from T0 to T9 has the three edges link1, link2 and link3
        Vertex source = graph().addVertex(T.label, "node", T.id, "S");
        for (int i = 0; i < 10; i++) {
            Vertex target = graph().addVertex(T.label, "node", T.id, "T" + i);
            source.addEdge("link1", target);
            source.addEdge("link2", target);
            source.addEdge("link3", target);
        }
        graph().addVertex(T.label, "node", T.id, "other");
        graph().tx().commit();
    }

    @Test
    public void testLimitLessThanEdgesOfSource() {
        // The limit is for the edges to return, not for the edges to check
        for (int i = 0; i < 10; i++) {
            Assert.assertEquals(1, this.count("T" + i, 1L));
            Assert.assertEquals(2, this.count("T" + i, 2L));
            Assert.assertEquals(3, this.count("T" + i, 3L));
            Assert.assertEquals(3, this.count("T" + i, 4L));
        }
    }

    @Test
    public void testNoLimitAndZeroLimit() {
        Assert.assertEquals(3, this.count("T9", NO_LIMIT));
        Assert.assertEquals(0, this.count("T9", 0L));
    }

    @Test
    public void testInvalidLimit() {
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            this.count("T9", -2L);
        });
    }

    @Test
    public void testNoEdge() {
        Assert.assertEquals(0, this.count("other", 1L));
        Assert.assertEquals(0, this.count("other", NO_LIMIT));
    }

    private int count(String target, long limit) {
        EdgeExistenceTraverser traverser = new EdgeExistenceTraverser(graph());
        Iterator<Edge> edges = traverser.queryEdgeExistence(id("S"), id(target),
                                                            null, "", limit);
        int count = 0;
        try {
            while (edges.hasNext()) {
                Assert.assertEquals(id(target), edges.next().inVertex().id());
                count++;
            }
        } finally {
            CloseableIterator.closeIterator(edges);
        }
        return count;
    }

    private static Id id(String id) {
        return IdGenerator.of(id);
    }
}
