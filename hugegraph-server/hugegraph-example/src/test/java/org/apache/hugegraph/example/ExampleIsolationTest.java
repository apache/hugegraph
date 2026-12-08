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

package org.apache.hugegraph.example;

import java.nio.file.Path;
import java.util.Iterator;
import java.util.Map;

import org.apache.commons.io.FileUtils;
import org.apache.hugegraph.HugeFactory;
import org.apache.hugegraph.HugeGraph;
import org.apache.hugegraph.backend.store.rocksdb.RocksDBOptions;
import org.apache.hugegraph.config.CoreOptions;
import org.apache.hugegraph.config.HugeConfig;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.util.CloseableIterator;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;

public class ExampleIsolationTest {

    @Rule
    public TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void exampleResetLeavesOtherGraphUntouched() throws Exception {
        ExampleUtil.registerPlugins();
        Path otherRoot = this.temporary.newFolder("other-graph").toPath();
        HugeConfig config = new HugeConfig(Map.of(
                CoreOptions.BACKEND.name(), "rocksdb",
                CoreOptions.SERIALIZER.name(), "binary",
                CoreOptions.STORE.name(), "hugegraph",
                RocksDBOptions.DATA_PATH.name(), otherRoot.resolve("data").toString(),
                RocksDBOptions.WAL_PATH.name(), otherRoot.resolve("wal").toString()));

        HugeGraph other = HugeFactory.open(config);
        HugeGraph example = null;
        Path exampleRoot = null;
        try {
            other.initBackend();
            Object otherId = writeMarker(other, "other_marker");
            example = ExampleUtil.loadGraph(false, false);

            assertNotSame(other, example);
            assertNotEquals(other.name(), example.name());
            Path data = Path.of(example.configuration().getString(RocksDBOptions.DATA_PATH.name()));
            Path wal = Path.of(example.configuration().getString(RocksDBOptions.WAL_PATH.name()));
            assertTrue(data.isAbsolute());
            assertEquals(data.getParent(), wal.getParent());
            assertNotEquals(data, wal);
            assertNotEquals(otherRoot, data.getParent());
            assertTrue(data.getParent().getFileName().toString().startsWith("hugegraph-example-"));
            exampleRoot = data.getParent();

            Object exampleId = writeMarker(example, "example_marker");
            example.close();
            example = ExampleUtil.loadGraph(false, false);
            assertVertexExists(example, exampleId);

            example.close();
            example = ExampleUtil.loadGraph();
            assertTrue(example.schema().getVertexLabels().isEmpty());
            assertVertexExists(other, otherId);
        } finally {
            try {
                if (example != null && example != other && !example.closed()) {
                    example.close();
                }
            } finally {
                other.close();
                if (exampleRoot != null) {
                    FileUtils.deleteDirectory(exampleRoot.toFile());
                }
            }
        }
    }

    private static Object writeMarker(HugeGraph graph, String label) {
        graph.schema().vertexLabel(label).useCustomizeNumberId().create();
        Vertex marker = graph.addVertex(T.label, label, T.id, 1L);
        graph.tx().commit();
        return marker.id();
    }

    private static void assertVertexExists(HugeGraph graph, Object id) {
        Iterator<Vertex> vertices = graph.vertices(id);
        try {
            assertTrue(vertices.hasNext());
        } finally {
            CloseableIterator.closeIterator(vertices);
        }
    }
}
