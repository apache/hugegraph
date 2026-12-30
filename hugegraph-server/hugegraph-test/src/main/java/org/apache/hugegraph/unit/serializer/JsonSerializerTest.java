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

package org.apache.hugegraph.unit.serializer;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.Function;

import org.apache.hugegraph.backend.page.PageInfo;
import org.apache.hugegraph.backend.page.PageState;
import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.id.IdGenerator;
import org.apache.hugegraph.iterator.MapperIterator;
import org.apache.hugegraph.serializer.JsonSerializer;
import org.apache.hugegraph.struct.schema.VertexLabel;
import org.apache.hugegraph.structure.HugeVertex;
import org.apache.hugegraph.testutil.Assert;
import org.apache.hugegraph.type.define.IdStrategy;
import org.apache.hugegraph.unit.FakeObjects;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.junit.Test;

public class JsonSerializerTest {

    private final JsonSerializer serializer = JsonSerializer.instance();

    @Test
    public void testClosesIteratorWhenFirstHasNextFails() {
        IllegalArgumentException readFailure = new IllegalArgumentException("invalid query");
        TestIterator<Vertex> vertices = new TestIterator<>(true, readFailure, null);

        Throwable failure = Assert.assertThrows(IllegalArgumentException.class,
                                                () -> this.serializer.writeVertices(vertices, false));

        Assert.assertSame(readFailure, failure);
        Assert.assertEquals(1, vertices.closeCalls);
    }

    @Test
    public void testSuppressesCloseFailureOnFirstHasNextFailure() {
        IllegalArgumentException readFailure = new IllegalArgumentException("invalid query");
        IllegalStateException closeFailure = new IllegalStateException("close failed");
        TestIterator<Edge> edges = new TestIterator<>(true, readFailure, closeFailure);

        Throwable failure = Assert.assertThrows(IllegalArgumentException.class,
                                                () -> this.serializer.writeEdges(edges, false));

        Assert.assertSame(readFailure, failure);
        Assert.assertEquals(1, edges.closeCalls);
        assertSuppressedCloseFailure(failure, closeFailure, "edges");
    }

    @Test
    public void testSuppressesCloseFailureOnNextFailure() {
        IllegalStateException readFailure = new IllegalStateException("query failed");
        IllegalStateException closeFailure = new IllegalStateException("close failed");
        TestIterator<Vertex> vertices = new TestIterator<>(false, readFailure, closeFailure);

        Throwable failure = Assert.assertThrows(HugeException.class,
                                                () -> this.serializer.writeVertices(vertices, false));

        Assert.assertEquals("Failed to serialize vertices", failure.getMessage());
        Assert.assertSame(readFailure, failure.getCause());
        Assert.assertEquals(1, vertices.closeCalls);
        assertSuppressedCloseFailure(failure, closeFailure, "vertices");
    }

    @Test
    public void testWritesPageBeforeClosingIterator() {
        FakeObjects objects = new FakeObjects();
        VertexLabel label = objects.newVertexLabel(IdGenerator.of(1), "person",
                                                  IdStrategy.CUSTOMIZE_NUMBER);
        Vertex vertex = new HugeVertex(objects.graph(), IdGenerator.of(7), label);
        PageState page = new PageState(new byte[]{1}, 0, 1);
        List<String> events = new ArrayList<>();
        Iterator<Vertex> vertices = new MapperIterator<>(List.of(vertex).iterator(), Function.identity()) {

            @Override
            public Object metadata(String key, Object... args) {
                Assert.assertEquals(PageInfo.PAGE, key);
                events.add("metadata");
                return page;
            }

            @Override
            public void close() {
                events.add("close");
            }
        };

        Assert.assertEquals("{\"vertices\":[{\"id\":7,\"label\":\"person\"," +
                            "\"type\":\"vertex\",\"properties\":{}}],\"page\": \"" + page + "\"}",
                            this.serializer.writeVertices(vertices, true));
        Assert.assertEquals(List.of("metadata", "close"), events);
    }

    @Test
    public void testClosesEmptyIterator() {
        TestIterator<Edge> edges = new TestIterator<>(false, null, null);

        Assert.assertEquals("{\"edges\":[]}", this.serializer.writeEdges(edges, false));
        Assert.assertEquals(1, edges.closeCalls);
    }

    @Test
    public void testReportsCloseFailureOnEmptyIterator() {
        IllegalStateException closeFailure = new IllegalStateException("close failed");
        TestIterator<Edge> edges = new TestIterator<>(false, null, closeFailure);

        Throwable failure = Assert.assertThrows(HugeException.class,
                                                () -> this.serializer.writeEdges(edges, false));

        assertCloseFailure(failure, closeFailure, "edges");
        Assert.assertEquals(1, edges.closeCalls);
    }

    private static void assertSuppressedCloseFailure(Throwable failure, Throwable closeFailure,
                                                     String label) {
        Assert.assertEquals(1, failure.getSuppressed().length);
        assertCloseFailure(failure.getSuppressed()[0], closeFailure, label);
    }

    private static void assertCloseFailure(Throwable failure, Throwable closeFailure, String label) {
        Assert.assertTrue(failure instanceof HugeException);
        Assert.assertEquals("Failed to close for " + label, failure.getMessage());
        Assert.assertSame(closeFailure, failure.getCause().getCause());
    }

    private static class TestIterator<T> implements Iterator<T>, AutoCloseable {

        private final boolean failOnHasNext;
        private final RuntimeException readFailure;
        private final RuntimeException closeFailure;
        private int closeCalls;

        private TestIterator(boolean failOnHasNext, RuntimeException readFailure,
                             RuntimeException closeFailure) {
            this.failOnHasNext = failOnHasNext;
            this.readFailure = readFailure;
            this.closeFailure = closeFailure;
        }

        @Override
        public boolean hasNext() {
            if (this.failOnHasNext) {
                throw this.readFailure;
            }
            return this.readFailure != null;
        }

        @Override
        public T next() {
            if (this.readFailure != null) {
                throw this.readFailure;
            }
            throw new NoSuchElementException();
        }

        @Override
        public void close() {
            this.closeCalls++;
            if (this.closeFailure != null) {
                throw this.closeFailure;
            }
        }
    }
}
