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

package org.apache.hugegraph.store.client;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

public class HgStoreNodeManagerTest {

    @Test
    public void concurrentCacheMissesAssociateSameGraphOnce() throws Exception {
        assertConcurrentCacheMisses("g", "g");
    }

    @Test
    public void concurrentCacheMissesAssociateBothGraphs() throws Exception {
        assertConcurrentCacheMisses("first", "second");
    }

    private static void assertConcurrentCacheMisses(String firstGraph, String secondGraph)
            throws Exception {
        var constructor = HgStoreNodeManager.class.getDeclaredConstructor();
        constructor.setAccessible(true);
        HgStoreNodeManager manager = constructor.newInstance();
        long nodeId = 17L;
        List<HgStoreNode> candidates = List.of(newNode(nodeId), newNode(nodeId));
        AtomicInteger candidateIndex = new AtomicInteger();
        CountDownLatch enteredProvider = new CountDownLatch(candidates.size());
        manager.setNodeProvider((name, id) -> {
            HgStoreNode candidate = candidates.get(candidateIndex.getAndIncrement());
            enteredProvider.countDown();
            try {
                if (!enteredProvider.await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("Both cache misses must reach the provider");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            return candidate;
        });

        ExecutorService workers = Executors.newFixedThreadPool(candidates.size());
        try {
            var first = workers.submit(() -> manager.applyNode(firstGraph, nodeId));
            var second = workers.submit(() -> manager.applyNode(secondGraph, nodeId));
            HgStoreNode published = first.get(6, TimeUnit.SECONDS);
            assertSame(published, second.get(6, TimeUnit.SECONDS));
            assertSame(published, manager.getStoreNode(nodeId));
            assertEquals(List.of(published), manager.getStoreNodes(firstGraph));
            assertEquals(List.of(published), manager.getStoreNodes(secondGraph));
        } finally {
            workers.shutdownNow();
        }
    }

    private static HgStoreNode newNode(long nodeId) {
        HgStoreNode node = mock(HgStoreNode.class);
        when(node.getNodeId()).thenReturn(nodeId);
        when(node.getAddress()).thenReturn("127.0.0.1:8080");
        return node;
    }
}
