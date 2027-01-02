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

import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.NoSuchElementException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.hugegraph.store.HgKvEntry;
import org.apache.hugegraph.store.HgKvIterator;
import org.junit.Assert;
import org.junit.Test;

public class TopWorkIteratorProxyTest {

    @Test
    public void testCloseAfterProbeClosesEachSourceOnce() {
        HgKvIterator first = mock(HgKvIterator.class);
        HgKvIterator second = mock(HgKvIterator.class);
        when(first.hasNext()).thenReturn(true);
        TopWorkIteratorProxy scan = new TopWorkIteratorProxy(Arrays.asList(first, second), 0);
        Assert.assertTrue(scan.hasNext());
        Assert.assertTrue(scan.hasNext());
        scan.close();
        scan.close();
        verify(first).close();
        verify(second).close();
        verify(second, never()).hasNext();
        Assert.assertFalse(scan.hasNext());
        Assert.assertThrows(NoSuchElementException.class, scan::next);
    }

    @Test
    public void testEmptySourceAndRoundRobinLimit() {
        HgKvIterator empty = mock(HgKvIterator.class);
        HgKvIterator first = mock(HgKvIterator.class);
        HgKvIterator second = mock(HgKvIterator.class);
        HgKvEntry a = mock(HgKvEntry.class);
        HgKvEntry b = mock(HgKvEntry.class);
        when(first.hasNext()).thenReturn(true);
        when(second.hasNext()).thenReturn(true);
        when(first.next()).thenReturn(a);
        when(second.next()).thenReturn(b);
        TopWorkIteratorProxy scan = new TopWorkIteratorProxy(Arrays.asList(empty, first, second), 3);
        Assert.assertSame(a, scan.next());
        verify(empty).close();
        Assert.assertSame(b, scan.next());
        Assert.assertSame(a, scan.next());
        Assert.assertFalse(scan.hasNext());
        verify(first).close();
        verify(second).close();
        verify(second).hasNext();
    }

    @Test
    public void testProbeFailureRetainsCleanupErrors() {
        HgKvIterator first = mock(HgKvIterator.class);
        HgKvIterator second = mock(HgKvIterator.class);
        RuntimeException read = new IllegalStateException("read");
        RuntimeException cleanup = new IllegalStateException("close");
        when(first.hasNext()).thenThrow(read);
        doThrow(cleanup).when(first).close();
        TopWorkIteratorProxy scan = new TopWorkIteratorProxy(Arrays.asList(first, second), 0);
        Assert.assertSame(read, Assert.assertThrows(IllegalStateException.class, scan::hasNext));
        Assert.assertArrayEquals(new Throwable[]{cleanup}, read.getSuppressed());
        verify(second).close();
        Assert.assertFalse(scan.hasNext());
    }

    @Test
    public void testCloseDuringProbeDoesNotRequeueSource() throws Exception {
        HgKvIterator first = mock(HgKvIterator.class);
        HgKvIterator second = mock(HgKvIterator.class);
        TopWorkIteratorProxy scan = new TopWorkIteratorProxy(Arrays.asList(first, second), 0);
        CountDownLatch probing = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        when(first.hasNext()).thenAnswer(call -> {
            probing.countDown();
            Assert.assertTrue(closed.await(5, TimeUnit.SECONDS));
            return true;
        });
        doAnswer(call -> {
            closed.countDown();
            return null;
        }).when(first).close();
        var executor = Executors.newSingleThreadExecutor();
        try {
            var result = executor.submit(scan::hasNext);
            Assert.assertTrue(probing.await(5, TimeUnit.SECONDS));
            scan.close();
            Assert.assertFalse(result.get(5, TimeUnit.SECONDS));
            Assert.assertFalse(scan.hasNext());
            verify(first).close();
            verify(second).close();
            verify(second, never()).hasNext();
        } finally {
            closed.countDown();
            executor.shutdownNow();
            Assert.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testReadFailureRetainsCleanupErrors() {
        HgKvIterator first = mock(HgKvIterator.class);
        HgKvIterator second = mock(HgKvIterator.class);
        RuntimeException read = new IllegalStateException("read");
        RuntimeException cleanup = new IllegalStateException("close");
        when(first.hasNext()).thenReturn(true);
        when(first.next()).thenThrow(read);
        doThrow(cleanup).when(second).close();
        TopWorkIteratorProxy scan = new TopWorkIteratorProxy(Arrays.asList(first, second), 0);
        Assert.assertSame(read, Assert.assertThrows(IllegalStateException.class, scan::next));
        Assert.assertArrayEquals(new Throwable[]{cleanup}, read.getSuppressed());
        verify(first).close();
        Assert.assertFalse(scan.hasNext());
    }

    @Test
    public void testCloseFailureDoesNotStrandOtherSources() {
        HgKvIterator first = mock(HgKvIterator.class);
        HgKvIterator second = mock(HgKvIterator.class);
        RuntimeException failure = new IllegalStateException("first");
        doThrow(failure).when(first).close();
        TopWorkIteratorProxy scan = new TopWorkIteratorProxy(Arrays.asList(first, second), 0);
        Assert.assertSame(failure, Assert.assertThrows(IllegalStateException.class, scan::close));
        verify(first).close();
        verify(second).close();
        Assert.assertFalse(scan.hasNext());
        scan.close();
    }
}
