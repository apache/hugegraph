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
import org.apache.hugegraph.store.HgKvOrderedIterator;
import org.junit.Assert;
import org.junit.Test;

public class SequencedIteratorTest {

    @Test
    public void testCloseEmptyAndExhaustedSources() {
        HgKvOrderedIterator<HgKvEntry> empty = source();
        HgKvOrderedIterator<HgKvEntry> active = source();
        HgKvEntry row = mock(HgKvEntry.class);
        byte[] start = {1};
        byte[] position = {2};
        when(active.hasNext()).thenReturn(true, false);
        when(active.next()).thenReturn(row);
        when(active.position()).thenReturn(position);
        try (SequencedIterator scan = new SequencedIterator(Arrays.asList(empty, active), 0)) {
            scan.seek(start);
            Assert.assertSame(row, scan.next());
            Assert.assertFalse(scan.hasNext());
            Assert.assertArrayEquals(position, scan.position());
            verify(empty).close();
            verify(active).close();
        }
        verify(empty).seek(start);
        verify(active).seek(start);
    }

    @Test
    public void testLimitClosesRemainingSourcesWithoutPrefetch() {
        HgKvOrderedIterator<HgKvEntry> active = source();
        HgKvOrderedIterator<HgKvEntry> pending = source();
        HgKvEntry row = mock(HgKvEntry.class);
        byte[] position = {3};
        when(active.hasNext()).thenReturn(true);
        when(active.next()).thenReturn(row);
        when(active.position()).thenReturn(position);
        SequencedIterator scan = new SequencedIterator(Arrays.asList(active, pending), 1);
        Assert.assertSame(row, scan.next());
        Assert.assertFalse(scan.hasNext());
        Assert.assertArrayEquals(position, scan.position());
        Assert.assertThrows(NoSuchElementException.class, scan::next);
        verify(active).hasNext();
        verify(pending, never()).hasNext();
        verify(active).close();
        verify(pending).close();
    }

    @Test
    public void testCloseIsTerminalEvenWhenCleanupFails() {
        HgKvOrderedIterator<HgKvEntry> active = source();
        HgKvOrderedIterator<HgKvEntry> pending = source();
        HgKvOrderedIterator<HgKvEntry> last = source();
        when(active.hasNext()).thenReturn(true);
        RuntimeException first = new IllegalStateException("first");
        RuntimeException second = new IllegalStateException("second");
        doThrow(first).when(active).close();
        doThrow(second).when(pending).close();
        SequencedIterator scan = new SequencedIterator(Arrays.asList(active, pending, last), 0);
        Assert.assertTrue(scan.hasNext());
        Assert.assertSame(first, Assert.assertThrows(IllegalStateException.class, scan::close));
        Assert.assertArrayEquals(new Throwable[]{second}, first.getSuppressed());
        scan.close();
        Assert.assertFalse(scan.hasNext());
        Assert.assertThrows(NoSuchElementException.class, scan::next);
        verify(active).close();
        verify(pending).close();
        verify(last).close();
    }

    @Test
    public void testSkippedSourceCloseFailureStopsBeforeResuming() {
        HgKvOrderedIterator<HgKvEntry> skipped = source();
        HgKvOrderedIterator<HgKvEntry> pending = source();
        RuntimeException failure = new IllegalStateException("skipped");
        RuntimeException cleanup = new IllegalStateException("remaining");
        doThrow(failure).when(skipped).close();
        doThrow(cleanup).when(pending).close();
        SequencedIterator scan = new SequencedIterator(Arrays.asList(skipped, pending), 0);
        byte[] position = {2};
        scan.seek(position);

        Assert.assertSame(failure, Assert.assertThrows(IllegalStateException.class, scan::hasNext));
        Assert.assertArrayEquals(new Throwable[]{cleanup}, failure.getSuppressed());
        Assert.assertFalse(scan.hasNext());
        scan.close();
        verify(skipped).seek(position);
        verify(skipped).close();
        verify(pending, never()).hasNext();
        verify(pending).close();
    }

    @Test
    public void testSeekFailureClosesCurrentAndRemainingSources() {
        HgKvOrderedIterator<HgKvEntry> active = source();
        HgKvOrderedIterator<HgKvEntry> pending = source();
        byte[] start = {1};
        RuntimeException failure = new IllegalArgumentException("seek");
        RuntimeException cleanup = new IllegalStateException("close");
        doThrow(failure).when(active).seek(start);
        doThrow(cleanup).when(active).close();
        SequencedIterator scan = new SequencedIterator(Arrays.asList(active, pending), 0);
        scan.seek(start);
        Assert.assertSame(failure, Assert.assertThrows(IllegalArgumentException.class, scan::hasNext));
        Assert.assertArrayEquals(new Throwable[]{cleanup}, failure.getSuppressed());
        Assert.assertFalse(scan.hasNext());
        verify(active).close();
        verify(pending).close();
        verify(pending, never()).hasNext();
    }

    @Test
    public void testReadFailureRemainsPrimaryWhenCleanupFails() {
        HgKvOrderedIterator<HgKvEntry> active = source();
        HgKvOrderedIterator<HgKvEntry> pending = source();
        RuntimeException failure = new IllegalStateException("read");
        RuntimeException cleanup = new IllegalStateException("close");
        when(active.hasNext()).thenReturn(true);
        when(active.next()).thenThrow(failure);
        doThrow(failure).when(active).close();
        doThrow(cleanup).when(pending).close();
        SequencedIterator scan = new SequencedIterator(Arrays.asList(active, pending), 0);
        Assert.assertSame(failure, Assert.assertThrows(IllegalStateException.class, scan::next));
        Assert.assertArrayEquals(new Throwable[]{cleanup}, failure.getSuppressed());
        Assert.assertFalse(scan.hasNext());
        verify(active).close();
        verify(pending).close();
    }

    @Test
    public void testCloseDuringBlockedProbeDoesNotAdvance() throws Exception {
        HgKvOrderedIterator<HgKvEntry> active = source();
        HgKvOrderedIterator<HgKvEntry> pending = source();
        CountDownLatch probing = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        when(active.hasNext()).thenAnswer(call -> {
            probing.countDown();
            Assert.assertTrue(closed.await(5, TimeUnit.SECONDS));
            return false;
        });
        doAnswer(call -> {
            closed.countDown();
            return null;
        }).when(active).close();
        SequencedIterator scan = new SequencedIterator(Arrays.asList(active, pending), 0);
        var executor = Executors.newSingleThreadExecutor();
        try {
            var probe = executor.submit(scan::hasNext);
            Assert.assertTrue(probing.await(5, TimeUnit.SECONDS));
            scan.close();
            Assert.assertFalse(probe.get(5, TimeUnit.SECONDS));
            scan.close();
            verify(active).close();
            verify(pending).close();
            verify(pending, never()).hasNext();
        } finally {
            closed.countDown();
            executor.shutdownNow();
            Assert.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @SuppressWarnings("unchecked")
    private static HgKvOrderedIterator<HgKvEntry> source() {
        return mock(HgKvOrderedIterator.class);
    }
}
