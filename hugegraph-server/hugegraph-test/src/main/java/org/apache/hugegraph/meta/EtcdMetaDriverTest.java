/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with this
 * work for additional information regarding copyright ownership. The ASF
 * licenses this file to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the
 * License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hugegraph.meta;

import java.net.URI;
import java.nio.charset.Charset;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hugegraph.exception.HugeException;
import org.apache.hugegraph.testutil.Assert;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.ClientBuilder;
import io.etcd.jetcd.KV;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.options.WatchOption;
import io.etcd.jetcd.watch.WatchResponse;

/**
 * Unit tests for {@link EtcdMetaDriver}, including watch recovery (issue #3036). jetcd
 * retries recoverable errors itself, so the driver must re-subscribe only on the
 * terminal {@code onCompleted} close, not on every {@code onError}. A mock jetcd
 * {@link Client} drives these paths through the package-private test
 * constructor; no live etcd is needed.
 */
public class EtcdMetaDriverTest {

    @Test
    public void testPutFailureKeepsKeyAndWriteCause() {
        String key = "example-key";
        String value = "example-value";
        ByteSequence keyBytes = ByteSequence.from(key, Charset.defaultCharset());
        ByteSequence valueBytes = ByteSequence.from(value, Charset.defaultCharset());
        IllegalStateException writeFailure = new IllegalStateException("Example write failure");
        KV kv = Mockito.mock(KV.class);
        Mockito.when(kv.put(keyBytes, valueBytes)).thenReturn(CompletableFuture.failedFuture(writeFailure));
        Mockito.when(kv.delete(keyBytes)).thenReturn(
                CompletableFuture.failedFuture(new IllegalStateException("Example rollback failure")));
        Client client = Mockito.mock(Client.class);
        Mockito.when(client.getKVClient()).thenReturn(kv);
        EtcdMetaDriver driver = new EtcdMetaDriver(client);

        Assert.assertThrows(HugeException.class, () -> driver.put(key, value), failure -> {
            Assert.assertEquals("Failed to put 'example-key' to etcd", failure.getMessage());
            Assert.assertSame(writeFailure, failure.getCause().getCause());
        });
        Mockito.verify(kv).delete(keyBytes);
    }

    @Test
    public void testListenReWatchesOnCompleted() {
        Watch watch = Mockito.mock(Watch.class);
        EtcdMetaDriver driver = newDriver(watch);

        driver.listen("k", response -> { });
        // onCompleted is jetcd's terminal-close signal: the watcher is gone, so
        // the driver must re-subscribe (a second watch() call).
        captureListener(watch).onCompleted();

        Mockito.verify(watch, Mockito.timeout(2000).times(2))
               .watch(Mockito.any(ByteSequence.class),
                      Mockito.any(WatchOption.class),
                      Mockito.any(Watch.Listener.class));
    }

    @Test
    public void testListenDoesNotReWatchOnError() {
        Watch watch = Mockito.mock(Watch.class);
        EtcdMetaDriver driver = newDriver(watch);

        driver.listen("k", response -> { });
        // jetcd already reschedules the same watcher for recoverable errors;
        // re-subscribing here would create a duplicate watch. Assert it does not.
        captureListener(watch).onError(new RuntimeException("recoverable"));

        Mockito.verify(watch, Mockito.after(500).times(1))
               .watch(Mockito.any(ByteSequence.class),
                      Mockito.any(WatchOption.class),
                      Mockito.any(Watch.Listener.class));
    }

    @Test
    public void testListenPrefixReWatchPreservesKeyAndPrefix() {
        Watch watch = Mockito.mock(Watch.class);
        EtcdMetaDriver driver = newDriver(watch);

        driver.listenPrefix("prefix", response -> { });
        captureListener(watch).onCompleted();

        ArgumentCaptor<ByteSequence> keyCaptor =
                ArgumentCaptor.forClass(ByteSequence.class);
        ArgumentCaptor<WatchOption> optionCaptor =
                ArgumentCaptor.forClass(WatchOption.class);
        Mockito.verify(watch, Mockito.timeout(2000).times(2))
               .watch(keyCaptor.capture(), optionCaptor.capture(),
                      Mockito.any(Watch.Listener.class));

        // The re-created watch must still target "prefix" with prefix semantics,
        // not silently downgrade to an exact-key watch.
        ByteSequence reWatchKey = keyCaptor.getAllValues().get(1);
        WatchOption reWatchOption = optionCaptor.getAllValues().get(1);
        Assert.assertEquals("prefix",
                            reWatchKey.toString(Charset.defaultCharset()));
        Assert.assertTrue(reWatchOption.isPrefix());
    }

    @Test
    public void testReWatchRetriesWhenFirstAttemptThrows() {
        Watch watch = Mockito.mock(Watch.class);
        // Initial watch() succeeds, the first re-watch throws, the retry succeeds.
        // A single failed re-watch must not abandon recovery permanently.
        Mockito.when(watch.watch(Mockito.any(ByteSequence.class),
                                 Mockito.any(WatchOption.class),
                                 Mockito.any(Watch.Listener.class)))
               .thenReturn(null)
               .thenThrow(new RuntimeException("etcd still unreachable"))
               .thenReturn(null);
        EtcdMetaDriver driver = newDriver(watch);

        driver.listen("k", response -> { });
        captureListener(watch).onCompleted();

        Mockito.verify(watch, Mockito.timeout(2000).times(3))
               .watch(Mockito.any(ByteSequence.class),
                      Mockito.any(WatchOption.class),
                      Mockito.any(Watch.Listener.class));
    }

    @Test
    public void testListenDeliversEventsToConsumer() {
        Watch watch = Mockito.mock(Watch.class);
        AtomicReference<WatchResponse> received = new AtomicReference<>();
        EtcdMetaDriver driver = newDriver(watch);

        driver.listen("k", received::set);
        WatchResponse response = Mockito.mock(WatchResponse.class);
        captureListener(watch).onNext(response);

        Assert.assertSame(response, received.get());
    }

    @Test
    public void testBuilderAcceptsStringEndpoints() {
        EtcdMetaDriver driver = new EtcdMetaDriver(Mockito.mock(Client.class));

        ClientBuilder builder = driver.etcdMetaDriverBuilder(
                "http://127.0.0.1:2379", "http://127.0.0.2:2379");

        Assert.assertEquals(List.of(URI.create("http://127.0.0.1:2379"),
                                    URI.create("http://127.0.0.2:2379")),
                            List.copyOf(builder.endpoints()));
    }

    @Test
    public void testBuilderAcceptsUriEndpoints() {
        EtcdMetaDriver driver = new EtcdMetaDriver(Mockito.mock(Client.class));
        URI first = URI.create("http://127.0.0.1:2379");
        URI second = URI.create("http://127.0.0.2:2379");

        ClientBuilder builder = driver.etcdMetaDriverBuilder(first, second);

        Assert.assertEquals(List.of(first, second),
                            List.copyOf(builder.endpoints()));
    }

    @Test
    public void testBuilderRejectsMixedEndpoints() {
        EtcdMetaDriver driver = new EtcdMetaDriver(Mockito.mock(Client.class));

        Assert.assertThrows(IllegalArgumentException.class, () -> {
            driver.etcdMetaDriverBuilder(URI.create("http://127.0.0.1:2379"),
                                         "http://127.0.0.2:2379");
        }, e -> {
            Assert.assertContains("Inconsistent endpoint", e.getMessage());
        });
    }

    private static EtcdMetaDriver newDriver(Watch watch) {
        Client client = Mockito.mock(Client.class);
        Mockito.when(client.getWatchClient()).thenReturn(watch);
        EtcdMetaDriver driver = new EtcdMetaDriver(client);
        // No backoff in tests so the re-subscribe runs promptly.
        driver.reWatchDelayMs = 0L;
        return driver;
    }

    private static Watch.Listener captureListener(Watch watch) {
        ArgumentCaptor<Watch.Listener> captor =
                ArgumentCaptor.forClass(Watch.Listener.class);
        Mockito.verify(watch).watch(Mockito.any(ByteSequence.class),
                                    Mockito.any(WatchOption.class),
                                    captor.capture());
        return captor.getValue();
    }
}
