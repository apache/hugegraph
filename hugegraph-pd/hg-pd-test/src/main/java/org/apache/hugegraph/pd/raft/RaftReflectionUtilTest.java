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

package org.apache.hugegraph.pd.raft;

import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import com.alipay.sofa.jraft.Node;
import com.alipay.sofa.jraft.NodeManager;
import com.alipay.sofa.jraft.RaftGroupService;
import com.alipay.sofa.jraft.conf.Configuration;
import com.alipay.sofa.jraft.conf.ConfigurationManager;
import com.alipay.sofa.jraft.core.DefaultJRaftServiceFactory;
import com.alipay.sofa.jraft.core.NodeImpl;
import com.alipay.sofa.jraft.core.Replicator;
import com.alipay.sofa.jraft.entity.EnumOutter.EntryType;
import com.alipay.sofa.jraft.entity.LogEntry;
import com.alipay.sofa.jraft.entity.LogId;
import com.alipay.sofa.jraft.entity.PeerId;
import com.alipay.sofa.jraft.entity.RaftOutter.SnapshotMeta;
import com.alipay.sofa.jraft.option.LogStorageOptions;
import com.alipay.sofa.jraft.option.NodeOptions;
import com.alipay.sofa.jraft.option.RaftOptions;
import com.alipay.sofa.jraft.rpc.RpcServer;
import com.alipay.sofa.jraft.storage.LogManager;
import com.alipay.sofa.jraft.storage.LogStorage;
import com.alipay.sofa.jraft.storage.SnapshotStorage;
import com.alipay.sofa.jraft.storage.impl.RocksDBLogStorage;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotReader;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotWriter;
import org.apache.hugegraph.testutil.Whitebox;

import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class RaftReflectionUtilTest {

    @Rule
    public TemporaryFolder raftDirectory = new TemporaryFolder();

    @Test
    public void testGetReplicatorStateWithNullNode() {
        // Setup
        PeerId peerId = mock(PeerId.class);

        // Run the test
        Replicator.State result = RaftReflectionUtil.getReplicatorState(null, peerId);

        // Verify the results
        Assert.assertNull(result);
    }

    @Test
    public void testGetReplicatorStateWithNullPeerId() {
        // Setup
        Node node = mock(Node.class);

        // Run the test
        Replicator.State result = RaftReflectionUtil.getReplicatorState(node, null);

        // Verify the results
        Assert.assertNull(result);
    }

    @Test
    public void testGetReplicatorStateWithBothNull() {
        // Run the test
        Replicator.State result = RaftReflectionUtil.getReplicatorState(null, null);

        // Verify the results
        Assert.assertNull(result);
    }

    /**
     * The replay guard reads the raft log through the private field NodeImpl.logManager of the
     * jraft in the pom. A jraft that renames or retypes it fails here, not on a production
     * restart, where every replay would go unchecked
     */
    @Test
    public void testLogManagerIsReadFromTheJraftNode() {
        NodeImpl node = new NodeImpl("pd_raft", new PeerId());
        Assert.assertNull(RaftReflectionUtil.getLogManager(node));

        LogManager logManager = mock(LogManager.class);
        when(logManager.getLastLogIndex()).thenReturn(42L);
        when(logManager.getTerm(42L)).thenReturn(7L);
        Whitebox.setInternalState(node, "logManager", logManager);
        Assert.assertSame(logManager, RaftReflectionUtil.getLogManager(node));
        Assert.assertEquals(42L, RaftReflectionUtil.getLogManager(node).getLastLogIndex());
        Assert.assertEquals(7L, RaftReflectionUtil.getLogManager(node).getTerm(42L));

        // A node that is not a NodeImpl has no such field: unknown, not a failure
        Assert.assertNull(RaftReflectionUtil.getLogManager(mock(Node.class)));
        Assert.assertNull(RaftReflectionUtil.getLogManager(null));
    }

    @Test
    public void testNativeLogCanBeReadBeforeJraftRegistersTheNode() throws Exception {
        verifyStartupStorage(1L, 0L, 1L);
    }

    @Test
    public void testInitialSnapshotCanAdvanceTheNativeLogBoundary() throws Exception {
        verifyStartupStorage(1L, 8L, 5L);
    }

    @Test
    public void testInitialSnapshotDiscardsDivergentNativeSuffix() throws Exception {
        verifyStartupStorage(7L, 8L, 5L);
    }

    @Test
    public void testInitialSnapshotPreservesMatchingNativeSuffix() throws Exception {
        verifyStartupStorage(7L, 7L, 7L);
    }

    @Test
    public void testInitialSnapshotPreservesSuffixAfterItsPrefixWasCompacted() throws Exception {
        verifyStartupStorage(6L, 7L, 7L, 7L);
    }

    private void verifyStartupStorage(long persistedEnd, long snapshotTerm, long effectiveEnd) throws Exception {
        verifyStartupStorage(1L, persistedEnd, snapshotTerm, effectiveEnd);
    }

    private void verifyStartupStorage(long persistedFirst, long persistedEnd, long snapshotTerm,
                                      long effectiveEnd) throws Exception {
        String groupId = "pd-startup-replay-" + UUID.randomUUID();
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        PeerId peer = new PeerId("127.0.0.1", port);
        StartupReplay startup = new StartupReplay(() -> NodeManager.getInstance().get(groupId, peer) == null);
        NodeOptions options = new NodeOptions();
        options.setLogUri(this.raftDirectory.newFolder("log").getAbsolutePath());
        options.setRaftMetaUri(this.raftDirectory.newFolder("meta").getAbsolutePath());
        AtomicLong snapshotAtStart = new AtomicLong(-1L);
        options.setFsm(new RaftStateMachine() {
            @Override
            public boolean onSnapshotLoad(SnapshotReader reader) {
                snapshotAtStart.set(reader.load().getLastIncludedIndex());
                startup.snapshotLoaded(reader);
                return true;
            }
        });
        options.setSnapshotIntervalSecs(0);
        options.setElectionTimeoutMs(10_000);
        Configuration initial = new Configuration();
        Assert.assertTrue(initial.parse(peer + ",127.0.0.1:1"));
        options.setInitialConf(initial);
        seedLog(options, groupId, persistedFirst, persistedEnd);
        if (snapshotTerm > 0L) {
            options.setSnapshotUri(this.raftDirectory.newFolder("snapshot").getAbsolutePath());
            seedSnapshot(options, initial, snapshotTerm);
        }

        AtomicLong indexBeforeRegistration = new AtomicLong(-1L);
        AtomicLong termBeforeRegistration = new AtomicLong(-1L);
        AtomicLong snapshotSeenAtLogOpen = new AtomicLong();
        AtomicLong snapshotTermOnDisk = new AtomicLong(-1L);
        AtomicBoolean registeredDuringRead = new AtomicBoolean();
        options.setServiceFactory(new DefaultJRaftServiceFactory() {
            @Override
            public LogStorage createLogStorage(String uri, RaftOptions raftOptions) {
                return new RocksDBLogStorage(uri, raftOptions) {
                    @Override
                    public boolean init(LogStorageOptions storageOptions) {
                        if (!super.init(storageOptions)) {
                            return false;
                        }
                        long index = this.getLastLogIndex();
                        indexBeforeRegistration.set(index);
                        termBeforeRegistration.set(this.getTerm(index));
                        snapshotSeenAtLogOpen.set(snapshotAtStart.get());
                        snapshotTermOnDisk.set(this.getTerm(5L));
                        registeredDuringRead.set(NodeManager.getInstance().get(groupId, peer) != null);
                        return true;
                    }
                };
            }
        });
        startup.install(options);
        RaftGroupService service = new RaftGroupService(groupId, peer, options, mock(RpcServer.class), true);
        try {
            Node node = service.start(false);
            Assert.assertSame(node, NodeManager.getInstance().get(groupId, peer));
            Assert.assertFalse(registeredDuringRead.get());
            Assert.assertEquals(persistedEnd, indexBeforeRegistration.get());
            Assert.assertEquals(7L, termBeforeRegistration.get());
            Assert.assertEquals(-1L, snapshotSeenAtLogOpen.get());
            Assert.assertEquals(effectiveEnd, startup.initialLogEnd());
            LogManager manager = RaftReflectionUtil.getLogManager(node);
            Assert.assertEquals(effectiveEnd, manager.getLastLogIndex());
            if (snapshotTerm > 0L) {
                Assert.assertEquals(5L, snapshotAtStart.get());
                Assert.assertEquals(persistedFirst <= 5L && persistedEnd >= 5L ? 7L : 0L,
                                    snapshotTermOnDisk.get());
                Assert.assertEquals(snapshotTerm, manager.getTerm(5L));
            }
            SnapshotReader liveSnapshot = mock(SnapshotReader.class);
            startup.snapshotLoaded(liveSnapshot);
            org.mockito.Mockito.verifyNoInteractions(liveSnapshot);
            startup.published();
        } finally {
            service.shutdown();
            service.join();
        }
    }

    private static void seedSnapshot(NodeOptions options, Configuration configuration,
                                     long snapshotTerm) throws Exception {
        SnapshotStorage storage = options.getServiceFactory().createSnapshotStorage(options);
        Assert.assertTrue(storage.init(null));
        try {
            SnapshotMeta.Builder meta = SnapshotMeta.newBuilder().setLastIncludedIndex(5L)
                                                    .setLastIncludedTerm(snapshotTerm);
            for (PeerId peer : configuration.getPeers()) {
                meta.addPeers(peer.toString());
            }
            try (SnapshotWriter writer = storage.create()) {
                Assert.assertTrue(writer.saveMeta(meta.build()));
            }
        } finally {
            storage.shutdown();
        }
    }

    private static void seedLog(NodeOptions options, String groupId, long persistedFirst,
                                long persistedEnd) throws Exception {
        LogStorage storage = options.getServiceFactory().createLogStorage(options.getLogUri(),
                                                                         options.getRaftOptions());
        LogStorageOptions storageOptions = new LogStorageOptions();
        storageOptions.setGroupId(groupId);
        storageOptions.setConfigurationManager(new ConfigurationManager());
        storageOptions.setLogEntryCodecFactory(options.getServiceFactory().createLogEntryCodecFactory());
        Assert.assertTrue(storage.init(storageOptions));
        try {
            byte[] value = KVOperation.createPut(new byte[]{1}, new byte[]{2}).toByteArray();
            for (long index = 1L; index <= persistedEnd; index++) {
                LogEntry entry = new LogEntry(EntryType.ENTRY_TYPE_DATA);
                entry.setId(new LogId(index, 7L));
                entry.setData(ByteBuffer.wrap(value));
                Assert.assertTrue(storage.appendEntry(entry));
            }
            if (persistedFirst > 1L) {
                Assert.assertTrue(storage.truncatePrefix(persistedFirst));
            }
        } finally {
            storage.shutdown();
        }
    }
}
