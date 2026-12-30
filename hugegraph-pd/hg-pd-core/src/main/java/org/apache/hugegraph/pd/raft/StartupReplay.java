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

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.function.BooleanSupplier;

import com.alipay.sofa.jraft.JRaftServiceFactory;
import com.alipay.sofa.jraft.entity.LogEntry;
import com.alipay.sofa.jraft.entity.RaftOutter.SnapshotMeta;
import com.alipay.sofa.jraft.entity.codec.LogEntryCodecFactory;
import com.alipay.sofa.jraft.option.LogStorageOptions;
import com.alipay.sofa.jraft.option.NodeOptions;
import com.alipay.sofa.jraft.option.RaftOptions;
import com.alipay.sofa.jraft.storage.LogStorage;
import com.alipay.sofa.jraft.storage.RaftMetaStorage;
import com.alipay.sofa.jraft.storage.SnapshotStorage;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotReader;

/** Captures the log already present before a new node can receive entries. */
final class StartupReplay {

    private final CompletableFuture<Void> publication = new CompletableFuture<>();
    private final BooleanSupplier beforeRegistration;
    private volatile LogStorage storage;
    private volatile long logEnd = -1L;

    StartupReplay(BooleanSupplier beforeRegistration) {
        this.beforeRegistration = beforeRegistration;
    }

    void install(NodeOptions options) {
        JRaftServiceFactory factory = options.getServiceFactory();
        options.setServiceFactory(new JRaftServiceFactory() {
            @Override
            public LogStorage createLogStorage(String uri, RaftOptions raftOptions) {
                return new InitialLogStorage(factory.createLogStorage(uri, raftOptions));
            }

            @Override
            public SnapshotStorage createSnapshotStorage(NodeOptions nodeOptions) {
                return factory.createSnapshotStorage(nodeOptions);
            }

            @Override
            public RaftMetaStorage createRaftMetaStorage(String uri, RaftOptions raftOptions) {
                return factory.createRaftMetaStorage(uri, raftOptions);
            }

            @Override
            public LogEntryCodecFactory createLogEntryCodecFactory() {
                return factory.createLogEntryCodecFactory();
            }
        });
    }

    void snapshotLoaded(SnapshotReader reader) {
        LogStorage initialStorage = this.storage;
        if (initialStorage == null || this.publication.isDone() || !this.beforeRegistration.getAsBoolean()) {
            return;
        }
        SnapshotMeta meta = reader.load();
        long index = meta.getLastIncludedIndex();
        long logTerm = initialStorage.getTerm(index);
        // Match LogManagerImpl.setSnapshot: a conflicting snapshot discards the old suffix.
        if (index > this.logEnd || (logTerm != 0L && logTerm != meta.getLastIncludedTerm())) {
            this.logEnd = index;
        }
    }

    long initialLogEnd() {
        if (this.logEnd < 0L) {
            throw new IllegalStateException("Raft did not open its initial log storage");
        }
        return this.logEnd;
    }

    void published() {
        this.storage = null;
        this.publication.complete(null);
    }

    void failed(Throwable failure) {
        this.storage = null;
        this.publication.completeExceptionally(failure);
    }

    void awaitPublication() {
        try {
            this.publication.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted waiting for the initial Raft log", interrupted);
        } catch (ExecutionException failed) {
            throw new CompletionException(failed.getCause());
        }
    }

    private final class InitialLogStorage implements LogStorage {

        private final LogStorage delegate;

        private InitialLogStorage(LogStorage delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean init(LogStorageOptions options) {
            if (!this.delegate.init(options)) {
                return false;
            }
            StartupReplay.this.storage = this.delegate;
            StartupReplay.this.logEnd = this.delegate.getLastLogIndex();
            return true;
        }

        @Override
        public void shutdown() {
            this.delegate.shutdown();
        }

        @Override
        public long getFirstLogIndex() {
            return this.delegate.getFirstLogIndex();
        }

        @Override
        public long getLastLogIndex() {
            return this.delegate.getLastLogIndex();
        }

        @Override
        public LogEntry getEntry(long index) {
            return this.delegate.getEntry(index);
        }

        @Override
        public long getTerm(long index) {
            return this.delegate.getTerm(index);
        }

        @Override
        public boolean appendEntry(LogEntry entry) {
            return this.delegate.appendEntry(entry);
        }

        @Override
        public int appendEntries(List<LogEntry> entries) {
            return this.delegate.appendEntries(entries);
        }

        @Override
        public boolean truncatePrefix(long firstIndexKept) {
            return this.delegate.truncatePrefix(firstIndexKept);
        }

        @Override
        public boolean truncateSuffix(long lastIndexKept) {
            return this.delegate.truncateSuffix(lastIndexKept);
        }

        @Override
        public boolean reset(long nextLogIndex) {
            return this.delegate.reset(nextLogIndex);
        }
    }
}
