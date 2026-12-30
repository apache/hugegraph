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

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.Checksum;

import org.apache.commons.io.FileUtils;
import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.apache.hugegraph.pd.service.MetadataService;
import org.springframework.util.CollectionUtils;

import com.alipay.sofa.jraft.Closure;
import com.alipay.sofa.jraft.Iterator;
import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.conf.Configuration;
import com.alipay.sofa.jraft.core.State;
import com.alipay.sofa.jraft.core.StateMachineAdapter;
import com.alipay.sofa.jraft.entity.LeaderChangeContext;
import com.alipay.sofa.jraft.entity.LocalFileMetaOutter;
import com.alipay.sofa.jraft.error.RaftError;
import com.alipay.sofa.jraft.error.RaftException;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotReader;
import com.alipay.sofa.jraft.storage.snapshot.SnapshotWriter;
import com.alipay.sofa.jraft.util.CRC64;
import com.alipay.sofa.jraft.util.Utils;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class RaftStateMachine extends StateMachineAdapter {

    private ReentrantLock lock = new ReentrantLock();

    private static final String SNAPSHOT_DIR_NAME = "snapshot";
    private static final String SNAPSHOT_ARCHIVE_NAME = "snapshot.zip";
    private final AtomicLong leaderTerm = new AtomicLong(-1);
    // Kept for the readiness probe and the raft gauges, which must answer without
    // touching the raft node: during an election jraft holds the node lock while it
    // reconnects to peers, and a reader stalls for the connect timeout. One volatile
    // immutable pair, swapped in whole per callback, so a reader can never see the
    // state of one announcement with the leader visibility of another.
    private volatile ProbeView probeView = new ProbeView(State.STATE_UNINITIALIZED, false);

    /**
     * Immutable pair of the last announced node state and leader visibility. Written only
     * from the FSM callback thread; both fields always come from the same announcement.
     */
    static final class ProbeView {

        final State state;
        final boolean seesLeader;

        ProbeView(State state, boolean seesLeader) {
            this.state = state;
            this.seesLeader = seesLeader;
        }
    }
    private List<RaftTaskHandler> taskHandlers;
    private List<RaftStateListener> stateListeners;
    private final Object callbackMonitor = new Object();
    private int callbacks;
    private boolean stoppingCallbacks;
    private volatile StartupReplay startupReplay;

    public RaftStateMachine() {
        this.taskHandlers = new CopyOnWriteArrayList<>();
        this.stateListeners = new CopyOnWriteArrayList<>();
    }

    public void addTaskHandler(RaftTaskHandler handler) {
        taskHandlers.add(handler);
    }

    public void removeTaskHandler(RaftTaskHandler handler) {
        taskHandlers.remove(handler);
    }

    public void addStateListener(RaftStateListener listener) {
        stateListeners.add(listener);
    }

    public boolean isLeader() {
        return this.leaderTerm.get() > 0;
    }

    /**
     * The term jraft last announced this node as the leader of, -1 while it is not the leader
     */
    long getLeaderTerm() {
        return this.leaderTerm.get();
    }

    /**
     * The last state and leader visibility a raft callback announced, as one immutable
     * view. jraft emits no callback for candidacy or leadership transfer, so a candidate
     * reads as a follower that sees no leader.
     */
    ProbeView getProbeView() {
        return this.probeView;
    }

    // Called only before starting a new node, after the previous node has joined.
    void resetForNewNode() {
        this.resetForNewNode(null);
    }

    void resetForNewNode(StartupReplay startup) {
        synchronized (this.callbackMonitor) {
            this.startupReplay = startup;
            this.leaderTerm.set(-1);
            this.probeView = new ProbeView(State.STATE_UNINITIALIZED, false);
            this.stoppingCallbacks = false;
        }
    }

    @Override
    public void onApply(Iterator iter) {
        while (iter.hasNext()) {
            final RaftClosureAdapter done = (RaftClosureAdapter) iter.done();
            try {
                KVOperation kvOp;
                if (done != null) {
                    kvOp = done.op;
                } else {
                    kvOp = KVOperation.fromByteArray(iter.getData().array());
                }
                kvOp.setIndex(iter.getIndex());
                kvOp.setTerm(iter.getTerm());
                for (RaftTaskHandler taskHandler : taskHandlers) {
                    taskHandler.invoke(kvOp, done);
                }
                if (done != null) {
                    done.run(Status.OK());
                }
            } catch (Throwable t) {
                log.error("StateMachine encountered critical error", t);
                // JRaft completes the failed and remaining closures with the state machine error.
                iter.setErrorAndRollback(1, new Status(RaftError.ESTATEMACHINE, "%s", t.getMessage()));
                return;
            }
            iter.next();
        }
    }

    @Override
    public void onError(final RaftException e) {
        // A node that errors after it was leader keeps a positive leaderTerm otherwise, and
        // the alive-peer refresher would go on reading listAlivePeers off a broken node
        this.leaderTerm.set(-1);
        this.probeView = new ProbeView(State.STATE_ERROR, false);
        log.error("Raft StateMachine on error {}", e);
    }

    @Override
    public void onShutdown() {
        this.leaderTerm.set(-1);
        this.probeView = new ProbeView(State.STATE_SHUTDOWN, false);
        super.onShutdown();
    }

    private void notifyStateListeners() {
        synchronized (this.callbackMonitor) {
            if (this.stoppingCallbacks || CollectionUtils.isEmpty(this.stateListeners)) {
                return;
            }
            this.callbacks++;
        }
        try {
            Utils.runInThread(() -> {
                try {
                    this.stateListeners.forEach(RaftStateListener::onRaftLeaderChanged);
                } finally {
                    callbackFinished();
                }
            });
        } catch (RuntimeException | Error failure) {
            callbackFinished();
            throw failure;
        }
    }

    private void callbackFinished() {
        synchronized (this.callbackMonitor) {
            this.callbacks--;
            this.callbackMonitor.notifyAll();
        }
    }

    void stopLeaderCallbacks() {
        boolean interrupted = false;
        synchronized (this.callbackMonitor) {
            this.stoppingCallbacks = true;
            while (this.callbacks != 0) {
                try {
                    this.callbackMonitor.wait(5000L);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
                if (this.callbacks != 0) {
                    log.warn("Waiting for PD leader callbacks to finish");
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void onLeaderStart(final long term) {
        if (isTerminal()) {
            return;
        }
        this.leaderTerm.set(term);
        this.probeView = new ProbeView(State.STATE_LEADER, true);
        super.onLeaderStart(term);

        log.info("Raft becomes leader");
        notifyStateListeners();
    }

    @Override
    public void onLeaderStop(final Status status) {
        this.leaderTerm.set(-1);
        // JRaft steps down after reporting a fatal error. That callback does not recover the node.
        if (!isTerminal()) {
            this.probeView = new ProbeView(State.STATE_FOLLOWER, false);
        }
        super.onLeaderStop(status);
        log.info("Raft  lost leader ");
    }

    @Override
    public void onStartFollowing(final LeaderChangeContext ctx) {
        if (isTerminal()) {
            return;
        }
        this.probeView = new ProbeView(State.STATE_FOLLOWER, true);
        super.onStartFollowing(ctx);
        notifyStateListeners();
    }

    private boolean isTerminal() {
        State state = this.probeView.state;
        return state == State.STATE_ERROR || state == State.STATE_SHUTDOWN;
    }

    @Override
    public void onStopFollowing(final LeaderChangeContext ctx) {
        // Callbacks run on the single FSM thread, so reading our own field is safe
        this.probeView = new ProbeView(this.probeView.state, false);
        super.onStopFollowing(ctx);
    }

    @Override
    public void onConfigurationCommitted(final Configuration conf) {
        log.info("Raft  onConfigurationCommitted {}", conf);
    }

    /**
     * jraft calls this on the state machine thread, with the snapshot index set to the last
     * applied index. The RocksDB checkpoint is taken here, before the thread applies the next
     * entry: a checkpoint taken later holds entries past the snapshot index, and a node that
     * installs the snapshot applies them a second time. Only the compression runs on the job
     * thread. The state machine thread waits for the checkpoint, which is taken under the
     * store's write lock: RocksDB flushes the memtable for it, copies the metadata files and
     * hard-links the SST files, or copies them across filesystems. How long that pause is has
     * not been measured.
     */
    @Override
    public void onSnapshotSave(final SnapshotWriter writer, final Closure done) {
        String snapshotDir = writer.getPath() + File.separator + SNAPSHOT_DIR_NAME;
        lock.lock();
        try {
            log.info("start snapshot save");
            try {
                FileUtils.deleteDirectory(new File(snapshotDir));
                FileUtils.forceMkdir(new File(snapshotDir));
            } catch (IOException e) {
                log.error("Failed to create snapshot directory {}", snapshotDir, e);
                done.run(new Status(RaftError.EIO, e.toString()));
                return;
            }
            for (RaftTaskHandler taskHandler : taskHandlers) {
                try {
                    KVOperation op = KVOperation.createSaveSnapshot(snapshotDir);
                    taskHandler.invoke(op, null);
                    log.info("Raft onSnapshotSave success");
                } catch (PDException e) {
                    log.error("Raft onSnapshotSave failed", e);
                    done.run(new Status(RaftError.EIO, e.toString()));
                    return;
                }
            }
        } catch (Exception e) {
            log.error("failed to save snapshot", e);
            done.run(new Status(RaftError.EIO, e.toString()));
            return;
        } finally {
            lock.unlock();
        }

        MetadataService.getUninterruptibleJobs().submit(() -> {
            lock.lock();
            try {
                // compress
                compressSnapshot(writer);
                FileUtils.deleteDirectory(new File(snapshotDir));
                done.run(Status.OK());
                log.info("snapshot save done");
            } catch (Exception e) {
                log.error("Failed to compress snapshot directory {}", snapshotDir, e);
                done.run(new Status(RaftError.EIO, e.toString()));
            } finally {
                lock.unlock();
            }
        });
    }

    @Override
    public boolean onSnapshotLoad(final SnapshotReader reader) {
        if (isLeader()) {
            log.warn("Leader is not supposed to load snapshot");
            return false;
        }
        lock.lock();
        try {
            String snapshotDir = reader.getPath() + File.separator + SNAPSHOT_DIR_NAME;
            String snapshotArchive = reader.getPath() + File.separator + SNAPSHOT_ARCHIVE_NAME;
            // 2. decompress snapshot archive
            try {
                decompressSnapshot(reader);
            } catch (PDException e) {
                // false makes jraft fail the load. true would report the snapshot as
                // installed and move the applied index to it, with none of its data loaded
                log.error("Failed to decompress snapshot directory {}", snapshotDir, e);
                return false;
            }

            CountDownLatch latch = new CountDownLatch(taskHandlers.size());
            for (RaftTaskHandler taskHandler : taskHandlers) {
                try {
                    KVOperation op = KVOperation.createLoadSnapshot(snapshotDir);
                    taskHandler.invoke(op, null);
                    log.info("Raft onSnapshotLoad success");
                    latch.countDown();
                } catch (PDException e) {
                    log.error("Raft onSnapshotLoad failed. {}", e.toString());
                    return false;
                }
            }
            try {
                latch.await();
            } catch (InterruptedException e) {
                log.error("Raft onSnapshotSave failed. {}", e.toString());
                return false;
            }

            try {
                // TODO: remove file from meta
                // SnapshotReader does not provide an interface for deleting files.
                FileUtils.deleteDirectory(new File(snapshotDir));
                // File file = new File(snapshotArchive);
                // if (file.exists()) {
                //    FileUtils.forceDelete(file);
                // }
            } catch (IOException e) {
                log.error("Failed to delete snapshot directory {} and file {}", snapshotDir,
                          snapshotArchive);
                return false;
            }
            StartupReplay startup = this.startupReplay;
            if (startup != null) {
                startup.snapshotLoaded(reader);
            }
            return true;
        } catch (Exception e) {
            log.error("load snapshot with error:", e);
            return false;
        } finally {
            lock.unlock();
        }
    }

    private void compressSnapshot(final SnapshotWriter writer) throws PDException {
        final Checksum checksum = new CRC64();
        final String snapshotArchive = writer.getPath() + File.separator + SNAPSHOT_ARCHIVE_NAME;
        try {
            ZipUtils.compress(writer.getPath(), SNAPSHOT_DIR_NAME, snapshotArchive, checksum);
            LocalFileMetaOutter.LocalFileMeta.Builder metaBuild =
                    LocalFileMetaOutter.LocalFileMeta.newBuilder();
            metaBuild.setChecksum(Long.toHexString(checksum.getValue()));
            if (!writer.addFile(SNAPSHOT_ARCHIVE_NAME, metaBuild.build())) {
                throw new PDException(Pdpb.ErrorType.ROCKSDB_SAVE_SNAPSHOT_ERROR_VALUE,
                                      "failed to add file to LocalFileMeta");
            }
        } catch (IOException e) {
            throw new PDException(Pdpb.ErrorType.ROCKSDB_SAVE_SNAPSHOT_ERROR_VALUE, e);
        }
    }

    private void decompressSnapshot(final SnapshotReader reader) throws PDException {
        final LocalFileMetaOutter.LocalFileMeta meta =
                (LocalFileMetaOutter.LocalFileMeta) reader.getFileMeta(SNAPSHOT_ARCHIVE_NAME);
        final Checksum checksum = new CRC64();
        final String snapshotArchive = reader.getPath() + File.separator + SNAPSHOT_ARCHIVE_NAME;
        try {
            ZipUtils.decompress(snapshotArchive, reader.getPath(), checksum);
            if (meta.hasChecksum()) {
                if (!meta.getChecksum().equals(Long.toHexString(checksum.getValue()))) {
                    throw new PDException(Pdpb.ErrorType.ROCKSDB_LOAD_SNAPSHOT_ERROR_VALUE,
                                          "Snapshot checksum failed");
                }
            }
        } catch (IOException e) {
            throw new PDException(Pdpb.ErrorType.ROCKSDB_LOAD_SNAPSHOT_ERROR_VALUE, e);
        }
    }

    public static class RaftClosureAdapter implements KVStoreClosure {

        private KVOperation op;
        private KVStoreClosure closure;

        public RaftClosureAdapter(KVOperation op, KVStoreClosure closure) {
            this.op = op;
            this.closure = closure;
        }

        public KVStoreClosure getClosure() {
            return closure;
        }

        @Override
        public void run(Status status) {
            try {
                closure.run(status);
            } catch (Throwable t) {
                // Response delivery must not turn an applied entry into an apply failure.
                log.error("Raft completion callback failed", t);
            }
        }

        // A task handler sets the result of an entry here, the waiting caller reads it from
        // the wrapped closure
        @Override
        public Pdpb.Error getError() {
            return closure.getError();
        }

        @Override
        public void setError(Pdpb.Error error) {
            closure.setError(error);
        }

        @Override
        public Object getData() {
            return closure.getData();
        }

        @Override
        public void setData(Object data) {
            closure.setData(data);
        }
    }
}
