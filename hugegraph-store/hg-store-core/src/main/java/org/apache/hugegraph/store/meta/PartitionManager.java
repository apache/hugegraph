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

package org.apache.hugegraph.store.meta;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;

import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.grpc.MetaTask;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.apache.hugegraph.store.HgStoreEngine;
import org.apache.hugegraph.store.business.BusinessHandlerImpl;
import org.apache.hugegraph.store.cmd.HgCmdClient;
import org.apache.hugegraph.store.cmd.request.UpdatePartitionRequest;
import org.apache.hugegraph.store.cmd.response.UpdatePartitionResponse;
import org.apache.hugegraph.store.listener.PartitionChangedListener;
import org.apache.hugegraph.store.meta.base.GlobalMetaStore;
import org.apache.hugegraph.store.options.HgStoreEngineOptions;
import org.apache.hugegraph.store.options.MetadataOptions;
import org.apache.hugegraph.store.pd.PdProvider;
import org.apache.hugegraph.store.util.PartitionMetaStoreWrapper;
import org.apache.hugegraph.util.Log;
import org.slf4j.Logger;

import com.alipay.sofa.jraft.core.ElectionPriority;

import lombok.extern.slf4j.Slf4j;

/**
 * Partition object management strategy, each modification requires cloning a copy, and the
 * version number is incremented.
 */
@Slf4j
public class PartitionManager extends GlobalMetaStore {

    private static final Logger LOG = Log.logger(PartitionManager.class);
    private final PdProvider pdProvider;
    private final GraphManager graphManager;
    private final StoreMetadata storeMetadata;
    private final DeletedFileManager deletedFileManager;
    private final boolean useRaft;
    private final HgStoreEngineOptions options;
    private final List<PartitionChangedListener> partitionChangedListeners;
    // Read-write lock object
    private final ReadWriteLock readWriteLock = new ReentrantReadWriteLock();

    private final PartitionMetaStoreWrapper wrapper = new PartitionMetaStoreWrapper();

    // Record all partition information of this machine, consistent with rocksdb storage.
    private final Map<String, Map<Integer, Partition>> partitions;
    private HgCmdClient cmdClient;

    public PartitionManager(PdProvider pdProvider, HgStoreEngineOptions options) {
        super(new MetadataOptions() {{
            setDataPath(options.getDataPath());
            setRaftPath(options.getRaftPath());
        }});
        this.options = options;
        this.pdProvider = pdProvider;
        partitions = new ConcurrentHashMap<>();

        storeMetadata = new StoreMetadata(getOptions());
        graphManager = new GraphManager(getOptions(), pdProvider);
        deletedFileManager = new DeletedFileManager(getOptions());
        this.useRaft = true;
        partitionChangedListeners = new ArrayList<>();
    }

    public void load() {
        storeMetadata.load();
        graphManager.load();
        deletedFileManager.load();
    }

    public static final class InvalidShardException extends IllegalStateException {

        private static final long serialVersionUID = 1L;

        private InvalidShardException() {
            super("Local partition does not belong to this store");
        }

        private InvalidShardException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    public void loadPartition() {
        loadPartitions();
    }

    public DeletedFileManager getDeletedFileManager() {
        return deletedFileManager;
    }

    public PdProvider getPdProvider() {
        return pdProvider;
    }

    public StoreMetadata getStoreMetadata() {
        return storeMetadata;
    }

    public void addPartitionChangedListener(PartitionChangedListener listener) {
        partitionChangedListeners.add(listener);
    }

    /**
     * Judge the storage path as either the partition id or starting with partition id_
     *
     * @param detections  dir list
     * @param partitionId partition id
     * @param checkLogDir :  whether it includes the subdirectory log (raft snapshot and log
     *                    separation, further checks are needed)
     * @return true if contains partition id, otherwise false
     */
    private Boolean checkPathContains(File[] detections, int partitionId, boolean checkLogDir) {
        String partitionDirectory = String.format("%05d", partitionId);
        for (int x = 0; x < detections.length; x++) {
            // Must be in a folder named after the partition id
            if (detections[x].isDirectory()) {
                String tmp = detections[x].getName();
                if (tmp.equals(partitionDirectory) || tmp.startsWith(partitionDirectory + "_")) {
                    if (checkLogDir) {
                        String logDir = detections[x].getAbsolutePath() + "/log";
                        if (new File(logDir).exists()) {
                            return true;
                        }
                    } else {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * According to the root directory of the profile, loop through to find the storage path of
     * the partition.
     * According to the agreement, db data is in the dataPath/db/partition_id directory, and raft
     * data is in the dataPath/raft/partition_id directory.
     * Check if the partition storage folder exists
     */
    private Boolean resetPartitionPath(int partitionId) {
        List<String> dataPaths = Arrays.asList(this.options.getDataPath().split(","));
        List<String> raftPaths = Arrays.asList(this.options.getRaftPath().split(","));

        boolean isDataOk = false;
        boolean isRaftOk = false;

        // Check db directory
        for (int i = 0; i < dataPaths.size(); i++) {
            String dbPath = Paths.get(dataPaths.get(i),
                                      HgStoreEngineOptions.DB_Path_Prefix).toAbsolutePath()
                                 .toString();
            File dbFile = new File(dbPath);
            if (dbFile.exists()) {
                File[] dbFiles = dbFile.listFiles();

                if (this.checkPathContains(dbFiles, partitionId, false)) {
                    Metapb.PartitionStore location = storeMetadata.getPartitionStore(partitionId);
                    if (!location.getStoreLocation().equals(dataPaths.get(i))) {
                        Metapb.PartitionStore newLocation = location.toBuilder()
                                                                    .setStoreLocation(
                                                                            dataPaths.get(i))
                                                                    .build();
                        storeMetadata.savePartitionStore(newLocation);
                    }
                    isDataOk = true;
                    break;
                }
            }
        }

        // Check raft directory
        for (int i = 0; i < raftPaths.size(); i++) {
            String raftPath = Paths.get(raftPaths.get(i),
                                        HgStoreEngineOptions.Raft_Path_Prefix).toAbsolutePath()
                                   .toString();

            File raftFile = new File(raftPath);

            if (raftFile.exists()) {
                File[] raftFiles = raftFile.listFiles();
                if (this.checkPathContains(raftFiles, partitionId, true)) {
                    Metapb.PartitionRaft location = storeMetadata.getPartitionRaft(partitionId);
                    // Compatible version upgrade
                    if (location == null ||
                        !Objects.equals(location.getRaftLocation(), raftPaths.get(i))) {
                        Metapb.PartitionRaft newLocation = Metapb.PartitionRaft.newBuilder()
                                                                               .setPartitionId(
                                                                                       partitionId)
                                                                               .setRaftLocation(
                                                                                       raftPaths.get(
                                                                                               i))
                                                                               .build();
                        storeMetadata.savePartitionRaft(newLocation);
                    }
                    isRaftOk = true;
                    break;
                }
            }
        }

        return isDataOk && isRaftOk;
    }

    /**
     * Read the partition from local storage
     */
    private void loadPartitions() {
        byte[] key = MetadataKeyHelper.getPartitionPrefixKey();
        long storeId = getStore().getId();

        // Read partition from data path
        // Record which partitions
        var partIds = new HashSet<Integer>();
        for (String path : this.options.getDataPath().split(",")) {
            File[] dirs = new File(path + "/" + HgStoreEngineOptions.DB_Path_Prefix).listFiles();
            if (dirs == null) {
                continue;
            }

            for (File f : dirs) {
                if (f.isDirectory()) {
                    try {
                        partIds.add(Integer.parseInt(f.getName().split("_")[0]));
                    } catch (Exception e) {
                        log.error("find illegal dir {} in data path, error:{}", f.getName(),
                                  e.getMessage());
                    }
                }
            }
        }

        Set<Integer> normalPartitions = new HashSet<>();
        Set<Integer> retainedPartitions = new HashSet<>();

        // Once according to the partition read
        for (int partId : partIds) {
            if (!resetPartitionPath(partId)) {
                log.error("partition " + partId + " Directory not exists,options " +
                          this.options.getDataPath());
                continue;
            }

            var metaParts = wrapper.scan(partId, Metapb.Partition.parser(), key);
            if (metaParts.isEmpty()) {
                wrapper.close(partId);
                continue;
            }

            // A migrated replica can have an older derived SHARDGROUP in its data DB than
            // its durable Raft configuration. Validate recovery against PD before Raft replay.
            var pdGroup = recoveryShardGroup(partId);
            var shards = pdGroup.getShardsList();
            if (shards.stream().noneMatch(s -> s.getStoreId() == storeId)) {
                log.error("partition {} is illegal. store id {} not in valid shard group:{}",
                          partId, storeId, shards2Peers(shards));
                throw new InvalidShardException();
            }
            List<Metapb.Partition> recoverableParts = new ArrayList<>();
            for (var metaPart : metaParts) {
                var graph = metaPart.getGraphName();
                if (metaPart.getId() != partId || graph.isEmpty()) {
                    throw new InvalidShardException("Invalid persisted partition " + graph +
                                                    "-" + partId, null);
                }
                try {
                    if (!partitionExistsInPD(graph, partId)) {
                        // A graph can be dropped while this Store is offline. Do not serve it or
                        // infer permission to delete its data, Store path or Raft metadata.
                        retainedPartitions.add(partId);
                        log.warn("PD no longer has partition {}-{}; skipping recovery and " +
                                 "retaining local data", graph, partId);
                        continue;
                    }
                } catch (PDException | RuntimeException e) {
                    throw new InvalidShardException("Cannot read persisted partition " + graph +
                                                    "-" + partId + " from PD", e);
                }
                recoverableParts.add(metaPart);
            }
            if (recoverableParts.isEmpty()) {
                wrapper.close(partId);
                continue;
            }

            // Only refresh startup metadata, once per group even when several graphs share it.
            // The running engine and JRaft's durable configuration remain authoritative.
            if (HgStoreEngine.getInstance().getPartitionEngine(partId) == null) {
                updateShardGroup(ShardGroup.from(pdGroup));
            }
            for (var metaPart : recoverableParts) {
                var graph = metaPart.getGraphName();
                partitions.computeIfAbsent(graph, g -> new ConcurrentHashMap<>());
                Partition partition = new Partition(metaPart);
                partitions.get(graph).put(partition.getId(), partition);
                log.info("load partition : {} -{}", partition.getGraphName(), partition.getId());
            }
            normalPartitions.add(partId);
            wrapper.close(partId);
        }

        // Remove redundant partition storage paths, partitions that have been migrated away may migrate back
        for (var location : storeMetadata.getPartitionStores()) {
            if (!normalPartitions.contains(location.getPartitionId()) &&
                !retainedPartitions.contains(location.getPartitionId())) {
                storeMetadata.removePartitionStore(location.getPartitionId());
            }
        }
    }

    private Metapb.ShardGroup recoveryShardGroup(int partId) {
        Metapb.ShardGroup group;
        try {
            group = pdProvider.getShardGroupDirect(partId);
        } catch (RuntimeException e) {
            throw new InvalidShardException("Cannot read recovery shard group " + partId +
                                            " from PD", e);
        }
        if (group == null || group.getId() != partId || group.getShardsCount() == 0) {
            throw new InvalidShardException("Invalid recovery shard group " + partId +
                                            " from PD", null);
        }
        Set<Long> stores = new HashSet<>();
        for (var shard : group.getShardsList()) {
            if (shard.getStoreId() == 0 || !stores.add(shard.getStoreId()) ||
                (shard.getRole() != Metapb.ShardRole.Leader &&
                 shard.getRole() != Metapb.ShardRole.Follower &&
                 shard.getRole() != Metapb.ShardRole.Learner)) {
                throw new InvalidShardException("Invalid recovery shard members for group " +
                                                partId + " from PD", null);
            }
        }
        return group;
    }

    public List<Metapb.Partition> loadPartitionsFromDb(int partitionId) {
        byte[] key = MetadataKeyHelper.getPartitionPrefixKey();
        return wrapper.scan(partitionId, Metapb.Partition.parser(), key);
    }

    /**
     * Refresh the group whose database has just been replaced by a snapshot.
     * A drop in the checkpoint need not appear again in the remaining Raft log.
     */
    public List<Metapb.Partition> restoreSnapshotPartitions(int groupId) {
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            List<Metapb.Partition> restored = loadPartitionsFromDb(groupId);
            Set<String> members = new HashSet<>();
            for (Metapb.Partition part : restored) {
                String graph = part.getGraphName();
                if (part.getId() != groupId || graph.isEmpty() || !members.add(graph)) {
                    throw new InvalidShardException("Invalid snapshot partition " + graph +
                                                    "-" + part.getId(), null);
                }
            }
            // Publish only after validating the entire list. These records are
            // already durable, so do not rewrite them or enqueue another sync.
            for (Metapb.Partition part : restored) {
                publishPartition(new Partition(part), true);
            }
            partitions.forEach((graph, local) -> {
                if (local.containsKey(groupId) && !members.contains(graph)) {
                    forgetDroppedPartition(graph, groupId);
                }
            });
            return restored;
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Synchronize from PD and delete the extra local partitions.
     * During the synchronization process, new partitions need to be saved locally, and the
     * existing partition information is merged with the local data.
     */
    public void syncPartitionsFromPD(Consumer<Partition> delCallback) throws PDException {
        // Older callers can change a partition in place or replace it with an equal object.
        record Omitted(Partition original, Partition snapshot) {
        }
        List<Omitted> omitted = new ArrayList<>();
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            Map<String, Set<Integer>> listed = new HashMap<>();
            for (Partition pt : pdProvider.getPartitionsByStore(getStore().getId())) {
                String graph = pt.getGraphName();
                int id = pt.getId();
                if (!isLocalPartition(pt)) {
                    continue;
                }
                if (!listed.computeIfAbsent(graph, k -> new HashSet<>()).add(id)) {
                    continue;
                }
                Partition local = getPartition(graph, id);
                // A covered Raft entry will not be applied again. Keep its range, state
                // and version together in storage, memory and the routing cache.
                saveRecoveredPartition(local == null ? pt : local, local != null);
            }
            partitions.forEach((graph, local) -> {
                Set<Integer> ids = listed.get(graph);
                local.forEach((id, pt) -> {
                    if (ids == null || !ids.contains(id)) {
                        omitted.add(new Omitted(pt, pt.clone()));
                    }
                });
            });
        } finally {
            writeLock.unlock();
        }

        // PD lists partitions through its graph cache, but a missing graph can still
        // have partitions by ID. Never hold the manager lock across these point RPCs.
        for (Omitted entry : omitted) {
            Partition candidate = entry.original();
            String graph = entry.snapshot().getGraphName();
            int id = entry.snapshot().getId();
            boolean missing;
            try {
                missing = !partitionExistsInPD(graph, id);
            } catch (PDException | RuntimeException e) {
                log.warn("Cannot recheck partition {}-{} with PD, retaining local metadata",
                         graph, id, e);
                continue;
            }
            writeLock.lock();
            try {
                if (getPartition(graph, id) != candidate || !candidate.equals(entry.snapshot())) {
                    continue;
                }
                if (missing) {
                    delCallback.accept(candidate);
                    removePartition(graph, id);
                    if (partitions.get(graph).isEmpty()) {
                        partitions.remove(graph);
                    }
                } else {
                    saveRecoveredPartition(candidate, true);
                }
            } finally {
                writeLock.unlock();
            }
        }
    }

    private void saveRecoveredPartition(Partition pt, boolean useLocalRange) {
        try {
            savePartition(pt, true, useLocalRange);
        } catch (RuntimeException e) {
            log.error("Failed to save partition {}-{} during recovery", pt.getGraphName(), pt.getId(), e);
        }
    }

    // Only the direct partition RPC's explicit NOT_FOUND proves absence.
    private boolean partitionExistsInPD(String graphName, int partId) throws PDException {
        try {
            Partition pt = pdProvider.getPartitionByIDForRecovery(graphName, partId);
            if (pt == null || pt.getId() != partId || !graphName.equals(pt.getGraphName())) {
                throw new InvalidShardException("Cannot verify persisted partition " + graphName +
                                                "-" + partId + " with PD", null);
            }
            return true;
        } catch (PDException e) {
            if (e.getErrorCode() == Pdpb.ErrorType.NOT_FOUND_VALUE) {
                return false;
            }
            throw e;
        }
    }

    public Partition changeState(Partition partition, Metapb.PartitionState state) {
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            partition = findPartition(partition.getGraphName(), partition.getId());
            partition.setWorkState(state);
            savePartition(partition, false);
        } finally {
            writeLock.unlock();
        }
        return partition;
    }

    public Partition changeKeyRange(Partition partition, int startKey, int endKey) {
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            partition = findPartition(partition.getGraphName(), partition.getId());
            partition.setStartKey(startKey);
            partition.setEndKey(endKey);
            savePartition(partition, false, true);
        } finally {
            writeLock.unlock();
        }
        return partition;
    }

    public Partition updatePartition(Metapb.Partition partition, boolean updateRange) {
        return updatePartition(new Partition(partition), updateRange);
    }

    /**
     * Add partition object
     *
     * @param partition
     * @return
     */
    public Partition updatePartition(Partition partition, boolean updateRange) {
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            savePartition(partition, true, updateRange);
        } finally {
            writeLock.unlock();
        }
        return partition;
    }

    /**
     * Save a partition from a log entry. Every peer gets the same entry, so the listeners, which
     * would write the partition into the log again, are not notified.
     */
    public void applyPartition(Metapb.Partition partition) {
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            savePartition(new Partition(partition), true, true, false);
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * As applyPartition(), after the given action. Nobody else saves a partition in between.
     */
    public void applyPartitions(Runnable action, Collection<Metapb.Partition> partitions) {
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            action.run();
            partitions.forEach(p -> {
                try {
                    savePartition(new Partition(p), true, true, false);
                } catch (Exception e) {
                    log.error("Failed to save partition {}-{} at the start of a leader",
                              p.getGraphName(), p.getId(), e);
                }
            });
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Index of the last log entry that changed the saved partitions of a Raft group, or null.
     */
    public Long getPartitionLogIndex(int groupId) {
        byte[] index = wrapper.get(groupId, MetadataKeyHelper.getPartitionLogIndexKey());
        return index == null ? null : ByteBuffer.wrap(index).getLong();
    }

    public void savePartitionLogIndex(int groupId, long index) {
        wrapper.put(groupId, MetadataKeyHelper.getPartitionLogIndexKey(),
                    ByteBuffer.allocate(Long.BYTES).putLong(index).array());
    }

    public void updatePartitionRangeOrState(UpdatePartitionRequest req) {
        updatePartitionRangeOrState(req, true);
    }

    public void updatePartitionRangeOrState(UpdatePartitionRequest req, boolean notify) {
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            Partition partition = findPartition(req.getGraphName(), req.getPartitionId());
            if (partition == null) {
                // The graph was dropped after this entry
                return;
            }
            boolean rangeChanged = req.getStartKey() >= 0 && req.getEndKey() > req.getStartKey() &&
                                   (partition.getStartKey() != req.getStartKey() ||
                                    partition.getEndKey() != req.getEndKey());
            if (rangeChanged || req.getWorkState() != null) {
                Partition updated = partition.clone();
                if (rangeChanged) {
                    updated.setStartKey(req.getStartKey());
                    updated.setEndKey(req.getEndKey());
                }
                if (req.getWorkState() != null) {
                    updated.setWorkState(req.getWorkState());
                }
                savePartition(updated, false, rangeChanged, notify);
            }
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Force update partition, do not verify version
     *
     * @param partition
     * @return
     */
    public Partition loadPartitionFromSnapshot(Partition partition) {
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            savePartition(partition, true, true);
        } finally {
            writeLock.unlock();
        }
        return partition;
    }

    /**
     * Find the Partition belonging to this machine, prioritize searching locally, if not found
     * locally, inquire with pd.
     *
     * @param graph
     * @param partId
     * @return
     */
    public Partition findPartition(String graph, Integer partId) {
        Partition partition = null;
        if (partitions.containsKey(graph)) {
            partition = partitions.get(graph).get(partId);
        }

        if (partition == null) {
            partition = pdProvider.getPartitionByID(graph, partId);
            if (partition != null) {
                if (isLocalPartition(partition)) {

                    // Belong to the local machine's partition, save partition
                    Lock writeLock = readWriteLock.writeLock();
                    writeLock.lock();
                    try {
                        savePartition(partition, true);
                    } finally {
                        writeLock.unlock();
                    }
                } else {
                    LOG.error("Partition {}-{} does not belong to local store! store id{} \n {}",
                              graph, partId,
                              storeMetadata.getStore().getId(), partition.getProtoObj());
                    return null;
                }
            } else {
                LOG.error("Partition {}-{} is not Found! ", graph, partId);
                return null;
            }
        }
        return partitions.get(graph).get(partId);
    }

    public int getPartitionIdByCode(String graph, int code) {
        return pdProvider.getPartitionByCode(graph, code).getId();
    }

    /**
     * Get partition information from pd and merge it with local partition information. Leader
     * and shardList are taken from local.
     */
    public Partition getPartitionFromPD(String graph, int partId) {
        pdProvider.invalidPartitionCache(graph, partId);
        Partition partition = pdProvider.getPartitionByID(graph, partId);
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            if (partitions.containsKey(graph)) {
                Partition local = partitions.get(graph).get(partId);
                if (local != null) {
                    // Update the local key range, ensuring consistency between pd and local
                    // partition information
                    local.setStartKey(partition.getStartKey());
                    local.setEndKey(partition.getEndKey());
                    savePartition(local, true, true);
                }
                partition = local;
            }
        } finally {
            writeLock.unlock();
        }
        return partition;
    }

    /**
     * Whether it is a local partition
     * For batch processing storage, only the leader is local.
     *
     * @param partition
     * @return
     */
    public boolean isLocalPartition(Partition partition) {
        boolean isLocal = false;
        var shardGroup = getShardGroup(partition.getId());
        if (shardGroup != null) {
            for (Shard shard : shardGroup.getShards()) {
                if (shard.getStoreId() == storeMetadata.getStore().getId()) {
                    isLocal = true;
                    break;
                }
            }
        }
        return isLocal;
    }

    /**
     * Whether it is a local partition
     * For batch inventory storage, only the leader is local.
     *
     * @return
     */
    public boolean isLocalPartition(int partId) {
        return pdProvider.isLocalPartition(storeMetadata.getStore().getId(), partId);
    }

    /**
     * Store partition information, synchronize saving to memory and rocksdb
     * Not update key range
     */

    private void savePartition(Partition partition, Boolean changeLeader) {
        savePartition(partition, changeLeader, false);
    }

    /**
     * Save partition information
     *
     * @param partition    partition
     * @param changeLeader is change leader
     * @param changeRange  update start and end key if yes.
     *                     using key range in local if no and partition key exists
     */

    private void savePartition(Partition partition, Boolean changeLeader, Boolean changeRange) {
        savePartition(partition, changeLeader, changeRange, true);
    }

    private void savePartition(Partition partition, Boolean changeLeader, Boolean changeRange,
                               boolean notify) {
        String graphName = partition.getGraphName();
        Integer partId = partition.getId();
        byte[] key = MetadataKeyHelper.getPartitionKey(graphName, partId);

        if (!changeRange) {
            var local = wrapper.get(partId, key, Metapb.Partition.parser());
            if (local != null) {
                partition.setStartKey(local.getStartKey());
                partition.setEndKey(local.getEndKey());
            }
        }

        wrapper.put(partId, key, partition.getProtoObj().toByteArray());
        publishPartition(partition, changeLeader);

        if (!notify) {
            return;
        }
        partitionChangedListeners.forEach(listener -> {
            listener.onChanged(
                    partition); // Notify raft, synchronize partition information synchronization
        });
    }

    private void publishPartition(Partition partition, boolean changeLeader) {
        String graphName = partition.getGraphName();
        int partId = partition.getId();
        partitions.computeIfAbsent(graphName, k -> new ConcurrentHashMap<>()).put(partId, partition);

        Graph graph = new Graph();
        graph.setGraphName(partition.getGraphName());

        graphManager.updateGraph(graph);
        // Update PD cache, subsequent optimization, store does not depend on pdclient cache
        pdProvider.updatePartitionCache(partition, changeLeader);
    }

    /**
     * Update shard group to db, while updating the shardGroups object
     *
     * @param shardGroup
     */
    public void updateShardGroup(ShardGroup shardGroup) {
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        wrapper.put(shardGroup.getId(),
                    MetadataKeyHelper.getShardGroupKey(shardGroup.getId()),
                    shardGroup.getProtoObj().toByteArray());
        writeLock.unlock();
    }

    /**
     * Find the shard group corresponding to the partition id.
     * Read in sequence from raft node/local db/ pd.
     *
     * @param partitionId
     * @return
     */
    public ShardGroup getShardGroup(int partitionId) {
        var partitionEngine = HgStoreEngine.getInstance().getPartitionEngine(partitionId);
        if (partitionEngine != null) {
            return partitionEngine.getShardGroup();
        }

        Metapb.ShardGroup shardGroup =
                wrapper.get(partitionId, MetadataKeyHelper.getShardGroupKey(partitionId),
                            Metapb.ShardGroup.parser());

        if (shardGroup == null) {
            shardGroup = pdProvider.getShardGroupDirect(partitionId);

            if (shardGroup != null) {
                // local not found, write back to db from pd
                wrapper.put(partitionId, MetadataKeyHelper.getShardGroupKey(partitionId),
                            shardGroup.toByteArray());
            } else {
                log.error("get shard group {} from pd failed", partitionId);
            }
        }
        return ShardGroup.from(shardGroup);
    }

    public void forgetDroppedPartition(String graphName, int partId) {
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            if (hasPartition(graphName, partId) &&
                wrapper.get(partId, MetadataKeyHelper.getPartitionKey(graphName, partId)) == null) {
                pdProvider.invalidPartitionCache(graphName, partId);
                forgetLocalMember(graphName, partId);
            }
        } finally {
            writeLock.unlock();
        }
    }

    private Partition forgetLocalMember(String graphName, int partId) {
        Map<Integer, Partition> local = partitions.get(graphName);
        if (local == null) {
            return null;
        }
        Partition partition = local.remove(partId);
        if (partition != null && local.isEmpty()) {
            graphManager.removeGraph(graphName);
        }
        return partition;
    }

    public Partition removePartition(String graphName, Integer partId) {
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            if (partitions.containsKey(graphName)) {
                pdProvider.invalidPartitionCache(graphName, partId);
            }
            // An unlisted partition can still be on disk.
            removePartitionFromLocalDb(graphName, partId);
            return forgetLocalMember(graphName, partId);
        } finally {
            writeLock.unlock();
        }
    }

    private void removePartitionFromLocalDb(String graphName, Integer partId) {
        byte[] key = MetadataKeyHelper.getPartitionKey(graphName, partId);
        // delete(key);
        wrapper.delete(partId, key);
    }

    /**
     * Delete graph data, delete local data, and delete partition information on PD.
     */
    public Partition deletePartition(String graphName, Integer partId) {
        removePartition(graphName, partId);
        return pdProvider.delPartition(graphName, partId);
    }

    // Get local Store information
    public Store getStore() {
        return storeMetadata.getStore();
    }

    // Registration will modify StoreId, need to reset
    public void setStore(Store store) {
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            storeMetadata.save(store);
        } finally {
            writeLock.unlock();
        }
    }

    public Store getStore(Long storeId) {
        return pdProvider.getStoreByID(storeId);
    }

    public Map<String, Map<Integer, Partition>> getPartitions() {
        return partitions;
    }

    public Map<String, Partition> getPartitions(int partitionId) {
        Map<String, Partition> result = new HashMap<>();
        this.partitions.forEach((k, v) -> {
                                    v.forEach((k1, v1) -> {
                                        if (k1 == partitionId) {
                                            result.put(k, v1);
                                        }
                                    });
                                }
        );
        return result;
    }

    public Partition getPartition(String graphName, int partitionId) {
        Map<Integer, Partition> local = partitions.get(graphName);
        return local == null ? null : local.get(partitionId);
    }

    public List<Partition> getPartitionList(int partitionId) {
        List<Partition> pts = new ArrayList<>();
        getPartitions(partitionId).forEach((k, v) -> {
            pts.add(findPartition(k, v.getId()));
        });
        return pts;
    }

    public boolean hasPartition(String graphName, int partitionId) {
        return this.partitions.getOrDefault(graphName, new HashMap<>()).containsKey(partitionId);
    }

    /**
     * Get all Leader partitions in this graph locally.
     *
     * @param graph
     * @return
     */
    public List<Integer> getLeaderPartitionIds(String graph) {
        List<Integer> ids = new ArrayList<>();
        if (partitions.containsKey(graph)) {
            partitions.get(graph).forEach((k, v) -> {
                if (!useRaft || v.isLeader()) {
                    ids.add(k);
                }
            });
        }
        return ids;
    }

    public Set<Integer> getLeaderPartitionIdSet() {
        Set<Integer> ids = new HashSet<>();
        partitions.forEach((key, value) -> {
            value.forEach((k, v) -> {
                if (!useRaft || v.isLeader()) {
                    ids.add(k);
                }
            });
        });
        return ids;
    }

    /**
     * Generate partition peer string, containing priority information *
     *
     * @param shardGroup
     * @return
     */
    public List<String> getPartitionPeers(ShardGroup shardGroup) {
        List<String> peers = new ArrayList<>();
        final int decayPriorityGap = 10;
        int priority = 100;
        if (shardGroup != null) {
            for (Shard shard : shardGroup.getShards()) {
                Store store = getStore(shard.getStoreId());
                if (store != null && !store.getRaftAddress().isEmpty()) {
                    String peer = store.getRaftAddress() + "::" + priority;
                    if (shard.getRole() == Metapb.ShardRole.Learner) {
                        peer += "/learner";
                    }
                    peers.add(peer);
                    final int gap = Math.max(decayPriorityGap, (priority / 5));
                    priority = Math.max(ElectionPriority.MinValue, (priority - gap));
                }
            }
        }

        return peers;
    }

    public List<String> shards2Peers(List<Metapb.Shard> shards) {
        List<String> peers = new ArrayList<>();
        shards.forEach(s -> {
            peers.add(getStore(s.getStoreId()).getRaftAddress());
        });
        return peers;
    }

    /**
     * Whether it is a local store
     *
     * @param store
     * @return
     */
    public boolean isLocalStore(Store store) {
        return storeMetadata.getStore().getId() == store.getId();
    }

    public PartitionRole getLocalRoleFromShard(Partition partition) {
        return partition.isLeader() ? PartitionRole.LEADER : PartitionRole.FOLLOWER;
    }

    /**
     * Modify partition role
     */
    public Partition changeLeader(Partition pt, List<Metapb.Shard> shards, long term) {
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            Partition partition = findPartition(pt.getGraphName(), pt.getId());
            if (partition != null) {
                // partition.setShardsList(shards);
                partition.setVersion(term);
                savePartition(partition, true);
            }
            return partition;
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * According to the raft peers list, rebuild shardList
     */
    public Partition changeShards(Partition pt, List<Metapb.Shard> shards) {
        Lock writeLock = readWriteLock.writeLock();
        writeLock.lock();
        try {
            Partition partition = findPartition(pt.getGraphName(), pt.getId());
            if (partition != null) {
                // partition.setShardsList(shards);
                // partition.setConfVer(partition.getConfVer() + 1);
                savePartition(partition, true);
            }
            return partition;
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Split partition object
     */
    public List<Metapb.Partition> updatePartitionToPD(List<Metapb.Partition> partitions) throws
                                                                                         PDException {
        // Update local partition information, as well as cache information
        return pdProvider.updatePartition(partitions);
    }

    /**
     * According to raft address to find Store
     */
    public Store getStoreByRaftEndpoint(ShardGroup group, String endpoint) {
        final Store[] result = {new Store()};
        group.getShards().forEach((shard) -> {
            Store store = getStore(shard.getStoreId());
            if (store != null && store.getRaftAddress().equalsIgnoreCase(endpoint)) {
                result[0] = store;
            }
        });
        return result[0];
    }

    /**
     * According to raft address to find Store, checked against PD's current shard group.
     * A Store rebuilt with an empty disk at the same raft address registers under a new id,
     * so the id held locally for that address may no longer be in PD's group; use PD's id then.
     */
    public Store getStoreByRaftEndpoint(ShardGroup group, Metapb.ShardGroup pdGroup,
                                        String endpoint) {
        Store store = getStoreByRaftEndpoint(group, endpoint);
        if (pdGroup == null ||
            pdGroup.getShardsList().stream().anyMatch(s -> s.getStoreId() == store.getId())) {
            return store;
        }
        Long pdStoreId = shardIdsByEndpoint(pdGroup.getShardsList()).get(endpoint.toLowerCase());
        if (pdStoreId == null) {
            return store;
        }
        log.info("Raft {} endpoint {} is store {} locally but {} in PD, using PD",
                 pdGroup.getId(), endpoint, store.getId(), pdStoreId);
        return getStore(pdStoreId);
    }

    /**
     * Raft address (lower case) to store id, for the shards whose store PD can still resolve
     */
    public Map<String, Long> shardIdsByEndpoint(List<Metapb.Shard> shards) {
        Map<String, Long> result = new HashMap<>();
        for (Metapb.Shard shard : shards) {
            Store store = getStore(shard.getStoreId());
            if (store != null && !store.getRaftAddress().isEmpty()) {
                result.put(store.getRaftAddress().toLowerCase(), shard.getStoreId());
            }
        }
        return result;
    }

    public Shard getShardByEndpoint(ShardGroup group, String endpoint) {
        List<Shard> shards = group.getShards();
        for (Shard shard : shards) {
            Store store = getStore(shard.getStoreId());
            if (store != null && store.getRaftAddress().equalsIgnoreCase(endpoint)) {
                return shard;
            }
        }
        return new Shard();
    }

    /**
     * raft storage path
     *
     * @param groupId
     * @return location/raft/groupId/
     */
    public String getRaftDataPath(int groupId) {
        String location = storeMetadata.getPartitionRaftLocation(groupId);
        location = Paths.get(location,
                             HgStoreEngineOptions.Raft_Path_Prefix,
                             String.format("%05d", groupId)).toAbsolutePath().toString();
        return location;
    }

    /**
     * raft snapshot path should be on the same disk as the db, convenient for hard link
     *
     * @param groupId raft group id
     * @return location/snapshot/0000x/
     */
    public String getRaftSnapShotPath(int groupId) {
        String dbName = BusinessHandlerImpl.getDbName(groupId);
        String location = storeMetadata.getPartitionStoreLocation(groupId, dbName);
        location = Paths.get(location,
                             HgStoreEngineOptions.Raft_Path_Prefix,
                             dbName).toAbsolutePath().toString();
        return location;
    }

    /**
     * db storage path
     *
     * @return location/db
     */
    public String getDbDataPath(int partitionId, String dbName) {
        String location = storeMetadata.getPartitionStoreLocation(partitionId, dbName);
        location = Paths.get(location,
                             HgStoreEngineOptions.DB_Path_Prefix).toAbsolutePath().toString();
        return location;
    }

    /**
     * DB storage path
     *
     * @return location/db
     */
    public String getDbDataPath(int partitionId) {
        String dbName = BusinessHandlerImpl.getDbName(partitionId);
        return getDbDataPath(partitionId, dbName);
    }

    public void reportTask(MetaTask.Task task) {
        try {
            pdProvider.reportTask(task);
        } catch (Exception e) {
            LOG.error("reportTask exception {}, {}", e, task);
        }
    }

    /**
     * Modify the state of the partition state
     */
    public List<Metapb.Partition> changePartitionToOnLine(List<Metapb.Partition> partitions) {
        List<Metapb.Partition> newPartitions = new ArrayList<>();
        partitions.forEach(e -> {
            newPartitions.add(e.toBuilder().setState(Metapb.PartitionState.PState_Normal).build());
        });
        return newPartitions;
    }

    public PartitionMetaStoreWrapper getWrapper() {
        return wrapper;
    }

    public void setCmdClient(HgCmdClient client) {
        this.cmdClient = client;
    }

    public UpdatePartitionResponse updateState(Metapb.Partition partition,
                                               Metapb.PartitionState state) {
        // During partition splitting, actively need to find leader for information synchronization
        UpdatePartitionRequest request = new UpdatePartitionRequest();
        request.setWorkState(state);
        request.setPartitionId(partition.getId());
        request.setGraphName(partition.getGraphName());
        return cmdClient.raftUpdatePartition(request);
    }

    public UpdatePartitionResponse updateRange(Metapb.Partition partition, int startKey,
                                               int endKey) {
        // During partition splitting, actively need to find leader for information synchronization
        UpdatePartitionRequest request = new UpdatePartitionRequest();
        request.setStartKey(startKey);
        request.setEndKey(endKey);
        request.setPartitionId(partition.getId());
        request.setGraphName(partition.getGraphName());
        return cmdClient.raftUpdatePartition(request);
    }

    public List<Integer> getPartitionIds(String graph) {
        List<Integer> ids = new ArrayList<>();
        if (partitions.containsKey(graph)) {
            partitions.get(graph).forEach((k, v) -> {
                ids.add(k);
            });
        }
        return ids;
    }

}
