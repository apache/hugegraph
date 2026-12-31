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

package org.apache.hugegraph.pd;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.commons.lang3.StringUtils;
import org.apache.hugegraph.pd.common.KVPair;
import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.config.PDConfig;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.pd.grpc.Metapb.GraphMode;
import org.apache.hugegraph.pd.grpc.Metapb.GraphModeReason;
import org.apache.hugegraph.pd.grpc.Metapb.GraphState;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.apache.hugegraph.pd.grpc.Pdpb.CacheResponse;
import org.apache.hugegraph.pd.grpc.pulse.ConfChangeType;
import org.apache.hugegraph.pd.meta.MetadataFactory;
import org.apache.hugegraph.pd.meta.MetadataKeyHelper;
import org.apache.hugegraph.pd.meta.StoreInfoMeta;
import org.apache.hugegraph.pd.meta.TaskInfoMeta;
import org.apache.hugegraph.pd.raft.RaftEngine;

import com.google.gson.Gson;

import lombok.extern.slf4j.Slf4j;

/**
 * Hg Store registration and keep-alive management
 */
@Slf4j
public class StoreNodeService {

    private static final Long STORE_HEART_BEAT_INTERVAL = 30000L;
    private final RaftEngine raft = RaftEngine.getInstance();
    private List<StoreStatusListener> statusListeners;
    private List<ShardGroupStatusListener> shardGroupStatusListeners;
    private StoreInfoMeta storeInfoMeta;
    private TaskInfoMeta taskInfoMeta;
    private Random random = new Random(System.currentTimeMillis());
    private KvService kvService;
    private ConfigService configService;
    private PDConfig pdConfig;
    private PartitionService partitionService;
    private Runnable quotaChecker = () -> {
        try {
            getQuota();
        } catch (Exception e) {
            log.error(
                    "obtaining and sending graph space quota information with error: ",
                    e);
        }
    };
    private volatile Metapb.ClusterStats clusterStats;

    public StoreNodeService(PDConfig config) {
        this.pdConfig = config;
        storeInfoMeta = MetadataFactory.newStoreInfoMeta(pdConfig);
        taskInfoMeta = MetadataFactory.newTaskInfoMeta(pdConfig);
        shardGroupStatusListeners = Collections.synchronizedList(new ArrayList<>());
        statusListeners = Collections.synchronizedList(new ArrayList<StoreStatusListener>());
        clusterStats = Metapb.ClusterStats.newBuilder()
                                          .setState(Metapb.ClusterState.Cluster_Not_Ready)
                                          .setTimestamp(System.currentTimeMillis())
                                          .build();
        kvService = new KvService(pdConfig);
        configService = new ConfigService(pdConfig);
    }

    public void init(PartitionService partitionService) {
        this.partitionService = partitionService;
        partitionService.addStatusListener(new PartitionStatusListener() {
            @Override
            public void onPartitionChanged(Metapb.Partition old, Metapb.Partition partition) {
                if (old != null && old.getState() != partition.getState()) {
                    try {
                        Metapb.PartitionState state = Metapb.PartitionState.PState_Normal;
                        for (Metapb.ShardGroup group : getShardGroups()) {
                            if (group.getState().getNumber() > state.getNumber()) {
                                state = group.getState();
                            }
                        }
                        updateClusterStatus(state);
                    } catch (PDException e) {
                        log.error("onPartitionChanged exception: ", e);
                    }
                }
            }

            @Override
            public void onPartitionRemoved(Metapb.Partition partition) {

            }
        });
    }

    /**
     * Whether the cluster is ready or not
     *
     * @return
     */
    public boolean isOK() {
        return this.clusterStats.getState().getNumber() <
               Metapb.ClusterState.Cluster_Offline.getNumber();
    }

    /**
     * Store registration, record the IP address of the Store, and the first registration needs
     * to generate a store_ID
     *
     * @param store
     */
    public synchronized Metapb.Store register(Metapb.Store store) throws PDException {
        if (store.getId() == 0) {
            // Initial registration, generate a new ID, and ensure that the ID is not duplicated.
            store = newStoreNode(store);
        }

        if (!storeInfoMeta.storeExists(store.getId())) {
            log.error("Store id {} does not belong to this PD, address = {}", store.getId(),
                      store.getAddress());
            // storeId does not exist, an exception is thrown
            throw new PDException(Pdpb.ErrorType.STORE_ID_NOT_EXIST_VALUE,
                                  String.format("Store id %d doest not exist.", store.getId()));
        }

        // If the store status is Tombstone, the registration is denied.
        Metapb.Store lastStore = storeInfoMeta.getStore(store.getId());
        if (lastStore.getState() == Metapb.StoreState.Tombstone) {
            log.error("Store id {} has been removed, Please reinitialize, address = {}",
                      store.getId(), store.getAddress());
            // storeId does not exist, an exception is thrown
            throw new PDException(Pdpb.ErrorType.STORE_HAS_BEEN_REMOVED_VALUE,
                                  String.format("Store id %d has been removed. %s", store.getId(),
                                                store.getAddress()));
        }

        // offline or up, or in the initial activation list, go live automatically
        // TODO: do not mark a re-registering Store Up before it has restored its partition engines
        // (HgStoreEngine.restoreLocalPartitionEngine); report a restoring state, or expose
        // restore-complete per shard group, so a rolling restart can wait on it. The Helm chart
        // (helm/hugegraph) production preset (values-cluster.yaml) keeps Store rollouts on
        // OnDelete with a manual /v1/shardGroups barrier between Pod deletions; the default
        // values use RollingUpdate. Restore-complete alone does not retire the barrier: a stopped
        // Store stays Up until its keep-alive entry expires, so keep the rollout checks until PD
        // also exposes liveness that tells stale membership apart.
        // https://github.com/apache/hugegraph/issues/3229
        Metapb.StoreState storeState = lastStore.getState();
        // Restarting an exiting Store must not cancel its persisted drain intent, including
        // when its address is still present in the bootstrap allowlist.
        if (storeState != Metapb.StoreState.Exiting) {
            if (storeState == Metapb.StoreState.Offline || storeState == Metapb.StoreState.Up
                || inInitialStoreList(store)) {
                storeState = Metapb.StoreState.Up;
            } else {
                storeState = Metapb.StoreState.Pending;
            }
        }

        store = Metapb.Store.newBuilder(lastStore)
                            .setAddress(store.getAddress())
                            .setRaftAddress(store.getRaftAddress())
                            .setDataVersion(store.getDataVersion())
                            .setDeployPath(store.getDeployPath())
                            .setVersion(store.getVersion())
                            .setDataPath(store.getDataPath())
                            .setState(storeState).setCores(store.getCores())
                            .clearLabels().addAllLabels(store.getLabelsList())
                            .setLastHeartbeat(System.currentTimeMillis()).build();

        long current = System.currentTimeMillis();
        boolean raftChanged = false;
        // On-line status Raft Address there has been a change
        if (!Objects.equals(lastStore.getRaftAddress(), store.getRaftAddress()) &&
            storeState == Metapb.StoreState.Up) {
            // If the time interval is too short and the raft changes, it is considered an
            // invalid store
            if (current - lastStore.getLastHeartbeat() < STORE_HEART_BEAT_INTERVAL * 0.8) {
                throw new PDException(Pdpb.ErrorType.STORE_PROHIBIT_DUPLICATE_VALUE,
                                      String.format("Store id %d may be duplicate. addr: %s",
                                                    store.getId(), store.getAddress()));
            } else if (current - lastStore.getLastHeartbeat() > STORE_HEART_BEAT_INTERVAL * 1.2) {
                // It is considered that a change has occurred
                raftChanged = true;
            } else {
                // Wait for the next registration
                return Metapb.Store.newBuilder(store).setId(0L).build();
            }
        }

        // Store information
        storeInfoMeta.updateStore(store);
        if (storeState == Metapb.StoreState.Up) {
            // Update the store active status
            storeInfoMeta.keepStoreAlive(store);
            onStoreStatusChanged(store, Metapb.StoreState.Offline, Metapb.StoreState.Up);
            checkStoreStatus();
        } else if (storeState == Metapb.StoreState.Exiting) {
            storeInfoMeta.keepStoreAlive(store);
        }

        // Wait for the store information to be saved before sending the changes
        if (raftChanged) {
            onStoreRaftAddressChanged(store);
        }

        log.info("Store register, id = {} {}", store.getId(), store);
        return store;
    }

    private boolean inInitialStoreList(Metapb.Store store) {
        return this.pdConfig.getInitialStoreMap().containsKey(store.getAddress());
    }

    /**
     * Creates a new store object
     *
     * @param store
     * @return
     * @throws PDException
     */
    private synchronized Metapb.Store newStoreNode(Metapb.Store store) throws PDException {
        long id = random.nextLong() & Long.MAX_VALUE;
        while (id == 0 || storeInfoMeta.storeExists(id)) {
            id = random.nextLong() & Long.MAX_VALUE;
        }
        store = Metapb.Store.newBuilder(store)
                            .setId(id)
                            .setState(Metapb.StoreState.Pending)
                            .setStartTimestamp(System.currentTimeMillis()).build();
        storeInfoMeta.updateStore(store);
        return store;
    }

    /**
     * Returns Store information based on store_id
     *
     * @param id
     * @return
     * @throws PDException
     */
    public Metapb.Store getStore(long id) throws PDException {
        Metapb.Store store = storeInfoMeta.getStore(id);
        if (store == null) {
            throw new PDException(Pdpb.ErrorType.STORE_ID_NOT_EXIST_VALUE,
                                  String.format("Store id %x doest not exist.", id));
        }
        return store;
    }

    /**
     * Update the store information, detect the change of store status, and notify Hugestore
     */
    public Metapb.Store updateStore(Metapb.Store store) throws PDException {
        return updateStore(store, Collections.emptySet());
    }

    public Metapb.Store updateStore(Metapb.Store store,
                                    Set<Integer> submittedGroups) throws PDException {
        Metapb.Store lastStore;
        boolean stateChanged;
        synchronized (this) {
            log.info("updateStore storeId: {}, address: {}, state: {}", store.getId(),
                     store.getAddress(), store.getState());
            lastStore = storeInfoMeta.getStore(store.getId());
            if (lastStore == null) {
                return null;
            }
            boolean requestedDrain = store.getState() == Metapb.StoreState.Exiting;
            Metapb.Store.Builder builder =
                    Metapb.Store.newBuilder(lastStore).clearLabels().clearStats();
            store = builder.mergeFrom(store).build();
            // Tombstone is terminal for this Store identity, as in registration and
            // heartbeat handling. A deferred retirement notification must not race a
            // management request that revives the same identity.
            if (lastStore.getState() == Metapb.StoreState.Tombstone &&
                store.getState() != Metapb.StoreState.Tombstone) {
                throw new PDException(Pdpb.ErrorType.STORE_HAS_BEEN_REMOVED_VALUE,
                                      String.format("Store id %d has been removed.", store.getId()));
            }
            if (store.getState() == Metapb.StoreState.Exiting &&
                lastStore.getState() != Metapb.StoreState.Exiting && !checkStoreCanOffline(store)) {
                throw new PDException(Pdpb.ErrorType.LESS_ACTIVE_STORE_VALUE,
                                      "Cannot begin drain without current voting quorum and enough " +
                                      "eligible destination Stores for the configured replicas");
            }
            if (store.getState() == Metapb.StoreState.Tombstone &&
                lastStore.getState() != Metapb.StoreState.Tombstone &&
                !getShardGroupsByStore(store.getId()).isEmpty()) {
                long sourceId = store.getId();
                long destinations = getPlacementStores().stream()
                                                        .filter(s -> s.getId() != sourceId).count();
                requirePlacementCapacity(Math.toIntExact(destinations), false);
            }

            storeInfoMeta.updateStore(store);
            stateChanged = store.getState() != Metapb.StoreState.Unknown &&
                           store.getState() != lastStore.getState();
            // A previous attempt can persist Exiting before capacity checks fail. Repeating
            // the same intent must resume the remaining groups after capacity is restored.
            if (requestedDrain) {
                List<Metapb.Store> activeStores = this.getActiveStores();
                Map<Long, Metapb.Store> storeMap = new HashMap<>();
                activeStores.forEach(s -> {
                    storeMap.put(s.getId(), s);
                });
                // If the store is offline, delete it directly from active, and if the store is
                // online, temporarily delete it from active, and then delete it when the status
                // is set to Tombstone
                if (!storeMap.containsKey(store.getId())) {
                    log.info("updateStore removeActiveStores store {}", store.getId());
                    storeInfoMeta.removeActiveStore(store);
                }
                storeTurnoff(store, submittedGroups);
            } else if (stateChanged) {
                if (store.getState() == Metapb.StoreState.Offline) {
                    // Monitor that the store has gone offline and is removed from the active
                    storeInfoMeta.removeActiveStore(store);
                } else if (store.getState() == Metapb.StoreState.Tombstone) {
                    // When the status changes, the store is shut down, the shardGroup is modified,
                    // and the replica is migrated
                    log.info("updateStore removeActiveStores store {}", store.getId());
                    storeInfoMeta.removeActiveStore(store);
                    // Storage goes offline
                    storeTurnoff(store);
                } else if (store.getState() == Metapb.StoreState.Up) {
                    storeInfoMeta.keepStoreAlive(store);
                    checkStoreStatus();
                }
            }
        }
        // Tombstone listeners enter synchronized PartitionService methods. Never call
        // them with this monitor held: placement takes PartitionService before this.
        if (stateChanged) {
            onStoreStatusChanged(lastStore, lastStore.getState(), store.getState());
        }
        return store;
    }

    /**
     * The shard of the shardGroup is reassigned
     *
     * @param store
     * @throws PDException
     */
    public synchronized void storeTurnoff(Metapb.Store store) throws PDException {
        storeTurnoff(store, Collections.emptySet());
    }

    public synchronized void storeTurnoff(Metapb.Store store,
                                          Set<Integer> submittedGroups)
            throws PDException {
        // Traverse ShardGroup,redistribution
        for (Metapb.ShardGroup group : getShardGroupsByStore(store.getId())) {
            // PDService can submit a capacity-aware migration before persisting
            // Exiting. Keep that accepted destination authoritative instead of
            // immediately issuing a second, independently planned change.
            if (submittedGroups.contains(group.getId())) {
                log.info("Skip duplicate drain submission for shard group {}",
                         group.getId());
                continue;
            }
            Metapb.ShardGroup.Builder builder = Metapb.ShardGroup.newBuilder(group);
            builder.clearShards();
            group.getShardsList().forEach(shard -> {
                if (shard.getStoreId() != store.getId()) {
                    builder.addShards(shard);
                }
            });
            reallocShards(builder.build());
        }
    }

    /**
     * Returns stores information based on the graph name, and if graphName is empty, all store
     * information is returned
     *
     * @throws PDException
     */
    public List<Metapb.Store> getStores() throws PDException {
        return storeInfoMeta.getStores(null);
    }

    public List<Metapb.Store> getStores(String graphName) throws PDException {
        return storeInfoMeta.getStores(graphName);
    }

    public List<Metapb.Store> getStoreStatus(boolean isActive) throws PDException {
        return storeInfoMeta.getStoreStatus(isActive);
    }

    public List<Metapb.ShardGroup> getShardGroups() throws PDException {
        return storeInfoMeta.getShardGroups();
    }

    public Metapb.ShardGroup getShardGroup(int groupId) throws PDException {
        return storeInfoMeta.getShardGroup(groupId);
    }

    public List<Metapb.Shard> getShardList(int groupId) throws PDException {
        var shardGroup = getShardGroup(groupId);
        if (shardGroup != null) {
            return shardGroup.getShardsList();
        }
        return new ArrayList<>();
    }

    public List<Metapb.ShardGroup> getShardGroupsByStore(long storeId) throws PDException {
        List<Metapb.ShardGroup> shardGroups = new ArrayList<>();
        storeInfoMeta.getShardGroups().forEach(shardGroup -> {
            shardGroup.getShardsList().forEach(shard -> {
                if (shard.getStoreId() == storeId) {
                    shardGroups.add(shardGroup);
                }
            });
        });
        return shardGroups;
    }

    /**
     * Returns the active store
     *
     * @param graphName
     * @return
     * @throws PDException
     */
    public List<Metapb.Store> getActiveStores(String graphName) throws PDException {
        return storeInfoMeta.getActiveStores(graphName);
    }

    public List<Metapb.Store> getActiveStores() throws PDException {
        return storeInfoMeta.getActiveStores();
    }

    /**
     * Return live Stores that may receive new replicas. The TTL entry records liveness and can
     * still contain an older Up state after a Store starts exiting, so consult Store metadata.
     */
    public List<Metapb.Store> getPlacementStores() throws PDException {
        List<Metapb.Store> stores = new ArrayList<>();
        for (Metapb.Store activeStore : storeInfoMeta.getActiveStores()) {
            Metapb.Store store = storeInfoMeta.getStore(activeStore.getId());
            if (store != null && store.getState() == Metapb.StoreState.Up) {
                stores.add(store);
            }
        }
        return stores;
    }

    public List<Metapb.Store> getTombStores() throws PDException {
        List<Metapb.Store> stores = new ArrayList<>();
        for (Metapb.Store store : this.getStores()) {
            if (store.getState() == Metapb.StoreState.Tombstone) {
                stores.add(store);
            }
        }
        return stores;
    }

    public long removeStore(Long storeId) throws PDException {
        return storeInfoMeta.removeStore(storeId);
    }

    /**
     * todo : New logic
     * Assign a store to the partition and decide how many peers to allocate according to the
     * configuration of the graph
     * After allocating all the shards, save the ShardGroup object (store does not change, only
     * executes once)
     */
    public synchronized List<Metapb.Shard> allocShards(Metapb.Graph graph, int partId) throws
                                                                                       PDException {
        // Multiple graphs share raft grouping, so assigning shard only depends on partitionId.
        // The number of partitions can be set based on the size of the data, but the total
        // number cannot exceed the number of raft groups
        if (storeInfoMeta.getShardGroup(partId) == null) {
            // Get active store key
            List<Metapb.Store> stores = getPlacementStores();

            if (stores.size() == 0) {
                throw new PDException(Pdpb.ErrorType.NO_ACTIVE_STORE_VALUE,
                                      "There is no any online store");
            }

            int shardCount = requirePlacementCapacity(stores.size(), getShardGroups().isEmpty());

            // All ShardGroups are created at one time to ensure that the initial groupIDs are
            // orderly and easy for humans to read
            for (int groupId = 0; groupId < pdConfig.getConfigService().getPartitionCount();
                 groupId++) {
                if (storeInfoMeta.getShardGroup(groupId) != null) {
                    continue;
                }
                int storeIdx = groupId % stores.size();  // Assignment rules, simplified to modulo
                List<Metapb.Shard> shards = new ArrayList<>();
                for (int i = 0; i < shardCount; i++) {
                    Metapb.Shard shard =
                            Metapb.Shard.newBuilder().setStoreId(stores.get(storeIdx).getId())
                                        .setRole(i == 0 ? Metapb.ShardRole.Leader :
                                                 Metapb.ShardRole.Follower) //
                                        .build();
                    shards.add(shard);
                    storeIdx = (storeIdx + 1) >= stores.size() ? 0 : ++storeIdx; // Sequential
                }

                Metapb.ShardGroup group = Metapb.ShardGroup.newBuilder()
                                                           .setId(groupId)
                                                           .setState(
                                                                   Metapb.PartitionState.PState_Normal)
                                                           .addAllShards(shards).build();

                // new group
                storeInfoMeta.updateShardGroup(group);
                partitionService.updateShardGroupCache(group);
                onShardGroupStatusChanged(null, group);
                log.info("alloc shard group: id {}", groupId);
            }
        }
        return storeInfoMeta.getShardGroup(partId).getShardsList();
    }

    /**
     * Based on the shard_count of the graph, reallocate shards
     * Send change shard
     */
    public synchronized List<Metapb.Shard> reallocShards(Metapb.ShardGroup shardGroup) throws
                                                                                       PDException {
        List<Metapb.Store> stores = getPlacementStores();

        if (stores.size() == 0) {
            throw new PDException(Pdpb.ErrorType.NO_ACTIVE_STORE_VALUE,
                                  "There is no any online store");
        }

        int shardCount = requirePlacementCapacity(stores.size(), false);

        List<Metapb.Shard> shards = new ArrayList<>();
        shards.addAll(shardGroup.getShardsList());

        if (shardCount > shards.size()) {
            // Need to add shards
            log.info("reallocShards ShardGroup {}, add shards from {} to {}",
                     shardGroup.getId(), shards.size(), shardCount);
            int storeIdx = (int) shardGroup.getId() % stores.size();
            for (int addCount = shardCount - shards.size(); addCount > 0; ) {
                // Check if it already exists
                if (!isStoreInShards(shards, stores.get(storeIdx).getId())) {
                    Metapb.Shard shard = Metapb.Shard.newBuilder()
                                                     .setStoreId(stores.get(storeIdx).getId())
                                                     .build();
                    shards.add(shard);
                    addCount--;
                }
                storeIdx = (storeIdx + 1) >= stores.size() ? 0 : ++storeIdx;
            }
        } else if (shardCount < shards.size()) {
            // Need to reduce shard
            log.info("reallocShards ShardGroup {}, remove shards from {} to {}",
                     shardGroup.getId(), shards.size(), shardCount);

            int subCount = shards.size() - shardCount;
            Iterator<Metapb.Shard> iterator = shards.iterator();
            while (iterator.hasNext() && subCount > 0) {
                if (iterator.next().getRole() != Metapb.ShardRole.Leader) {
                    iterator.remove();
                    subCount--;
                }
            }
        } else {
            return shards;
        }

        Metapb.ShardGroup group = Metapb.ShardGroup.newBuilder(shardGroup)
                                                   .clearShards()
                                                   .addAllShards(shards).build();
        storeInfoMeta.updateShardGroup(group);
        partitionService.updateShardGroupCache(group);
        // change shard group
        // onShardGroupStatusChanged(shardGroup, group);

        var partitions = partitionService.getPartitionById(shardGroup.getId());
        if (partitions.size() > 0) {
            // send one message, change shard is regardless with partition/graph
            partitionService.fireChangeShard(partitions.get(0), shards,
                                             ConfChangeType.CONF_CHANGE_TYPE_ADJUST);
        }

        log.info("reallocShards ShardGroup {}, shards: {}", group.getId(), group.getShardsList());
        return shards;
    }

    private int requirePlacementCapacity(int eligibleCount, boolean bootstrap) throws PDException {
        int shardCount = pdConfig.getPartition().getShardCount();
        if (shardCount < 1 || shardCount % 2 == 0) {
            throw new PDException(Pdpb.ErrorType.SET_CONFIG_SHARD_COUNT_ERROR_VALUE,
                                  "Configured shard count must be a positive odd number");
        }
        int minimum = Math.max(shardCount, pdConfig.getMinStoreCount());
        if (bootstrap) {
            minimum = Math.max(minimum, pdConfig.getInitialStoreCount());
        }
        if (eligibleCount < minimum) {
            throw new PDException(Pdpb.ErrorType.LESS_ACTIVE_STORE_VALUE,
                                  String.format("Cannot place %s voting replicas on %s eligible " +
                                                "Stores; required count is %s%s", shardCount,
                                                eligibleCount, minimum,
                                                bootstrap ? " during bootstrap" : ""));
        }
        return shardCount;
    }

    /**
     * Submit (partition ID, split count) pairs and return the total requested count.
     */
    public int splitShardGroups(List<KVPair<Integer, Integer>> groups) throws PDException {
        // Match placement's lock order and keep the capacity check atomic with submission.
        synchronized (partitionService) {
            synchronized (this) {
                int sum = groups.stream().mapToInt(KVPair::getValue).sum();
                int capacity = getActiveStores().size() * pdConfig.getPartition().getMaxShardsPerStore();
                if (sum > capacity) {
                    throw new PDException(Pdpb.ErrorType.Too_Many_Partitions_Per_Store_VALUE,
                                          "can't satisfy target shard group count");
                }
                partitionService.splitPartition(groups);
                return sum;
            }
        }
    }

    /**
     * Alloc shard group, prepare for the split
     *
     * @param
     * @return true
     * @throws PDException
     */
    private boolean isStoreInShards(List<Metapb.Shard> shards, long storeId) {
        AtomicBoolean exist = new AtomicBoolean(false);
        shards.forEach(s -> {
            if (s.getStoreId() == storeId) {
                exist.set(true);
            }
        });
        return exist.get();
    }

    /**
     * update shard group and cache.
     * send shard group change message.
     *
     * @param groupId     : shard group
     * @param shards      : shard lists
     * @param version:    term version, ignored if less than 0
     * @param confVersion : conf version, ignored if less than 0
     * @return
     */
    public synchronized Metapb.ShardGroup updateShardGroup(int groupId, List<Metapb.Shard> shards,
                                                           long version, long confVersion) throws
                                                                                           PDException {
        Metapb.ShardGroup group = this.storeInfoMeta.getShardGroup(groupId);

        if (group == null) {
            return null;
        }

        var builder = Metapb.ShardGroup.newBuilder(group);
        if (version >= 0) {
            builder.setVersion(version);
        }

        if (confVersion >= 0) {
            builder.setConfVer(confVersion);
        }

        var newGroup = builder.clearShards().addAllShards(shards).build();

        storeInfoMeta.updateShardGroup(newGroup);
        partitionService.updateShardGroupCache(newGroup);
        onShardGroupStatusChanged(group, newGroup);
        log.info("Raft {} updateShardGroup {}", groupId, newGroup);
        return group;
    }

    /**
     * Notify the Store to rebuild the shard group
     *
     * @param groupId raft group id
     * @param shards  shard list: If it is empty, delete the corresponding one partition engine
     */
    public void shardGroupOp(int groupId, List<Metapb.Shard> shards) throws PDException {

        var shardGroup = getShardGroup(groupId);

        if (shardGroup == null) {
            return;
        }

        var newGroup = shardGroup.toBuilder().clearShards().addAllShards(shards).build();
        if (shards.size() == 0) {
            var partitions = partitionService.getPartitionById(groupId);
            for (var partition : partitions) {
                partitionService.removePartition(partition.getGraphName(), groupId);
            }
            deleteShardGroup(groupId);
        }

        onShardGroupOp(newGroup);
    }

    /**
     * Delete shard group
     *
     * @param groupId shard group id
     */
    public synchronized void deleteShardGroup(int groupId) throws PDException {
        Metapb.ShardGroup group = this.storeInfoMeta.getShardGroup(groupId);
        if (group != null) {
            storeInfoMeta.deleteShardGroup(groupId);
        }

        onShardGroupStatusChanged(group, null);

        // Fix the number of partitions for the store. (Result from partition merge)
        var shardGroups = getShardGroups();
        if (shardGroups != null) {
            var count1 = pdConfig.getConfigService().getPDConfig().getPartitionCount();
            var maxGroupId =
                    getShardGroups().stream().map(Metapb.ShardGroup::getId).max(Integer::compareTo);
            if (maxGroupId.get() < count1) {
                pdConfig.getConfigService().setPartitionCount(maxGroupId.get() + 1);
            }
        }
    }

    public synchronized void updateShardGroupState(int groupId, Metapb.PartitionState state) throws
                                                                                             PDException {
        Metapb.ShardGroup shardGroup = storeInfoMeta.getShardGroup(groupId);

        if (state != shardGroup.getState()) {
            var newShardGroup = shardGroup.toBuilder().setState(state).build();
            storeInfoMeta.updateShardGroup(newShardGroup);
            partitionService.updateShardGroupCache(newShardGroup);

            log.debug("update shard group {} state: {}", groupId, state);

            // Check the status of the cluster
            // todo : A clearer definition of cluster status
            Metapb.PartitionState clusterState = state;
            for (Metapb.ShardGroup group : getShardGroups()) {
                if (group.getState().getNumber() > state.getNumber()) {
                    clusterState = group.getState();
                }
            }
            updateClusterStatus(clusterState);
        }
    }

    /**
     * Receive the heartbeat of the Store
     *
     * @param storeStats
     * @throws PDException
     */
    public synchronized Metapb.ClusterStats heartBeat(Metapb.StoreStats storeStats) throws PDException {
        this.storeInfoMeta.updateStoreStats(storeStats);
        Metapb.Store lastStore = this.getStore(storeStats.getStoreId());
        if (lastStore == null) {
            // store does not exist
            throw new PDException(Pdpb.ErrorType.STORE_ID_NOT_EXIST_VALUE,
                                  String.format("Store id %d does not exist.",
                                                storeStats.getStoreId()));
        }
        if (lastStore.getState() == Metapb.StoreState.Tombstone) {
            throw new PDException(Pdpb.ErrorType.STORE_HAS_BEEN_REMOVED_VALUE,
                                  String.format(
                                          "Store id %d is useless since it's state is Tombstone",
                                          storeStats.getStoreId()));
        }
        Metapb.Store nowStore;
        // If you are going to take the store offline
        if (lastStore.getState() == Metapb.StoreState.Exiting) {
            // TTL expiry only means the last heartbeat is stale, not that migration finished.
            // Require both the source and PD's group view to be empty before retiring it.
            if (storeStats.getPartitionCount() > 0 ||
                !getShardGroupsByStore(storeStats.getStoreId()).isEmpty()) {
                nowStore = Metapb.Store.newBuilder(lastStore)
                                       .setStats(storeStats)
                                       .setLastHeartbeat(System.currentTimeMillis())
                                       .setState(Metapb.StoreState.Exiting).build();
                this.storeInfoMeta.updateStore(nowStore);
                this.storeInfoMeta.keepStoreAlive(nowStore);
                return exitingHeartbeatStats();
            } else {
                nowStore = Metapb.Store.newBuilder(lastStore)
                                       .setStats(storeStats)
                                       .setLastHeartbeat(System.currentTimeMillis())
                                       .setState(Metapb.StoreState.Tombstone).build();
                this.storeInfoMeta.updateStore(nowStore);
                storeInfoMeta.removeActiveStore(nowStore);
                return exitingHeartbeatStats();
            }
        }

        if (lastStore.getState() == Metapb.StoreState.Pending) {
            nowStore = Metapb.Store.newBuilder(lastStore)
                                   .setStats(storeStats)
                                   .setLastHeartbeat(System.currentTimeMillis())
                                   .setState(Metapb.StoreState.Pending).build();
            this.storeInfoMeta.updateStore(nowStore);
            return this.clusterStats;
        } else {
            if (lastStore.getState() == Metapb.StoreState.Offline) {
                this.updateStore(
                        Metapb.Store.newBuilder(lastStore).setState(Metapb.StoreState.Up).build());
            }
            nowStore = Metapb.Store.newBuilder(lastStore)
                                   .setState(Metapb.StoreState.Up)
                                   .setStats(storeStats)
                                   .setLastHeartbeat(System.currentTimeMillis()).build();
            this.storeInfoMeta.updateStore(nowStore);
            this.storeInfoMeta.keepStoreAlive(nowStore);
            this.checkStoreStatus();
            return this.clusterStats;
        }
    }

    private Metapb.ClusterStats exitingHeartbeatStats() {
        // A live source can still serve during drain. A prior minority/learner warning is
        // not itself a voting-quorum decision. Preserve explicit Fault/Offline policies.
        if (this.clusterStats.getState() == Metapb.ClusterState.Cluster_Warn) {
            checkStoreStatus();
        }
        return this.clusterStats;
    }

    public synchronized Metapb.ClusterStats updateClusterStatus(Metapb.ClusterState state) {
        if (this.clusterStats.getState() != state) {
            log.info("update cluster state: {}", state);
            this.clusterStats = clusterStats.toBuilder().setState(state).build();
        }
        return this.clusterStats;
    }

    public Metapb.ClusterStats updateClusterStatus(Metapb.PartitionState state) {
        Metapb.ClusterState cstate = Metapb.ClusterState.Cluster_OK;
        switch (state) {
            case PState_Normal:
                cstate = Metapb.ClusterState.Cluster_OK;
                break;
            case PState_Warn:
                cstate = Metapb.ClusterState.Cluster_Warn;
                break;
            case PState_Fault:
                cstate = Metapb.ClusterState.Cluster_Fault;
                break;
            case PState_Offline:
                cstate = Metapb.ClusterState.Cluster_Offline;
                break;
        }
        return updateClusterStatus(cstate);
    }

    public Metapb.ClusterStats getClusterStats() {
        return this.clusterStats;
    }

    // Store leases are replicated but clusterStats is local. A promoted follower
    // can otherwise report Not_Ready until the next Store heartbeat.
    synchronized void refreshClusterStatusAfterElection() {
        if (this.clusterStats.getState() == Metapb.ClusterState.Cluster_Not_Ready && this.raft.isLeader()) {
            checkStoreStatus(true);
        }
    }

    /**
     * Check the cluster health status
     * Empty clusters wait for bootstrap Stores. Existing groups require a strict majority of
     * known voters to be live; this hint is not a proof of the committed Raft configuration.
     */
    public synchronized void checkStoreStatus() {
        checkStoreStatus(false);
    }

    private void checkStoreStatus(boolean afterElection) {
        Metapb.ClusterStats.Builder builder = Metapb.ClusterStats.newBuilder()
                                                                 .setState(
                                                                         Metapb.ClusterState.Cluster_OK);
        try {
            List<Metapb.Store> activeStores = this.getActiveStores();
            List<Metapb.ShardGroup> groups = this.getShardGroups();
            if (afterElection) {
                // Bootstrap, maintenance and degraded groups still wait for normal Store reports.
                if (groups.isEmpty() ||
                    groups.stream().anyMatch(g -> g.getState() != Metapb.PartitionState.PState_Normal) ||
                    taskInfoMeta.hasSplitTaskDoing() || taskInfoMeta.hasMoveTaskDoing()) {
                    return;
                }
                // Replaying a lease starts its local TTL again. Count only heartbeats
                // that are still fresh according to the timestamp persisted by PD.
                long now = System.currentTimeMillis();
                long ttl = TimeUnit.SECONDS.toMillis(this.pdConfig.getStore().getKeepAliveTimeout());
                activeStores = activeStores.stream().filter(store -> {
                    long last = store.getLastHeartbeat();
                    return last > 0 && last <= now && now - last < ttl;
                }).toList();
            }
            if (groups.isEmpty()) {
                requirePlacementCapacity(getPlacementStores().size(), true);
            }
            Set<Long> activeIds = new HashSet<>();
            activeStores.forEach(store -> activeIds.add(store.getId()));

            if (builder.getState() == Metapb.ClusterState.Cluster_OK) {
                for (Metapb.ShardGroup group : groups) {
                    if (!hasVotingQuorum(group, activeIds)) {
                        builder.setState(Metapb.ClusterState.Cluster_Not_Ready);
                        builder.setMessage(
                                "Cannot confirm a live voting majority, partitionId is " + group.getId());
                        break;
                    }
                }
            }

        } catch (PDException e) {
            log.error("StoreNodeService updateClusterStatus exception {}", e);
            if (afterElection) {
                return;
            }
            builder.setState(Metapb.ClusterState.Cluster_Not_Ready)
                   .setMessage(e.getMessage());
        }
        if (afterElection && !this.raft.isLeader()) {
            return;
        }
        this.clusterStats = builder.setTimestamp(System.currentTimeMillis()).build();
        if (this.clusterStats.getState() != Metapb.ClusterState.Cluster_OK) {
            log.error("The cluster is not ready, {}", this.clusterStats);
        }
    }

    private static boolean hasVotingQuorum(Metapb.ShardGroup group, Set<Long> activeIds) {
        Set<Long> seen = new HashSet<>();
        Set<Long> voters = new HashSet<>();
        for (Metapb.Shard shard : group.getShardsList()) {
            if (!seen.add(shard.getStoreId())) {
                return false;
            }
            if (shard.getRole() == Metapb.ShardRole.Leader ||
                shard.getRole() == Metapb.ShardRole.Follower) {
                voters.add(shard.getStoreId());
            } else if (shard.getRole() != Metapb.ShardRole.Learner &&
                       shard.getRole() != Metapb.ShardRole.None) {
                return false;
            }
        }
        long liveVoters = voters.stream().filter(activeIds::contains).count();
        return !voters.isEmpty() && liveVoters > voters.size() / 2;
    }

    public void addStatusListener(StoreStatusListener listener) {
        statusListeners.add(listener);
    }

    protected void onStoreRaftAddressChanged(Metapb.Store store) {
        log.info("onStoreRaftAddressChanged storeId = {}, new raft addr:", store.getId(),
                 store.getRaftAddress());
        statusListeners.forEach(e -> {
            e.onStoreRaftChanged(store);
        });
    }

    public void addShardGroupStatusListener(ShardGroupStatusListener listener) {
        shardGroupStatusListeners.add(listener);
    }

    protected void onStoreStatusChanged(Metapb.Store store, Metapb.StoreState old,
                                        Metapb.StoreState stats) {
        log.info("onStoreStatusChanged storeId = {} from {} to {}", store.getId(), old, stats);
        List<StoreStatusListener> listeners;
        synchronized (statusListeners) {
            listeners = new ArrayList<>(statusListeners);
        }
        // Do not hold the listener-list monitor across callbacks either: register()
        // dispatches Up while holding this Store service's monitor.
        listeners.forEach(e -> {
            e.onStoreStatusChanged(store, old, stats);
        });
    }

    protected void onShardGroupStatusChanged(Metapb.ShardGroup group, Metapb.ShardGroup newGroup) {
        if (group == null && newGroup == null) {
            return;
        }

        var id = group == null ? newGroup.getId() : group.getId();
        log.info("onShardGroupStatusChanged, groupId: {}, from {} to {}", id, group, newGroup);
        shardGroupStatusListeners.forEach(e -> e.onShardListChanged(group, newGroup));
    }

    protected void onShardGroupOp(Metapb.ShardGroup shardGroup) {
        log.info("onShardGroupOp, group id: {}, shard group:{}", shardGroup.getId(), shardGroup);
        shardGroupStatusListeners.forEach(e -> e.onShardListOp(shardGroup));
    }

    /**
     * Check whether draining can begin while the source still serves its current replicas.
     * Final retirement needs the separate empty-engine/member checks in heartBeat.
     */
    public boolean checkStoreCanOffline(Metapb.Store currentStore) {
        try {
            long currentStoreId = currentStore.getId();
            List<Metapb.Store> activeStores = this.getActiveStores();
            Set<Long> activeIds = new HashSet<>();
            activeStores.forEach(store -> activeIds.add(store.getId()));
            long destinations = getPlacementStores().stream()
                                                    .filter(store -> store.getId() != currentStoreId).count();
            requirePlacementCapacity(Math.toIntExact(destinations), false);

            for (Metapb.ShardGroup group : this.getShardGroups()) {
                if (!hasVotingQuorum(group, activeIds)) {
                    return false;
                }
            }
        } catch (PDException e) {
            log.error("StoreNodeService checkStoreCanOffline exception {}", e);
            return false;
        }

        return true;
    }

    /**
     * Compaction on rocksdb on the store
     *
     * @param groupId
     * @param tableName
     * @return
     */
    public synchronized void shardGroupsDbCompaction(int groupId, String tableName) throws
                                                                                    PDException {

        // Notify all stores to compaction rocksdb
        partitionService.fireDbCompaction(groupId, tableName);
        // TODO How to deal with exceptions?
    }

    public Map getQuota() throws PDException {
        List<Metapb.Graph> graphs = partitionService.getGraphs();
        String delimiter = String.valueOf(MetadataKeyHelper.DELIMITER);
        HashMap<String, Long> storages = new HashMap<>();
        for (Metapb.GraphSpace space : configService.getGraphSpace("")) {
            storages.put(space.getName(), 0L);
        }
        for (Metapb.Graph g : graphs) {
            String graphName = g.getGraphName();
            String[] splits = graphName.split(delimiter);
            if (splits.length < 2) {
                continue;
            }
            String graphSpace = splits[0];
            storages.putIfAbsent(graphSpace, 0L);
            List<Metapb.Store> stores = getStores(graphName);
            long dataSize = 0;
            for (Metapb.Store store : stores) {
                List<Metapb.GraphStats> gss = store.getStats()
                                                   .getGraphStatsList();
                for (Metapb.GraphStats gs : gss) {
                    boolean nameEqual = graphName.equals(gs.getGraphName());
                    boolean roleEqual = Metapb.ShardRole.Leader.equals(
                            gs.getRole());
                    if (nameEqual && roleEqual) {
                        dataSize += gs.getApproximateSize();
                    }
                }
            }
            Long size = storages.get(graphSpace);
            size += dataSize;
            storages.put(graphSpace, size);

        }
        HashMap<String, Boolean> limits = new HashMap<>();
        for (Map.Entry<String, Long> item : storages.entrySet()) {
            String spaceName = item.getKey();
            long size = item.getValue();
            String value = kvService.get("HUGEGRAPH/" + this.pdConfig.getServerCluster() +
                                         "/GRAPHSPACE/CONF/" + spaceName);
            boolean limited = false;
            if (!StringUtils.isEmpty(value)) {
                HashMap config = new Gson().fromJson(value, HashMap.class);
                int limit = ((Double) config.get("storage_limit")).intValue();
                // Store statistics and PD graph-space usage are in KB; configuration is in GB.
                long limitKb = limit * 1024L * 1024L;
                limited = size > limitKb;
            }
            // Statistics must also advance when no Server config exists under the default cluster.
            try {
                if (configService.refreshGraphSpaceUsage(spaceName, size, partitionService) == null) {
                    continue;
                }
            } catch (PDException e) {
                log.error("Failed to update usage of graph space '{}'", spaceName, e);
            }
            limits.put(spaceName, limited);
        }
        GraphState.Builder stateBuilder = GraphState.newBuilder()
                                                    .setMode(GraphMode.ReadOnly)
                                                    .setReason(
                                                            GraphModeReason.Quota);
        for (Metapb.Graph g : graphs) {
            String graphName = g.getGraphName();
            String[] splits = graphName.split(delimiter);
            if (splits.length < 2) {
                continue;
            }
            String graphSpace = splits[0];
            if (!limits.containsKey(graphSpace)) {
                continue;
            }
            Metapb.GraphState gsOld = g.getGraphState();
            GraphMode gmOld = gsOld != null ? gsOld.getMode() : GraphMode.ReadWrite;
            GraphMode gmNew = limits.get(
                    graphSpace) ? GraphMode.ReadOnly : GraphMode.ReadWrite;
            if (gmOld == null || gmOld.getNumber() != gmNew.getNumber()) {
                stateBuilder.setMode(gmNew);
                if (gmNew.getNumber() == GraphMode.ReadOnly.getNumber()) {
                    stateBuilder.setReason(GraphModeReason.Quota);
                }
                GraphState gsNew = stateBuilder.build();
                Metapb.Graph newGraph = g.toBuilder().setGraphState(gsNew)
                                         .build();
                if (partitionService.updateGraphIfExists(newGraph) == null) {
                    continue;
                }
                statusListeners.forEach(listener -> {
                    listener.onGraphChange(newGraph, gsOld, gsNew);
                });
            }
        }

        return limits;
    }

    public Runnable getQuotaChecker() {
        return quotaChecker;
    }

    public TaskInfoMeta getTaskInfoMeta() {
        return taskInfoMeta;
    }

    public StoreInfoMeta getStoreInfoMeta() {
        return storeInfoMeta;
    }

    /**
     * Get the leader of the partition
     *
     * @param partition
     * @param initIdx
     * @return
     */
    public Metapb.Shard getLeader(Metapb.Partition partition, int initIdx) {
        Metapb.Shard leader = null;
        try {
            var shardGroup = this.getShardGroup(partition.getId());
            for (Metapb.Shard shard : shardGroup.getShardsList()) {
                if (shard.getRole() == Metapb.ShardRole.Leader) {
                    leader = shard;
                }
            }
        } catch (Exception e) {
            log.error("get leader error: group id:{}, error: {}",
                      partition.getId(), e.getMessage());
        }
        return leader;
    }

    public CacheResponse getCache() throws PDException {

        List<Metapb.Store> stores = getStores();
        List<Metapb.ShardGroup> groups = getShardGroups();
        List<Metapb.Graph> graphs = partitionService.getGraphs();
        CacheResponse cache = CacheResponse.newBuilder().addAllGraphs(graphs)
                                           .addAllShards(groups)
                                           .addAllStores(stores)
                                           .build();
        return cache;
    }
}
