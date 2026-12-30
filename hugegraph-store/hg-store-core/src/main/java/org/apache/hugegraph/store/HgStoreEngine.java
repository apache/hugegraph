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

package org.apache.hugegraph.store;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.commons.lang3.function.FailableConsumer;
import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.rocksdb.access.RocksDBFactory;
import org.apache.hugegraph.store.business.BusinessHandler;
import org.apache.hugegraph.store.business.BusinessHandlerImpl;
import org.apache.hugegraph.store.business.DataManager;
import org.apache.hugegraph.store.cmd.HgCmdClient;
import org.apache.hugegraph.store.cmd.HgCmdProcessor;
import org.apache.hugegraph.store.cmd.request.UpdatePartitionRequest;
import org.apache.hugegraph.store.cmd.response.UpdatePartitionResponse;
import org.apache.hugegraph.store.consts.PoolNames;
import org.apache.hugegraph.store.listener.PartitionChangedListener;
import org.apache.hugegraph.store.listener.StoreStateListener;
import org.apache.hugegraph.store.meta.Partition;
import org.apache.hugegraph.store.meta.PartitionManager;
import org.apache.hugegraph.store.meta.ShardGroup;
import org.apache.hugegraph.store.meta.Store;
import org.apache.hugegraph.store.metric.HgMetricService;
import org.apache.hugegraph.store.options.HgStoreEngineOptions;
import org.apache.hugegraph.store.options.JobOptions;
import org.apache.hugegraph.store.options.PartitionEngineOptions;
import org.apache.hugegraph.store.pd.DefaultPdProvider;
import org.apache.hugegraph.store.pd.FakePdServiceProvider;
import org.apache.hugegraph.store.pd.PdProvider;
import org.apache.hugegraph.store.processor.Processors;
import org.apache.hugegraph.store.raft.RaftClosure;
import org.apache.hugegraph.store.raft.RaftOperation;
import org.apache.hugegraph.store.util.ExecutorUtil;
import org.apache.hugegraph.store.util.HgRaftError;
import org.apache.hugegraph.store.util.Lifecycle;

import com.alipay.sofa.jraft.JRaftUtils;
import com.alipay.sofa.jraft.Node;
import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.conf.Configuration;
import com.alipay.sofa.jraft.core.NodeMetrics;
import com.alipay.sofa.jraft.entity.PeerId;
import com.alipay.sofa.jraft.option.RpcOptions;
import com.alipay.sofa.jraft.rpc.RaftRpcServerFactory;
import com.alipay.sofa.jraft.rpc.RpcServer;
import com.alipay.sofa.jraft.util.Endpoint;

import lombok.extern.slf4j.Slf4j;

/**
 * The core class of the storage engine, initializing PD client and raft client
 */
@Slf4j
public class HgStoreEngine implements Lifecycle<HgStoreEngineOptions>, StoreStateListener,
                                      PartitionChangedListener {

    private static final HgStoreEngine INSTANCE = new HgStoreEngine();
    private static final ConcurrentHashMap<Integer, EngineLocks> engineLocks =
            new ConcurrentHashMap<>();
    private static ThreadPoolExecutor uninterruptibleJobs;
    // Partition raft engines, key is GraphName_PartitionID
    private final Map<Integer, PartitionEngine> partitionEngines = new ConcurrentHashMap<>();
    private RpcServer rpcServer;
    private HgStoreEngineOptions options;
    private PdProvider pdProvider;
    private HgCmdClient hgCmdClient;
    private PartitionManager partitionManager;
    private HeartbeatService heartbeatService;
    private BusinessHandler businessHandler;
    private HgMetricService metricService;
    private DataManager dataManager;
    private final AtomicBoolean closing = new AtomicBoolean(false);

    private HgStoreEngine() {

    }

    private static final class EngineLocks {

        private final Object creation = new Object();
        // Destruction drains Raft callbacks, which may need the creation lock.
        private final Object maintenance = new Object();
    }

    private static EngineLocks locksFor(int groupId) {
        return engineLocks.computeIfAbsent(groupId, id -> new EngineLocks());
    }

    public static HgStoreEngine getInstance() {
        return INSTANCE;
    }

    public static ThreadPoolExecutor getUninterruptibleJobs() {
        return uninterruptibleJobs;
    }

    /**
     * 1. Read StoreId, register with PD, the StoreId is generated by PD for the first
     * registration and stored locally.
     * 2. Registration successful, start the raft service.
     * 3. Timely send Store heartbeats and Partition heartbeats to maintain contact with PD.
     *
     * @param opts
     * @return
     */
    @Override
    public synchronized boolean init(final HgStoreEngineOptions opts) {
        if (rpcServer != null) {
            log.info("HgStoreEngine already started.");
            return true;
        }

        this.options = opts;
        // Move to the front
        if (uninterruptibleJobs == null) {
            JobOptions jobConfig = options.getJobConfig();
            uninterruptibleJobs = ExecutorUtil.createExecutor(PoolNames.U_JOB,
                                                              jobConfig.getUninterruptibleCore(),
                                                              jobConfig.getUninterruptibleMax(),
                                                              jobConfig.getUninterruptibleQueueSize(),
                                                              false);
        }

        BusinessHandlerImpl.initRocksdb(opts.getRocksdbConfig(), getRocksdbListener());

        if (opts.isFakePD()) {
            pdProvider = new FakePdServiceProvider(opts.getFakePdOptions());
        } else {
            pdProvider = new DefaultPdProvider(opts.getPdAddress());
            pdProvider.setCommandProcessors(new Processors(this));
        }
        options.setPdProvider(pdProvider);

        partitionManager = new PartitionManager(pdProvider, opts);

        partitionManager.addPartitionChangedListener(this);
        businessHandler = new BusinessHandlerImpl(partitionManager);
        BusinessHandlerImpl.setIndexDataSize(
                this.options.getQueryPushDownOption().getIndexSizeLimitCount());
        // Requires businessHandler to be initialized first
        partitionManager.load();

        rpcServer = createRaftRpcServer(opts.getRaftAddress());

        hgCmdClient = new HgCmdClient();
        hgCmdClient.init(new RpcOptions(), (graphName, ptId) -> {
            // When splitting, it has not been reported to pd in time.
            if (getPartitionEngine(ptId) != null) {
                return getPartitionEngine(ptId).waitForLeader(
                        options.getWaitLeaderTimeout() * 1000L);
            } else {
                // May occur cross-partition migration
                Metapb.Shard shard = pdProvider.getPartitionLeader(graphName, ptId);
                return JRaftUtils.getEndPoint(
                        pdProvider.getStoreByID(shard.getStoreId()).getRaftAddress());
            }
        });

        heartbeatService = new HeartbeatService(this);
        heartbeatService.setStoreMetadata(partitionManager.getStoreMetadata());
        heartbeatService.addStateListener(this).init(options);

        metricService = HgMetricService.getInstance();
        metricService.setHgStoreEngine(this).init(null);
        partitionManager.setCmdClient(hgCmdClient);
        dataManager = opts.getDataTransfer();
        if (dataManager != null) {
            dataManager.setBusinessHandler(this.businessHandler);
            dataManager.setMetaManager(partitionManager);
            dataManager.setCmdClient(hgCmdClient);
        }
        return true;
    }

    /**
     * Create raft rpc server, for communication between stores
     */
    private RpcServer createRaftRpcServer(String raftAddr) {
        Endpoint endpoint = JRaftUtils.getEndPoint(raftAddr);
        //TODO verify this implementation is correct
        RpcServer rpcServer = RaftRpcServerFactory.createRaftRpcServer(endpoint,
                                                                       JRaftUtils.createExecutor(
                                                                               "RAFT-BASIC-RPC-",
                                                                               options.getRaftRpcThreadPoolSizeOfBasic()),
                                                                       JRaftUtils.createExecutor(
                                                                               "RAFT-RPC-",
                                                                               options.getRaftRpcThreadPoolSize()));
        HgCmdProcessor.registerProcessor(rpcServer, this);
        rpcServer.init(null);
        return rpcServer;
    }

    @Override
    public void shutdown() {
        if (rpcServer == null) {
            return;
        }
        boolean interrupted = Thread.interrupted();
        try {
            closing.set(true);
            heartbeatService.shutdown();
            interrupted |= Thread.interrupted();
            metricService.shutdown();
            // Use sequential processing so each partition drains before its database closes.
            for (PartitionEngine pe : partitionEngines.values()) {
                try {
                    Node raftNode = pe.getRaftNode();
                    if (raftNode.isLeader(false)) {
                        Status status = raftNode.transferLeadershipTo(PeerId.ANY_PEER);
                        if (!status.isOk()) {
                            log.warn("transfer leader error: {}", status);
                        }
                    }
                } catch (Exception e) {
                    log.error("transfer leader error: ", e);
                }
                pe.shutdown();
                interrupted |= Thread.interrupted();
                businessHandler.closeDB(pe.getGroupId());
            }
            partitionEngines.clear();
            rpcServer.shutdown();
            // HgStoreEngine.init skips RPC initialization while this field is non-null.
            rpcServer = null;
            try {
                RocksDBFactory.getInstance().releaseAllGraphDB();
            } finally {
                BusinessHandlerImpl.closeSchemaResources();
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public void snapshotForTest() {
        partitionEngines.forEach((k, v) -> {
            v.snapshot();
        });
    }

    /**
     * Store registration status has changed
     */
    @Override
    public void stateChanged(Store store, Metapb.StoreState oldState, Metapb.StoreState newState) {
        log.info("stateChanged, oldState {}, newState {}", oldState, newState);
        if (newState == Metapb.StoreState.Up) {
            // Status changes to online, record store information
            partitionManager.setStore(store);
            try {
                partitionManager.loadPartition();
            } catch (PartitionManager.InvalidShardException e) {
                log.error("Store {} exits, it can't restore its partitions", store.getId(), e);
                // Never wait for shutdown hooks while owning the state callback lock.
                heartbeatService.requestExit(0);
                return;
            }
            restoreLocalPartitionEngine();
        }
    }

    /**
     * Restore the local PartitionEngine, restore the partition information returned by PD
     * 1. Need to check the partition saved this time, delete the invalid partitions.
     */
    public void restoreLocalPartitionEngine() {
        // TODO: surface the outcome of this restore (a per-group ready signal, or a failed state
        // reported to PD) instead of logging only; a Store is marked Up before this runs and a
        // failed restore leaves it Up with missing shard groups. Paired with the TODO in
        // StoreNodeService, which also says why this signal alone does not retire the manual
        // Store rollout barrier in the Helm chart (helm/hugegraph) cluster preset.
        // https://github.com/apache/hugegraph/issues/3229
        try {
            if (!options.isFakePD()) {  // FakePD mode does not require synchronization
                partitionManager.syncPartitionsFromPD(partition -> {
                    log.warn(
                            "The local partition information is inconsistent with the PD server. " +
                            "Please delete the redundant data manually,  {}", partition);
                });
            }
            partitionManager.getPartitions().forEach((k, g) -> {
                g.forEach((id, p) -> {
                    try {
                        // The partition is saved already, a newer one can be in the log
                        createPartitionEngine(id, partitionManager.getShardGroup(id), null);
                    } catch (Exception e) {
                        log.error("Partition {}-{} restore  exception {}", p.getGraphName(),
                                  p.getId(), e);
                    }
                });
            });
        } catch (PDException e) {
            log.error("HgStoreEngine restoreLocalPartitionEngine error {}", e);
        }
    }

    /**
     * Received store raft addr change, need to recreate raft group
     *
     * @param storeId Changed store id
     */
    public void rebuildRaftGroup(long storeId) {
        partitionEngines.forEach((partId, engine) -> {
            try {
                var partitions = pdProvider.getPartitionsByStore(storeId);
                if (partitions.size() > 0) {
                    var shards = pdProvider.getShardGroup(partId).getShardsList();
                    if (shards.stream().anyMatch(s -> s.getStoreId() == storeId)) {
                        restartPartitionEngine(engine, shards);
                    }
                }
            } catch (PDException e) {
                log.error("rebuild raft group error: {}", e.getMessage());
            }
        });
    }

    public void handleShardGroupOp(int groupId, List<Metapb.Shard> shards) {
        log.info("handleShardGroupOp, groupId: {}, shards: {}", groupId, shards);

        var engine = getPartitionEngine(groupId);

        if (engine != null) {
            if (shards.stream()
                      .anyMatch(s -> s.getStoreId() == partitionManager.getStore().getId())) {
                restartPartitionEngine(engine, shards);
            } else {
                withLocalPartition(groupId, engine, current -> leaveShardGroup(groupId, current));
            }
        }
    }

    private void leaveShardGroup(int groupId, PartitionEngine engine) {
        var graphs = List.copyOf(engine.getPartitions().keySet());
        destroyPartitionEngine(groupId, graphs, engine, true);
        if (partitionEngines.get(groupId) != engine) {
            return;
        }

        // A follower can apply more partition updates after the snapshot. Drain Raft
        // before reading the remaining metadata, which is shared by group ID.
        engine.shutdown();
        if (partitionEngines.get(groupId) == engine) {
            try {
                engine.getPartitions().keySet().forEach(engine::removePartition);
            } finally {
                // Stop serving repairs on this retired engine, preserving the remaining data.
                partitionEngines.remove(groupId, engine);
            }
        }
    }

    /**
     * Start partition engine with new configuration, typically used for raft address changes or
     * manual partition adjustments
     *
     * @param engine partition engine
     * @param shards shard list
     */
    private void restartPartitionEngine(PartitionEngine engine, List<Metapb.Shard> shards) {
        var peers = partitionManager.shards2Peers(shards);
        Configuration initConf = engine.getOptions().getConf();
        if (initConf == null) {
            engine.getOptions().setPeerList(peers);
        } else {
            peers.stream().forEach(peer -> initConf.addPeer(JRaftUtils.getPeerId(peer)));
        }
        // engine.getOptions().getConf().setPeers();
        engine.restartRaftNode();
    }

    /**
     * Create raft Node
     *
     * @param partition
     * @return
     */
    public PartitionEngine createPartitionEngine(Partition partition) {
        return createPartitionEngine(partition, null);
    }

    public PartitionEngine createPartitionEngine(Partition partition, Configuration conf) {
        partitionManager.updatePartition(partition, false);

        var shardGroup = partitionManager.getShardGroup(partition.getId());
        return createPartitionEngine(partition.getId(), shardGroup, conf);
    }

    public PartitionEngine createPartitionEngine(int groupId, ShardGroup shardGroup,
                                                 Configuration conf) {
        PartitionEngine engine;
        if ((engine = partitionEngines.get(groupId)) == null) {
            synchronized (locksFor(groupId).creation) {
                // Special cases during partition splitting (different number of graph partitions
                // in the cluster) can cause the splitting partition not to be on this machine.
                if (conf != null) {
                    var list = conf.listPeers();
                    list.addAll(conf.listLearners());
                    if (!list.stream()
                             .anyMatch(p -> p.getEndpoint().toString()
                                             .equals(options.getRaftAddress()))) {
                        log.info("raft {}, conf {} does not contains raft address:{}, skipped " +
                                 "create partition engine", groupId, conf,
                                 options.getRaftAddress());
                        return null;
                    }
                } else {
                    var storeId = partitionManager.getStore().getId();
                    if (!shardGroup.getShards().stream().anyMatch(s -> s.getStoreId() == storeId)) {
                        log.info("raft {}, shard group {} does not contains current storeId {}, " +
                                 "skipped create partition engine", groupId, shardGroup, storeId);
                        return null;
                    }
                }

                if ((engine = partitionEngines.get(groupId)) == null) {
                    log.info("createPartitionEngine {}, with shards: {}", groupId, shardGroup);

                    engine = new PartitionEngine(this, shardGroup);
                    PartitionEngineOptions ptOpts = new PartitionEngineOptions();
                    if (conf != null) {
                        ptOpts.setConf(conf);
                    } else {
                        ptOpts.setPeerList(partitionManager.getPartitionPeers(shardGroup));
                    }
                    ptOpts.setGroupId(groupId);

                    ptOpts.setRaftAddress(options.getRaftAddress());
                    ptOpts.setRaftDataPath(partitionManager.getRaftDataPath(groupId));
                    ptOpts.setRaftSnapShotPath(partitionManager.getRaftSnapShotPath(groupId));
                    ptOpts.setRaftOptions(options.getRaftOptions());
                    // raft task processor
                    ptOpts.setTaskHandler(options.getTaskHandler());

                    // Partition status listening
                    engine.addStateListener(this.heartbeatService);
                    engine.init(ptOpts);
                    partitionEngines.put(ptOpts.getGroupId(), engine);
                }
            }
        }
        // Check if active, if not active, recreate
        engine.checkActivity();
        return engine;
    }

    /**
     * Create raft group, in addition to creating the local raft node, also need to notify other
     * peers to create raft nodes.
     * 1. Traverse partition.shards
     * 2. Retrieve Store information based on storeId
     * 3. Establish Raft RPC to other stores, send StartRaft messages.
     *
     * @param partition
     * @return
     */
    public PartitionEngine createPartitionGroups(Partition partition) {
        PartitionEngine engine = partitionEngines.get(partition.getId());
        if (engine == null) {
            engine = createPartitionEngine(partition);
            if (engine == null) {
                return null;
            }

            var shardGroup = partitionManager.getShardGroup(partition.getId());
            if (shardGroup != null) {
                // raft not exist, notify follower to create raft
                shardGroup.getShards().forEach((shard) -> {
                    Store store = partitionManager.getStore(shard.getStoreId());
                    if (store == null || partitionManager.isLocalStore(store)) {
                        return;
                    }
                    // Send messages to other peers, create raft groups. This is an asynchronous
                    // send.
                    hgCmdClient.createRaftNode(store.getRaftAddress(), List.of(partition),
                                               status -> {
                                                   log.info("send to {} createRaftNode rpc call " +
                                                            "result {} partitionId {}",
                                                            store.getRaftAddress(), status,
                                                            partition.getId());
                                               });
                });
            }
        } else {
            // raft exists, modify partition list, synchronize to follower through raft
            engine = createPartitionEngine(partition);
        }
        return engine;
    }

    public void destroyPartitionGroups(Partition partition) {
        var shardGroup = partitionManager.getShardGroup(partition.getId());
        if (shardGroup != null) {
            shardGroup.getShards().forEach((shard) -> {
                Store store = partitionManager.getStore(shard.getStoreId());
                if (store == null) {
                    return;
                }
                // Send messages to other peers, create raft groups. This is an asynchronous send.
                hgCmdClient.destroyRaftNode(store.getRaftAddress(),
                                            Arrays.asList(partition), status -> {
                            log.info("send to {} - {} DestroyRaftNode rpc call" + " result {}",
                                     store.getRaftAddress(), partition.getId(), status);
                        });
            });
        }
    }

    /**
     * Run maintenance while removal of this group waits. Return false without calling
     * the action if the engine is absent or replaced. Close all borrowed resources in
     * the action and avoid waiting for Raft or acquiring another partition's guard.
     */
    public <E extends Exception> boolean withLocalPartition(
            int groupId, FailableConsumer<PartitionEngine, E> action) throws E {
        return withLocalPartition(groupId, partitionEngines.get(groupId), action);
    }

    private <E extends Exception> boolean withLocalPartition(
            int groupId, PartitionEngine engine, FailableConsumer<PartitionEngine, E> action) throws E {
        if (engine == null) {
            return false;
        }
        synchronized (locksFor(groupId).maintenance) {
            // The group may have left and been recreated while we waited.
            if (partitionEngines.get(groupId) != engine) {
                return false;
            }
            action.accept(engine);
            return true;
        }
    }

    /**
     * Stop partitioning, and destroy data
     */
    public void destroyPartitionEngine(Integer groupId, List<String> graphNames) {
        withLocalPartition(groupId, engine -> destroyPartitionEngine(groupId, graphNames, engine, false));
    }

    private synchronized void destroyPartitionEngine(Integer groupId, List<String> graphNames,
                                                     PartitionEngine ptEngine, boolean leavingGroup) {
        log.info("Partition {} start to be destroyed", groupId);
        graphNames.forEach(graphName -> {
            ptEngine.removePartition(graphName);
            // Delete data
            businessHandler.deletePartition(graphName, groupId);
        });

        if (ptEngine.getPartitions().size() == 0) {
            ptEngine.destroy();
            if (leavingGroup) {
                if (partitionEngines.get(groupId) != ptEngine) {
                    return;
                }
                try {
                    // A final SYNC_PARTITION can land during destroy's Raft drain. Clear it
                    // before closing the database and making the group ID available again.
                    ptEngine.getPartitions().keySet().forEach(ptEngine::removePartition);
                    destroyPartitionStorage(groupId, graphNames);
                } finally {
                    partitionEngines.remove(groupId, ptEngine);
                }
            } else {
                partitionEngines.remove(groupId);
                destroyPartitionStorage(groupId, graphNames);
            }
        } else {
            graphNames.forEach(graphName -> {
                businessHandler.dbCompaction(graphName, groupId);
            });
        }
        log.info("Partition {} has been destroyed", groupId);
    }

    private void destroyPartitionStorage(int groupId, List<String> graphNames) {
        // The database belongs to the group even if its last graph was already removed.
        businessHandler.destroyGraphDB(graphNames.isEmpty() ? "" : graphNames.get(0), groupId);
        getPartitionManager().getStoreMetadata().removePartitionStore(groupId);
    }

    /**
     * Delete graph data, delete local data, and delete partition information on PD.
     */
    public void deletePartition(Integer groupId, String graphName) {
        PartitionEngine ptEngine = partitionEngines.get(groupId);
        // A new leader does not tell PD about a drop that the last leader may have applied: the
        // graph may have been created again since then, and PD would lose the new partition.
        deletePartition(groupId, graphName, ptEngine != null && ptEngine.isStartedLeader());
    }

    public void deletePartition(Integer groupId, String graphName, boolean notifyPd) {
        log.info("Partition {}-{} deletePartition", graphName, groupId);
        PartitionEngine ptEngine = partitionEngines.get(groupId);
        if (ptEngine == null) {
            return;
        }
        if (ptEngine.isAppliedAgain()) {
            // A checkpoint can already contain the drop while this follower still has the
            // partition in memory. A graph created again has its own saved partition.
            partitionManager.forgetDroppedPartition(graphName, groupId);
            businessHandler.deletePartition(graphName, groupId);
            return;
        }
        ptEngine.removePartition(graphName);
        // Deleting the data flushes this RocksDB. After a kill, a flush without the index would
        // let this drop remove the partition of a graph that was created again.
        ptEngine.savePartitionLogIndex();
        // Delete data
        businessHandler.deletePartition(graphName, groupId);
        // Notify PD to delete partition data
        if (notifyPd) {
            synchronized (this) {
                partitionManager.deletePartition(graphName, groupId);
            }
        }
    }

    /**
     * Get all leader partitions
     *
     * @return
     */
    public List<PartitionEngine> getLeaderPartition() {
        List<PartitionEngine> partitions = new ArrayList<>();
        this.partitionEngines.forEach((k, v) -> {
            if (v.isLeader()) {
                partitions.add(v);
            }
        });
        return partitions;
    }

    /**
     * Get all active peers in the partition
     *
     * @return
     */
    public Map<Long, PeerId> getAlivePeers(int groupId) {
        PartitionEngine engine = this.partitionEngines.get(groupId);
        try {
            if (engine != null) {
                return engine.getAlivePeers();
            }
        } catch (Exception e) {
            log.error("getAlivePeers {}", e);
        }
        return new HashMap<>();
    }

    /**
     * Get the last committed log id of the partition
     *
     * @param groupId
     * @return
     */
    public long getLeaderTerm(int groupId) {
        PartitionEngine engine = this.partitionEngines.get(groupId);
        return engine.getLeaderTerm();
    }

    public long getCommittedIndex(int groupId) {
        PartitionEngine engine = this.partitionEngines.get(groupId);
        if (engine != null) {
            return engine.getCommittedIndex();
        }
        return 0;
    }

    public RpcServer getRaftRpcServer() {
        return rpcServer;
    }

    public PartitionManager getPartitionManager() {
        return partitionManager;
    }

    // For test
    public void setPartitionManager(PartitionManager ptm) {
        this.partitionManager = ptm;
    }

    public DataManager getDataManager() {
        return dataManager;
    }

    public PdProvider getPdProvider() {
        return pdProvider;
    }

    public BusinessHandler getBusinessHandler() {
        return businessHandler;
    }

    public HgCmdClient getHgCmdClient() {
        return hgCmdClient;
    }

    public HeartbeatService getHeartbeatService() {
        return heartbeatService;
    }

    public boolean isClusterReady() {
        return heartbeatService.isClusterReady();
    }

    public List<String> getDataLocations() {
        return partitionManager.getStoreMetadata().getDataLocations();
    }

    /**
     * Add raft task
     * 1. Check if the partition exists
     * 1.1 If not exist, query PD to determine if the partition is local.
     * 1.1.1 If the partition is local, create a raft group and notify other Stores.
     * 1.1.2 If the partition is not local, throw an exception.
     * 1.2 Check if Partition is the leader
     * 1.2.1 If it is the leader, then submit the task.
     * 1.2.2 Otherwise, return an error.
     *
     * @param partId
     * @param operation
     */
    public void addRaftTask(String graphName, Integer partId, RaftOperation operation,
                            RaftClosure closure) {
        PartitionEngine engine = getPartitionEngine(graphName, partId);
        if (engine == null) {
            synchronized (locksFor(partId).creation) {
                engine = getPartitionEngine(graphName, partId);
                if (engine == null) {
                    Partition partition = partitionManager.findPartition(graphName, partId);
                    if (partition != null) {
                        engine = this.createPartitionGroups(partition);
                        // May migrate, should not create, put in synchronize block, avoid
                        // subsequent ones.
                        if (engine != null) {
                            engine.waitForLeader(options.getWaitLeaderTimeout() * 1000L);
                        }
                    }
                }
            }
        }

        if (engine != null) {
            // Waiting for Leader
            Endpoint leader = engine.waitForLeader(options.getWaitLeaderTimeout() * 1000L);
            if (engine.isLeader()) {
                engine.addRaftTask(operation, closure);
            } else if (leader != null) {
                // Currently not the leader, return the storeId where the leader is located.
                Store store = partitionManager.getStoreByRaftEndpoint(engine.getShardGroup(),
                                                                      leader.toString());
                if (store.getId() == 0) {
                    // Local store information for the Leader was not found, possibly the
                    // Partition has not been synchronized yet, reacquire from the Leader.
                    Store leaderStore = hgCmdClient.getStoreInfo(leader.toString());
                    store = leaderStore != null ? leaderStore : store;
                    log.error("getStoreByRaftEndpoint error store:{}, shard: {}, leader is {}",
                              store, engine.getShardGroup().toString(), leader);
                }
                // Leader is not local, notify client
                closure.onLeaderChanged(partId, store.getId());
                closure.run(new Status(HgRaftError.NOT_LEADER.getNumber(),
                                       String.format("Partition %s-%d leader changed to %x",
                                                     graphName, partId, store.getId())));
                log.error("Raft Partition {}-{} not leader, redirectTo leader {}.", graphName,
                          partId, leader);
            } else {
                closure.run(new Status(HgRaftError.WAIT_LEADER_TIMEOUT.getNumber(),
                                       HgRaftError.WAIT_LEADER_TIMEOUT.getMsg()));
                log.error("Partition {}-{} waiting for leader timeout.", graphName, partId);
            }
        } else {
            closure.run(
                    new Status(HgRaftError.NOT_LOCAL.getNumber(), HgRaftError.NOT_LOCAL.getMsg()));
            log.error("Partition {}-{} does not belong to local store.", graphName, partId);
        }
    }

    public PartitionEngine getPartitionEngine(Integer partitionId) {
        PartitionEngine engine = partitionEngines.get(partitionId);
        return engine;
    }

    public PartitionEngine getPartitionEngine(String graphName, Integer partitionId) {
        PartitionEngine engine = partitionEngines.get(partitionId);
        if (engine != null && engine.hasPartition(graphName)) {
            return engine;
        }
        return null;
    }

    public Map<Integer, PartitionEngine> getPartitionEngines() {
        return partitionEngines;
    }

    public Map<String, NodeMetrics> getNodeMetrics() {
        Map<String, NodeMetrics> metrics = new HashMap();
        partitionEngines.forEach((k, v) -> {
            metrics.put(Integer.toString(k), v.getNodeMetrics());
        });
        return metrics;
    }

    /**
     * Number of raft-group.
     *
     * @return
     */
    public int getRaftGroupCount() {
        return partitionEngines.size();
    }

    /**
     * Listen to rocksdb events
     *
     * @return
     */
    private RocksDBFactory.RocksdbChangedListener getRocksdbListener() {
        return new RocksDBFactory.RocksdbChangedListener() {
            @Override
            public void onCompacted(String dbName) {
                String sid = dbName.substring(dbName.lastIndexOf("/") + 1);
                try {
                    Integer groupId = Integer.parseInt(sid);
                    PartitionEngine engine = getPartitionEngine(groupId);
                    if (engine != null) {
                        engine.addBlankRaftTask();
                    }
                } catch (Exception e) {

                }
            }
        };
    }

    public HgStoreEngineOptions getOption() {
        return this.options;
    }

    /**
     * Partition object changes, leader notifies other followers.
     */
    @Override
    public void onChanged(Partition partition) {
        PartitionEngine engine = getPartitionEngine(partition.getId());

        if (engine != null && engine.isLeader()) {
            Metapb.Partition saved = partition.getProtoObj();
            try {
                RaftOperation operation = RaftOperation.create(RaftOperation.SYNC_PARTITION, saved);
                engine.keepUntilStart(saved);
                engine.addRaftTask(operation,
                        new RaftClosure() {
                            @Override
                            public void run(Status status) {
                                if (!status.isOk()) {
                                    engine.forgetUntilStart(saved);
                                }
                                log.info("Partition {}-{}-{} sync partition status is {}",
                                         partition.getGraphName(), partition.getId(),
                                         partition.getWorkState(), status);
                            }
                        });
            } catch (RuntimeException e) {
                engine.forgetUntilStart(saved);
                throw e;
            } catch (IOException e) {
                log.error("Partition {}-{} sync partition exception {}", partition.getGraphName(),
                          partition.getId(), e);
            }
        }
    }

    /**
     * Partition object key range, status changes, notify other followers by actively finding the
     * leader.
     */
    @Override
    public UpdatePartitionResponse rangeOrStateChanged(UpdatePartitionRequest request) {
        UpdatePartitionResponse response = null;
        try {
            response = hgCmdClient.raftUpdatePartition(request);

            log.info("not leader request threadId:{} pId:{} range:{}-{} state:{} response:{}",
                     Thread.currentThread().getId(), request.getPartitionId(),
                     request.getStartKey(), request.getEndKey(), request.getWorkState(),
                     response.getStatus());

        } catch (Exception e) {
            e.printStackTrace();
        }

        return response;
    }

    public AtomicBoolean isClosing() {
        return closing;
    }
}
