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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.config.PDConfig;
import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.apache.hugegraph.pd.raft.auth.IpAuthHandler;

import com.alipay.remoting.ExtendedNettyChannelHandler;
import com.alipay.remoting.config.BoltServerOption;
import com.alipay.sofa.jraft.JRaftUtils;
import com.alipay.sofa.jraft.Node;
import com.alipay.sofa.jraft.NodeManager;
import com.alipay.sofa.jraft.RaftGroupService;
import com.alipay.sofa.jraft.Status;
import com.alipay.sofa.jraft.closure.ReadIndexClosure;
import com.alipay.sofa.jraft.conf.Configuration;
import com.alipay.sofa.jraft.core.Replicator;
import com.alipay.sofa.jraft.core.State;
import com.alipay.sofa.jraft.entity.PeerId;
import com.alipay.sofa.jraft.entity.Task;
import com.alipay.sofa.jraft.error.RaftError;
import com.alipay.sofa.jraft.option.NodeOptions;
import com.alipay.sofa.jraft.option.RpcOptions;
import com.alipay.sofa.jraft.rpc.ProtobufMsgFactory;
import com.alipay.sofa.jraft.rpc.RpcServer;
import com.alipay.sofa.jraft.rpc.impl.BoltRpcServer;
import com.alipay.sofa.jraft.rpc.impl.PingRequestProcessor;
import com.alipay.sofa.jraft.rpc.impl.core.AppendEntriesRequestProcessor;
import com.alipay.sofa.jraft.rpc.impl.core.GetFileRequestProcessor;
import com.alipay.sofa.jraft.rpc.impl.core.InstallSnapshotRequestProcessor;
import com.alipay.sofa.jraft.rpc.impl.core.ReadIndexRequestProcessor;
import com.alipay.sofa.jraft.rpc.impl.core.RequestVoteRequestProcessor;
import com.alipay.sofa.jraft.rpc.impl.core.TimeoutNowRequestProcessor;
import com.alipay.sofa.jraft.storage.LogManager;
import com.alipay.sofa.jraft.util.Endpoint;
import com.alipay.sofa.jraft.util.RpcFactoryHelper;

import io.netty.channel.ChannelHandler;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class RaftEngine {

    /**
     * Refresh period of the alive peer count behind {@code hg_raft_alive_peers}. jraft's own
     * step-down timer walks the same peer set every half election timeout, so a one second
     * poll adds nothing next to the work the node already does, and it keeps the gauge fresh
     * well inside any scrape interval.
     */
    private static final long ALIVE_PEERS_REFRESH_MS = 1000L;

    private static final long READ_INDEX_RETRY_DELAY_MS = 20L;
    // An EBUSY retry waits 20 ms doubled per EBUSY answer in a row, up to 20 << 5 = 640 ms
    private static final int READ_INDEX_BUSY_MAX_SHIFT = 5;
    private static final ScheduledExecutorService READ_INDEX_RETRY =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "pd-raft-read-index-retry");
                thread.setDaemon(true);
                return thread;
            });

    private volatile static RaftEngine instance = new RaftEngine();
    private RaftStateMachine stateMachine;
    private String groupId = "pd_raft";
    // How long an unconfirmed peer is left alone between txn attempts, see TxnPeerGate
    private static final long TXN_PEER_PROBE_INTERVAL_MS = 3000L;
    private PDConfig.Raft config;
    private RaftGroupService raftGroupService;
    private RpcServer rpcServer;
    private volatile Node raftNode;
    private RaftRpcClient raftRpcClient;
    private volatile StartupReplay startupReplay;
    // The last index of this node's log when it started, Long.MAX_VALUE until a node runs
    private volatile long lastLogIndexAtStart = Long.MAX_VALUE;
    // The log manager of this node, to read the term of an entry; null without a node
    private volatile LogManager logManager;
    // Confirms that every peer applies the TXN entry before one is proposed, null without a node
    private volatile TxnPeerGate txnPeerGate;
    // Where the gate's confirmations are recorded through raft, the raft KV store once it runs
    private volatile TxnPeerGate.Record txnPeerRecord = TxnPeerGate.Record.NONE;
    private volatile int alivePeerCount = -1;
    private ScheduledExecutorService alivePeersRefresher;

    private RaftEngine() {
        this.stateMachine = new RaftStateMachine();
    }

    public static RaftEngine getInstance() {
        return instance;
    }

    public synchronized boolean init(PDConfig.Raft config) {
        if (this.raftNode != null) {
            return false;
        }
        this.config = config;

        // Wire configured rpc timeout into RaftRpcClient so the Bolt transport
        // timeout and the future.get() caller timeout in getLeaderGrpcAddress() are consistent.
        raftRpcClient = new RaftRpcClient();
        RpcOptions rpcOptions = new RpcOptions();
        rpcOptions.setRpcDefaultTimeout(config.getRpcTimeout());
        raftRpcClient.init(rpcOptions);

        String raftPath = config.getDataPath() + "/" + groupId;
        new File(raftPath).mkdirs();

        new File(config.getDataPath()).mkdirs();
        Configuration initConf = new Configuration();
        initConf.parse(config.getPeersList());
        if (config.isEnable() && config.getPeersList().length() < 3) {
            log.error(
                    "The RaftEngine parameter is incorrect." +
                    " When RAFT is enabled, the number of peers " +
                    "cannot be less than 3");
        }
        // Set node parameters, including the log storage path and state machine instance
        NodeOptions nodeOptions = new NodeOptions();
        nodeOptions.setFsm(stateMachine);
        nodeOptions.setEnableMetrics(true);
        // Log path
        nodeOptions.setLogUri(raftPath + "/log");
        // raft metadata path
        nodeOptions.setRaftMetaUri(raftPath + "/meta");
        // Snapshot path
        nodeOptions.setSnapshotUri(raftPath + "/snapshot");
        // Initial cluster
        nodeOptions.setInitialConf(initConf);
        // Snapshot interval
        nodeOptions.setSnapshotIntervalSecs(config.getSnapshotInterval());

        setRpcTimeouts(nodeOptions, config);
        // TODO: tune RaftOptions for PD (see hugegraph-store PartitionEngine for reference)

        final PeerId serverId = JRaftUtils.getPeerId(config.getAddress());

        StartupReplay startup = new StartupReplay(
                () -> NodeManager.getInstance().get(this.groupId, serverId) == null);
        startup.install(nodeOptions);
        this.startupReplay = startup;
        this.stateMachine.resetForNewNode(startup);
        try {
            rpcServer = createRaftRpcServer(config.getAddress(), initConf.getPeers(),
                                            config.isIpWhitelistEnabled());
            this.raftGroupService =
                    new RaftGroupService(groupId, serverId, nodeOptions, rpcServer, true);
            Node node = Objects.requireNonNull(this.raftGroupService.start(false),
                                               "Raft did not start its node");
            this.logManager = RaftReflectionUtil.getLogManager(node);
            this.lastLogIndexAtStart = startup.initialLogEnd();
            log.info("Raft log ends at index {} at start", this.lastLogIndexAtStart);
            String self = serverId.getEndpoint().toString();
            this.txnPeerGate = new TxnPeerGate(() -> otherPeerEndpoints(serverId),
                                               raftRpcClient::getGrpcAddress,
                                               TXN_PEER_PROBE_INTERVAL_MS, config.getRpcTimeout(),
                                               System::currentTimeMillis,
                                               () -> withSelf(this.txnPeerRecord, self));
            this.raftNode = node;
            startAlivePeersRefresher();
            startup.published();
        } catch (RuntimeException | Error failure) {
            startup.failed(failure);
            throw failure;
        }
        log.info("RaftEngine start successfully: id = {}, peers list = {}", groupId,
                 nodeOptions.getInitialConf().getPeers());
        return this.raftNode != null;
    }

    /**
     * Wire the three raft rpc timeouts from their own options. jraft pings a peer to open a
     * connection, and a candidate does so for every peer while it holds the node lock, so a
     * peer that accepts the connection but never answers (a stopped process, a lost host)
     * stalls the election, and the answers to the other peers' votes, for the whole connect
     * timeout. Installing a snapshot sends the whole store and needs far longer than a
     * normal request.
     */
    static void setRpcTimeouts(NodeOptions nodeOptions, PDConfig.Raft config) {
        nodeOptions.setRpcConnectTimeoutMs(config.getRpcConnectTimeout());
        nodeOptions.setRpcDefaultTimeout(config.getRpcTimeout());
        nodeOptions.setRpcInstallSnapshotTimeout(config.getRpcInstallSnapshotTimeout());
    }

    /**
     * Create a Raft RPC Server for communication between PDs
     */
    private RpcServer createRaftRpcServer(String raftAddr, List<PeerId> peers,
                                          boolean ipWhitelistEnabled) {
        Endpoint endpoint = JRaftUtils.getEndPoint(raftAddr);
        RpcServer rpcServer = RpcFactoryHelper.rpcFactory().createRpcServer(endpoint);
        // Register the protobuf codecs for raft messages, which
        // RaftRpcServerFactory's static block did as a side effect
        ProtobufMsgFactory.load();
        // Register raft replication processors only: jraft's CLI processors would
        // change peers or the leader bypassing the checks of RaftEngine#changePeerList
        // and PDService#updatePdRaft
        AppendEntriesRequestProcessor appendEntriesProcessor =
                new AppendEntriesRequestProcessor(null);
        rpcServer.registerConnectionClosedEventListener(appendEntriesProcessor);
        rpcServer.registerProcessor(appendEntriesProcessor);
        rpcServer.registerProcessor(new GetFileRequestProcessor(null));
        rpcServer.registerProcessor(new InstallSnapshotRequestProcessor(null));
        rpcServer.registerProcessor(new RequestVoteRequestProcessor(null));
        rpcServer.registerProcessor(new PingRequestProcessor(null));
        rpcServer.registerProcessor(new TimeoutNowRequestProcessor(null));
        rpcServer.registerProcessor(new ReadIndexRequestProcessor(null));
        configureRaftServerIpWhitelist(peers, rpcServer, ipWhitelistEnabled);
        RaftRpcProcessor.registerProcessor(rpcServer, this);
        rpcServer.init(null);
        return rpcServer;
    }

    private static void configureRaftServerIpWhitelist(List<PeerId> peers, RpcServer rpcServer,
                                                       boolean enabled) {
        if (!enabled) {
            log.info("PD Raft IP whitelist is disabled");
            return;
        }
        if (rpcServer instanceof BoltRpcServer boltServer) {
            boltServer.getServer().option(
                    BoltServerOption.EXTENDED_NETTY_CHANNEL_HANDLER,
                    new ExtendedNettyChannelHandler() {
                        @Override
                        public List<ChannelHandler> frontChannelHandlers() {
                            return Collections.singletonList(
                                    IpAuthHandler.getInstance(
                                            peers.stream()
                                                 .map(PeerId::getIp)
                                                 .collect(Collectors.toSet())
                                    )
                            );
                        }

                        @Override
                        public List<ChannelHandler> backChannelHandlers() {
                            return Collections.emptyList();
                        }
                    }
            );
        }
    }

    // Call while Raft can still complete metadata work already issued by a listener.
    public void stopLeaderCallbacks() {
        this.stateMachine.stopLeaderCallbacks();
    }

    public synchronized void shutDown() {
        boolean interrupted = Thread.interrupted();
        try {
            if (this.alivePeersRefresher != null) {
                this.alivePeersRefresher.shutdownNow();
                while (!this.alivePeersRefresher.isTerminated()) {
                    try {
                        if (!this.alivePeersRefresher.awaitTermination(5, TimeUnit.SECONDS)) {
                            log.warn("Waiting for PD Raft alive-peers refresher to stop");
                        }
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
                this.alivePeersRefresher = null;
            }
            this.alivePeerCount = -1;
            // Stop new TXN proposals, but keep the log context until the FSM has joined.
            this.txnPeerGate = null;
            if (this.raftGroupService != null) {
                this.raftGroupService.shutdown();
                boolean joined = false;
                while (!joined) {
                    try {
                        this.raftGroupService.join();
                        joined = true;
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
                this.raftGroupService = null;
                this.raftNode = null;
            } else if (this.raftNode != null) {
                this.raftNode.shutdown();
                boolean joined = false;
                while (!joined) {
                    try {
                        this.raftNode.join();
                        joined = true;
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
                this.raftNode = null;
            }
            this.lastLogIndexAtStart = Long.MAX_VALUE;
            this.logManager = null;
            this.startupReplay = null;
            if (this.rpcServer != null) {
                this.rpcServer.shutdown();
                this.rpcServer = null;
            }
            if (this.raftRpcClient != null) {
                this.raftRpcClient.shutdown();
                this.raftRpcClient = null;
            }
            log.info("PD Raft shutdown joined");
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public boolean isLeader() {
        Node node = this.raftNode;
        return node != null && node.isLeader(true);
    }

    /**
     * Whether this PD is ready in the sense {@code GET /v1/ready} answers: the raft node
     * is active and sees a leader.
     * <p>
     * A follower only keeps its leader while heartbeats keep arriving inside the election
     * timeout, and a leader only keeps its role while it can reach a quorum. Seeing a leader
     * therefore means this node is part of a quorum from its own point of view, which is the
     * signal a readiness probe needs. Served from the state machine callbacks, not from the
     * raft node, so it never waits on the node lock.
     * <p>
     * Derived from {@link #getRaftStatus()} so {@code hg_raft_has_leader} cannot drift from
     * the endpoint it is documented to mirror.
     */
    public boolean hasLeader() {
        return getRaftStatus().isReady();
    }

    /**
     * Take a view of the local raft state from the volatile copies the state machine
     * callbacks maintain, never from the raft node itself. During an election jraft holds
     * the node lock while it reconnects to peers, so a probe that read the node stalled for
     * the connect timeout instead of answering its 503 promptly. All fields derive from one
     * read of one immutable view, swapped in whole per callback, so they cannot contradict
     * each other.
     * <p>
     * The state reported is the last one a callback announced: leader, follower, error or
     * shutdown, and {@code STATE_UNINITIALIZED} until the first callback runs. jraft emits
     * no callback for candidacy or leadership transfer, so a candidate reads as a follower
     * that sees no leader, which yields the same not-ready answer. The view trails the node
     * by whatever sits in the FSM queue ahead of the announcement, which is the price of
     * never waiting on the node lock.
     * <p>
     * A missing raft node needs no separate branch: before {@link #init} the view still
     * holds its initial {@code STATE_UNINITIALIZED}, and {@code shutDown()} drops the node
     * only after {@code join()} has let the shutdown callback announce
     * {@code STATE_SHUTDOWN}. Neither state is active, so neither reads as ready, and a
     * branch on the node would report an uninitialized PD where the callback said error or
     * shutdown.
     */
    public RaftStatus getRaftStatus() {
        RaftStateMachine.ProbeView view = this.stateMachine.getProbeView();
        return new RaftStatus(view.state.isActive() && view.seesLeader,
                              view.state.name(), State.STATE_LEADER == view.state);
    }

    /**
     * Immutable view of the raft state behind {@code GET /v1/ready}. It carries no cluster
     * addresses: the endpoint is unauthenticated, and the leader's address stays on the
     * authenticated {@code /v1/members}.
     */
    public static final class RaftStatus {

        private final boolean ready;
        private final String state;
        private final boolean localLeader;

        RaftStatus(boolean ready, String state, boolean localLeader) {
            this.ready = ready;
            this.state = state;
            this.localLeader = localLeader;
        }

        public boolean isReady() {
            return this.ready;
        }

        /**
         * @return the jraft node state name, never null
         */
        public String getState() {
            return this.state;
        }

        public boolean isLocalLeader() {
            return this.localLeader;
        }
    }

    /**
     * Number of raft peers, this node included, that the leader has heard from within the
     * leader lease timeout, which jraft derives as 90% of the election timeout by default.
     * Only the leader tracks replication state, so any other node reports -1.
     * <p>
     * This is the value the refresher last published, at most one refresh period old, and -1
     * until the first refresh runs. The count cannot be read here: {@code listAlivePeers}
     * takes the node read lock before it checks for leadership, so a caller that read the
     * node would wait out whoever holds the write lock, which during an election is a
     * per-peer reconnect bounded only by the rpc connect timeout.
     */
    public int getAlivePeerCount() {
        return this.alivePeerCount;
    }

    private void startAlivePeersRefresher() {
        ScheduledExecutorService refresher =
                Executors.newSingleThreadScheduledExecutor(runnable -> {
                    Thread thread = new Thread(runnable, "pd-raft-alive-peers");
                    thread.setDaemon(true);
                    return thread;
                });
        refresher.scheduleWithFixedDelay(this::refreshAlivePeerCount, 0,
                                         ALIVE_PEERS_REFRESH_MS, TimeUnit.MILLISECONDS);
        this.alivePeersRefresher = refresher;
    }

    /**
     * Read the alive peer count from the raft node and publish it for the gauge. Runs on the
     * refresher thread, never on a request thread, because the read can block for as long as
     * an election holds the node write lock. A fixed delay schedule means a blocked refresh
     * only delays the next one, and the gauge keeps reporting the last value meanwhile.
     */
    void refreshAlivePeerCount() {
        Node node = this.raftNode;
        if (node == null || !this.stateMachine.isLeader()) {
            this.alivePeerCount = -1;
            return;
        }
        try {
            this.alivePeerCount = node.listAlivePeers().size();
        } catch (IllegalStateException e) {
            // Lost leadership between the check and the call
            this.alivePeerCount = -1;
        } catch (Throwable e) {
            // scheduleWithFixedDelay cancels every later run if the task throws,
            // and an Error escaping here would leave the gauge serving its last
            // value forever, so this catch has to be wider than Exception.
            log.warn("Failed to refresh the raft alive peer count", e);
            this.alivePeerCount = -1;
        }
    }

    /**
     * Add a raft task, and grpc sends data to raft through this interface
     */
    public void addTask(Task task) {
        if (!isLeader()) {
            KVStoreClosure closure = (KVStoreClosure) task.getDone();
            closure.setError(Pdpb.Error.newBuilder().setType(Pdpb.ErrorType.NOT_LEADER).build());
            closure.run(new Status(RaftError.EPERM, "Not leader"));
            return;
        }
        this.raftNode.apply(task);
    }

    public void addStateListener(RaftStateListener listener) {
        this.stateMachine.addStateListener(listener);
    }

    public void addTaskHandler(RaftTaskHandler handler) {
        this.stateMachine.addTaskHandler(handler);
    }

    public void removeTaskHandler(RaftTaskHandler handler) {
        this.stateMachine.removeTaskHandler(handler);
    }

    public PDConfig.Raft getConfig() {
        return this.config;
    }

    public PeerId getLeader() {
        Node node = this.raftNode;
        return node == null ? null : node.getLeaderId();
    }

    /**
     * Send a message to the leader to get the grpc address.
     */
    public String getLeaderGrpcAddress() throws ExecutionException, InterruptedException {
        if (isLeader()) {
            return config.getGrpcAddress();
        }

        if (raftNode.getLeaderId() == null) {
            waitingForLeader(config.getRpcTimeout());
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Interrupted while waiting for PD leader");
            }
        }

        // Cache leader to avoid repeated getLeaderId() calls and guard against
        // waitingForLeader() returning without a leader being elected.
        PeerId leader = raftNode.getLeaderId();
        if (leader == null) {
            throw new ExecutionException(new IllegalStateException("Leader is not ready"));
        }

        RaftRpcProcessor.GetMemberResponse response = null;
        try {
            // TODO: a more complete fix would need a source of truth for the leader's
            // actual grpcAddress rather than deriving it from the local node's port config.
            response = raftRpcClient
                    .getGrpcAddress(leader.getEndpoint().toString())
                    .get(config.getRpcTimeout(), TimeUnit.MILLISECONDS);
            if (response != null && response.getGrpcAddress() != null) {
                return response.getGrpcAddress();
            }
            if (response == null) {
                log.warn("Leader RPC response is null for {}, falling back to derived address",
                         leader);
            } else {
                log.warn("Leader gRPC address field is null in RPC response for {}, "
                         + "falling back to derived address", leader);
            }
        } catch (TimeoutException e) {
            log.warn("Timed out resolving leader gRPC address for {}, falling back to derived "
                     + "address", leader);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            log.warn("Failed to resolve leader gRPC address for {}, falling back to derived "
                     + "address", leader, cause);
        }

        // Best-effort fallback: derive from leader raft endpoint IP + local gRPC port.
        // WARNING: this may be incorrect in clusters where PD nodes use different grpc.port
        // values, a proper fix requires a cluster-wide source of truth for gRPC addresses.
        String derived = leader.getEndpoint().getIp() + ":" + config.getGrpcPort();
        log.info("Using derived leader gRPC address {} - may be incorrect if nodes use different ports",
                 derived);
        return derived;
    }

    /**
     * Obtain local member information
     *
     * @return Constructor for local member information object {@link Metapb.Member}
     */
    public Metapb.Member getLocalMember() {
        Metapb.Member.Builder builder = Metapb.Member.newBuilder();
        builder.setClusterId(config.getClusterId());
        builder.setRaftUrl(config.getAddress());
        builder.setDataPath(config.getDataPath());
        builder.setGrpcUrl(config.getGrpcAddress());
        builder.setRestUrl(config.getHost() + ":" + config.getPort());
        builder.setState(Metapb.StoreState.Up);
        return builder.build();
    }

    public List<Metapb.Member> getMembers() throws ExecutionException, InterruptedException {
        List<Metapb.Member> members = new ArrayList<>();

        List<PeerId> peers = raftNode.listPeers();
        peers.addAll(raftNode.listLearners());
        var learners = new HashSet<>(raftNode.listLearners());

        for (PeerId peerId : peers) {
            Metapb.Member.Builder builder = Metapb.Member.newBuilder();
            builder.setClusterId(config.getClusterId());
            CompletableFuture<RaftRpcProcessor.GetMemberResponse> future =
                    raftRpcClient.getGrpcAddress(peerId.getEndpoint().toString());

            Metapb.ShardRole role = Metapb.ShardRole.Follower;
            if (PeerUtil.isPeerEquals(peerId, raftNode.getLeaderId())) {
                role = Metapb.ShardRole.Leader;
            } else if (learners.contains(peerId)) {
                role = Metapb.ShardRole.Learner;
                var state = getReplicatorState(peerId);
                if (state != null) {
                    builder.setReplicatorState(state.name());
                }
            }

            builder.setRole(role);

            try {
                RaftRpcProcessor.GetMemberResponse response =
                        future.get(config.getRpcTimeout(), TimeUnit.MILLISECONDS);
                if (response == null) {
                    log.error("failed to getGrpcAddress of {}, null response",
                              peerId.getEndpoint().toString());
                    builder.setState(Metapb.StoreState.Offline);
                    builder.setRaftUrl(peerId.getEndpoint().toString());
                    members.add(builder.build());
                } else {
                    builder.setState(Metapb.StoreState.Up);
                    builder.setRaftUrl(response.getRaftAddress());
                    builder.setDataPath(response.getDatePath());
                    builder.setGrpcUrl(response.getGrpcAddress());
                    builder.setRestUrl(response.getRestAddress());
                    members.add(builder.build());
                }
            } catch (Exception e) {
                log.error("failed to getGrpcAddress of {}.", peerId.getEndpoint().toString(), e);
                builder.setState(Metapb.StoreState.Offline);
                builder.setRaftUrl(peerId.getEndpoint().toString());
                members.add(builder.build());
            }

        }
        return members;
    }

    public Status changePeerList(String peerList) {
        AtomicReference<Status> result = new AtomicReference<>();
        Configuration newPeers = new Configuration();
        try {
            String[] peers = peerList.split(",", -1);
            if ((peers.length & 1) != 1) {
                throw new PDException(-1, "the number of peer list must be odd.");
            }
            newPeers.parse(peerList);
            // A peer that joins applies the log, TXN entries included
            checkTxnPeers(newPeers);
            CountDownLatch latch = new CountDownLatch(1);
            this.raftNode.changePeers(newPeers, status -> {
                result.compareAndSet(null, status);
                if (status != null && status.isOk()) {
                    IpAuthHandler handler = IpAuthHandler.getInstance();
                    if (handler != null) {
                        Set<String> newIps = newPeers.getPeers()
                                                     .stream()
                                                     .map(PeerId::getIp)
                                                     .collect(Collectors.toSet());
                        handler.refresh(newIps);
                        log.info("IpAuthHandler refreshed after peer list change to: {}",
                                 peerList);
                    } else {
                        log.warn("IpAuthHandler not initialized, skipping refresh for "
                                 + "peer list: {}", peerList);
                    }
                }
                latch.countDown();
            });
            boolean completed = latch.await(3L * config.getRpcTimeout(), TimeUnit.MILLISECONDS);
            if (!completed && result.get() == null) {
                Status timeoutStatus = new Status(RaftError.EINTERNAL,
                                                  "changePeerList timed out after %d ms",
                                                  3L * config.getRpcTimeout());
                if (!result.compareAndSet(null, timeoutStatus)) {
                    timeoutStatus = null;
                }
                if (timeoutStatus != null) {
                    log.error("changePeerList to {} timed out after {} ms",
                              peerList, 3L * config.getRpcTimeout());
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            result.set(new Status(RaftError.EINTERNAL, "changePeerList interrupted"));
            log.error("changePeerList to {} was interrupted", peerList, e);
        } catch (Exception e) {
            log.error("failed to changePeerList to {},{}", peerList, e);
            result.set(new Status(-1, e.getMessage()));
        }

        return result.get();
    }

    public PeerId waitingForLeader(long timeOut) {
        PeerId leader = getLeader();
        if (leader != null) {
            return leader;
        }

        synchronized (this) {
            leader = getLeader();
            long timeoutNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(0L, timeOut));
            long started = System.nanoTime();
            while (leader == null) {
                long remaining = timeoutNanos - (System.nanoTime() - started);
                if (remaining <= 0L) {
                    break;
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(this, Math.min(remaining,
                                                                 TimeUnit.SECONDS.toNanos(1)));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                leader = getLeader();
            }
            return leader;
        }
    }

    public Node getRaftNode() {
        return raftNode;
    }

    /**
     * The last index of this node's raft log when the node started. After a restart jraft
     * applies the log after the last snapshot again, and every entry at or below this index
     * is such a replay; an entry above it is new in this run. A follower may enter apply
     * before start() returns. Wait for the complete context rather than guessing a cutoff.
     * Snapshot callbacks do not consult this cutoff.
     */
    public long getLastLogIndexAtStart() {
        StartupReplay startup = this.startupReplay;
        if (startup != null) {
            startup.awaitPublication();
        }
        return this.lastLogIndexAtStart;
    }

    /**
     * Sets where the TXN peer gate records its confirmations through raft
     */
    public void setTxnPeerRecord(TxnPeerGate.Record record) {
        this.txnPeerRecord = record == null ? TxnPeerGate.Record.NONE : record;
    }

    /**
     * The record with this node added on every write: the leader that records confirmations
     * applies TXN entries itself, and the next leader must not have to probe it
     */
    private static TxnPeerGate.Record withSelf(TxnPeerGate.Record record, String self) {
        return new TxnPeerGate.Record() {
            @Override
            public Set<String> confirmed() {
                return record.confirmed();
            }

            @Override
            public void record(Set<String> confirmed) {
                Set<String> all = new TreeSet<>(confirmed);
                all.add(self);
                record.record(all);
            }
        };
    }

    /**
     * The term of the entry at the index in this node's raft log: 0 when the log does not hold
     * it, -1 when the log cannot be read (no node, or the log manager could not be reached)
     */
    public long getLogTerm(long index) {
        LogManager manager = this.logManager;
        return manager == null ? -1L : manager.getTerm(index);
    }

    /**
     * Fails when a peer of the current configuration is not confirmed to apply the TXN
     * entry, see {@link TxnPeerGate}; does nothing without a node
     *
     * @throws PDException TXN_NOT_PROPOSED
     */
    public void checkTxnPeers() throws PDException {
        TxnPeerGate gate = this.txnPeerGate;
        if (gate == null) {
            return;
        }
        try {
            gate.check();
        } catch (IllegalStateException e) {
            // jraft lists the configuration only on the leader: this node lost the leadership
            // after the leader check of the call, and nothing was proposed
            throw new PDException(Pdpb.ErrorType.TXN_NOT_PROPOSED_VALUE,
                                  "txn not proposed: this PD is not the raft leader any more (" +
                                  e.getMessage() + ")");
        }
    }

    /**
     * Fails when a peer that a configuration about to be installed adds is not confirmed to
     * apply the TXN entry: a peer that joins replays the log, TXN entries included. Peers the
     * change keeps are not probed: they are in the current configuration, so the check before
     * every TXN covers them already, and a kept peer that is down or not upgraded yet must not
     * stop a membership change on a cluster that never sends a TXN. Called before every
     * membership change; does nothing without a node
     *
     * @throws PDException TXN_NOT_PROPOSED, naming the peer
     */
    public void checkTxnPeers(Configuration next) throws PDException {
        TxnPeerGate gate = this.txnPeerGate;
        if (gate == null) {
            return;
        }
        PeerId self = this.config == null ? null : JRaftUtils.getPeerId(this.config.getAddress());
        List<PeerId> current = new ArrayList<>();
        Node node = this.raftNode;
        if (node != null) {
            try {
                current.addAll(node.listPeers());
                current.addAll(node.listLearners());
            } catch (IllegalStateException e) {
                // jraft lists the configuration only on the leader
                throw new PDException(Pdpb.ErrorType.NOT_LEADER_VALUE,
                                      "membership change refused: this PD is not the raft " +
                                      "leader (" + e.getMessage() + ")");
            }
        }
        List<String> endpoints = new ArrayList<>();
        List<PeerId> peers = new ArrayList<>(next.getPeers());
        peers.addAll(next.getLearners());
        for (PeerId peer : peers) {
            boolean kept = current.stream().anyMatch(p -> PeerUtil.isPeerEquals(p, peer));
            if (!kept && !PeerUtil.isPeerEquals(peer, self)) {
                endpoints.add(peer.getEndpoint().toString());
            }
        }
        gate.confirm(endpoints);
    }

    /**
     * The endpoints of the voters and learners of the current configuration, this node
     * left out
     */
    private List<String> otherPeerEndpoints(PeerId self) {
        List<String> endpoints = new ArrayList<>();
        Node node = this.raftNode;
        if (node == null) {
            // Shut down meanwhile: no configuration; the proposal fails without a node
            return endpoints;
        }
        List<PeerId> peers = new ArrayList<>(node.listPeers());
        peers.addAll(node.listLearners());
        for (PeerId peer : peers) {
            if (!PeerUtil.isPeerEquals(peer, self)) {
                endpoints.add(peer.getEndpoint().toString());
            }
        }
        return endpoints;
    }

    /**
     * Wait until this node has applied every entry committed before the call, so a local
     * read that follows sees every write acknowledged before it. jraft's ReadIndex confirms
     * the commit index with a quorum in the current term and runs the closure once the
     * applied index reaches it; a leader elected a moment ago first waits for an entry of
     * its own term to commit, so EAGAIN and EBUSY are retried until the deadline. Bounded by
     * the raft rpc timeout.
     * <p>
     * Never call it on the state machine thread: the closure waits for that thread to apply.
     */
    public void waitReadIndex() throws PDException {
        waitReadIndex(this.config.getRpcTimeout());
    }

    /**
     * {@link #waitReadIndex()} for a read that a write depends on, such as an id counter.
     * Returns the leader term, taken before the wait, for {@link Task#setExpectedTerm(long)}:
     * jraft then rejects the write unless this node is still the leader of that term. A
     * request that read in term 1 and paused could otherwise write its stale result after
     * this node lost the leadership and won it back in term 3, over the writes of term 2.
     */
    public long waitReadIndexInTerm() throws PDException {
        long term = this.stateMachine.getLeaderTerm();
        waitReadIndex();
        if (term > 0L) {
            return term;
        }
        // A leader elected a moment ago is announced when the first entry of its term is
        // applied, which the wait above waited for; wait again inside the announced term
        term = this.stateMachine.getLeaderTerm();
        if (term <= 0L) {
            throw new PDException(Pdpb.ErrorType.NOT_LEADER_VALUE, "Not the raft leader");
        }
        waitReadIndex();
        return term;
    }

    void waitReadIndex(long timeoutMs) throws PDException {
        CompletableFuture<Void> future = new CompletableFuture<>();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        readIndex(future, deadline, 0);
        try {
            future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            // Stops a pending retry
            future.cancel(false);
            Thread.currentThread().interrupt();
            throw new PDException(Pdpb.ErrorType.UNKNOWN_VALUE,
                                  "Interrupted while waiting for the raft read index", e);
        } catch (TimeoutException e) {
            future.cancel(false);
            throw new PDException(Pdpb.ErrorType.UNKNOWN_VALUE,
                                  String.format("Raft read index timed out after %d ms",
                                                timeoutMs));
        } catch (ExecutionException e) {
            if (e.getCause() instanceof PDException failure) {
                throw failure;
            }
            throw new PDException(Pdpb.ErrorType.UNKNOWN_VALUE, e.getCause());
        }
    }

    private void readIndex(CompletableFuture<Void> future, long deadline, int busyRetries) {
        if (future.isDone()) {
            return;
        }
        Node node = this.raftNode;
        if (node == null) {
            future.completeExceptionally(new PDException(Pdpb.ErrorType.NOT_LEADER_VALUE,
                                                         "Raft node is not started"));
            return;
        }
        long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
        if (remaining <= 0L) {
            // The waiter times out at the same deadline and reports how long it waited
            return;
        }
        // Without a timeout the closure fails with ETIMEDOUT after jraft's own default
        // (jraft.read-index.timeout, 2 s), before the caller's deadline
        ReadIndexClosure closure = new ReadIndexClosure(remaining) {
            @Override
            public void run(Status status, long index, byte[] reqCtx) {
                if (status.isOk()) {
                    future.complete(null);
                    return;
                }
                RaftError error = status.getRaftError();
                if (error == RaftError.ETIMEDOUT) {
                    // The closure's own timer, set to the time left: the waiter reports it
                    return;
                }
                // EAGAIN: no entry of the current term committed yet. It clears once the new
                // leader commits, which can take longer than any fixed number of short
                // retries, so retry every 20 ms until the caller's deadline.
                // EBUSY: leadership is being transferred, or jraft's read index queue is
                // full. Retries at a fixed 20 ms would keep a full queue full, so each one
                // waits twice as long as the one before it.
                boolean busy = error == RaftError.EBUSY;
                long delayMs = busy ? READ_INDEX_RETRY_DELAY_MS <<
                                      Math.min(busyRetries, READ_INDEX_BUSY_MAX_SHIFT) :
                               READ_INDEX_RETRY_DELAY_MS;
                long next = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delayMs);
                if ((error == RaftError.EAGAIN || busy) && next - deadline < 0) {
                    int retries = busy ? busyRetries + 1 : 0;
                    READ_INDEX_RETRY.schedule(() -> readIndex(future, deadline, retries),
                                              delayMs, TimeUnit.MILLISECONDS);
                    return;
                }
                // ENODESHUTDOWN and EHOSTDOWN come with the IllegalStateException caught
                // below and may complete the future first, so they map the same way
                int type = error == RaftError.EPERM || error == RaftError.ENODESHUTDOWN ||
                           error == RaftError.EHOSTDOWN ? Pdpb.ErrorType.NOT_LEADER_VALUE :
                           Pdpb.ErrorType.UNKNOWN_VALUE;
                future.completeExceptionally(
                        new PDException(type, "Raft read index failed: " + status));
            }
        };
        try {
            node.readIndex(new byte[0], closure);
        } catch (IllegalStateException e) {
            // jraft throws once the node or its read service is shutting down, after
            // queueing the closure with ENODESHUTDOWN or EHOSTDOWN; turn it into a
            // PDException for getId's callers
            future.completeExceptionally(new PDException(Pdpb.ErrorType.NOT_LEADER_VALUE,
                                                         "Raft node is shutting down", e));
        }
    }

    private boolean peerEquals(PeerId p1, PeerId p2) {
        if (p1 == null && p2 == null) {
            return true;
        }
        if (p1 == null || p2 == null) {
            return false;
        }
        return Objects.equals(p1.getIp(), p2.getIp()) &&
               Objects.equals(p1.getPort(), p2.getPort());
    }

    private Replicator.State getReplicatorState(PeerId peerId) {
        return RaftReflectionUtil.getReplicatorState(this.raftNode, peerId);
    }
}
