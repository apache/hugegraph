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


import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.hugegraph.pd.grpc.Metapb;
import org.apache.hugegraph.pd.grpc.PDGrpc;
import org.apache.hugegraph.pd.grpc.Pdpb;
import org.apache.hugegraph.pd.grpc.watch.HgPdWatchGrpc;
import org.apache.hugegraph.pd.grpc.watch.WatchRequest;
import org.apache.hugegraph.pd.grpc.watch.WatchResponse;
import org.apache.hugegraph.store.grpc.common.OpType;
import org.apache.hugegraph.store.grpc.session.BatchReq;
import org.apache.hugegraph.store.grpc.session.FeedbackRes;
import org.apache.hugegraph.store.grpc.session.HgStoreSessionGrpc;

import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;

/** Exercises the packaged CLI against partition metadata and write replies on loopback. */
final class StoreLoadFixture {

    private static final String GRAPH = "load-fixture";
    private static final String REJECTION = "fixture rejected batch commit";

    public static void main(String[] args) throws Exception {
        Path jar = Path.of(args[0]).toAbsolutePath();
        verifyLoad(jar, false);
        verifyLoad(jar, true);
    }

    private static void verifyLoad(Path jar, boolean mixed) throws Exception {
        Path input = Files.writeString(Path.of("input.tsv"),
                                      "name-甲\tvalue-one\nmalformed\nname-乙\tvalue-two\twith-tab\n"
                                      + "\tno-key\nempty-value\t\n");
        String paths = input.toString();
        if (mixed) {
            paths += "," + Files.writeString(Path.of("rejected.tsv"), "reject-row\tnot-confirmed\n");
        }

        PartitionPeer pd = new PartitionPeer();
        BatchPeer store = new BatchPeer();
        Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(pd).addService(store).addService(new WatchPeer()).build().start();
        pd.address = "127.0.0.1:" + server.getPort();
        Path output = Path.of(mixed ? "mixed.log" : "success.log");
        Process process = null;
        try {
            Path java = Path.of(System.getProperty("java.home"), "bin", "java");
            process = new ProcessBuilder(java.toString(), "-jar", jar.toString(), pd.address,
                                         "load", GRAPH + "|" + paths + "|g+v", "|")
                    .redirectErrorStream(true).redirectOutput(output.toFile()).start();
            require(process.waitFor(20, TimeUnit.SECONDS), "CLI timed out");
            String result = Files.readString(output);
            require(process.exitValue() == (mixed ? 1 : 0), "unexpected CLI exit\n" + result);
            require(result.contains(mixed ? "Load failed after 2 acknowledged entries"
                                          : "Load complete: 2 acknowledged entries, 3 skipped lines"),
                    "unexpected count\n" + result);
            Map<String, String> expected = Map.of("name-甲", "value-one",
                                                  "name-乙", "value-two\twith-tab");
            Map<String, String> rejected = Map.of("reject-row", "not-confirmed");
            require(store.batches.equals(mixed ? Map.of(expected, 1, rejected, 1)
                                                : Map.of(expected, 1)),
                    "unexpected Store write requests\n" + store.batches);
            if (mixed) {
                require(result.contains(REJECTION) && !result.contains("Load complete"),
                        "missing failure cause or false success\n" + result);
            }
            System.out.println(mixed ? "Partial failure: exit 1, two acknowledged entries"
                                     : "Successful load: two acknowledged entries, three skipped");
        } finally {
            if (process != null && process.isAlive()) {
                process.destroyForcibly().waitFor();
            }
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private static final class PartitionPeer extends PDGrpc.PDImplBase {

        private volatile String address;

        @Override
        public void getMembers(Pdpb.GetMembersRequest request,
                               StreamObserver<Pdpb.GetMembersResponse> response) {
            reply(response, Pdpb.GetMembersResponse.newBuilder().setLeader(
                    Metapb.Member.newBuilder().setGrpcUrl(this.address)).build());
        }

        @Override
        public void getCache(Pdpb.GetGraphRequest request,
                             StreamObserver<Pdpb.CacheResponse> response) {
            Metapb.Shard shard = Metapb.Shard.newBuilder().setStoreId(17)
                    .setRole(Metapb.ShardRole.Leader).build();
            reply(response, Pdpb.CacheResponse.newBuilder()
                    .addStores(Metapb.Store.newBuilder().setId(17).setAddress(this.address)
                            .setState(Metapb.StoreState.Up))
                    .addShards(Metapb.ShardGroup.newBuilder().setId(0).addShards(shard))
                    .addGraphs(Metapb.Graph.newBuilder().setGraphName(GRAPH).setPartitionCount(1))
                    .build());
        }

        @Override
        public void getPartitions(Pdpb.GetGraphRequest request,
                                  StreamObserver<Pdpb.CachePartitionResponse> response) {
            reply(response, Pdpb.CachePartitionResponse.newBuilder()
                    .addPartitions(Metapb.Partition.newBuilder().setId(0).setGraphName(GRAPH)
                            .setStartKey(0).setEndKey(65536)).build());
        }
    }

    private static final class WatchPeer extends HgPdWatchGrpc.HgPdWatchImplBase {

        @Override
        public StreamObserver<WatchRequest> watch(StreamObserver<WatchResponse> response) {
            return new StreamObserver<>() {
                @Override
                public void onNext(WatchRequest request) {
                    // Topology is static for these loads.
                }

                @Override
                public void onError(Throwable error) {
                    // The short-lived CLI closes the stream at process exit.
                }

                @Override
                public void onCompleted() {
                    response.onCompleted();
                }
            };
        }
    }

    private static final class BatchPeer extends HgStoreSessionGrpc.HgStoreSessionImplBase {

        private final CountDownLatch accepted = new CountDownLatch(1);
        private final Map<Map<String, String>, Integer> batches = new ConcurrentHashMap<>();

        @Override
        public void batch(BatchReq request, StreamObserver<FeedbackRes> response) {
            require(request.getHeader().getGraph().equals(GRAPH) && request.hasWriteReq(),
                    "expected a Store write for " + GRAPH);
            Map<String, String> batch = new HashMap<>();
            request.getWriteReq().getEntryList().forEach(entry -> {
                require(entry.getTable() == 1 && entry.getOpType() == OpType.OP_TYPE_PUT,
                        "expected a Store vertex PUT");
                String key = entry.getStartKey().getKey().toStringUtf8();
                require(batch.put(key, entry.getValue().toStringUtf8()) == null,
                        "unexpected repeated fixture key " + key);
            });
            this.batches.merge(batch, 1, Integer::sum);
            if (batch.containsKey("reject-row")) {
                try {
                    require(this.accepted.await(10, TimeUnit.SECONDS), "no accepted batch");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    response.onError(Status.INTERNAL.withCause(e).asRuntimeException());
                    return;
                }
                response.onError(Status.CANCELLED.withDescription(REJECTION).asRuntimeException());
            } else {
                reply(response, FeedbackRes.getDefaultInstance());
                this.accepted.countDown();
            }
        }
    }

    private static <T> void reply(StreamObserver<T> response, T value) {
        response.onNext(value);
        response.onCompleted();
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
