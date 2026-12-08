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

package org.apache.hugegraph.store.client.query;

import static org.apache.hugegraph.store.constant.HugeServerTables.IN_EDGE_TABLE;
import static org.apache.hugegraph.store.constant.HugeServerTables.OUT_EDGE_TABLE;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.apache.hugegraph.HugeGraphSupplier;
import org.apache.hugegraph.backend.BackendColumn;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.pd.common.PDException;
import org.apache.hugegraph.pd.common.PartitionUtils;
import org.apache.hugegraph.serializer.BinaryElementSerializer;
import org.apache.hugegraph.serializer.BytesBuffer;
import org.apache.hugegraph.store.HgKvIterator;
import org.apache.hugegraph.store.client.HgStoreNodePartitioner;
import org.apache.hugegraph.store.client.type.HgStoreClientException;
import org.apache.hugegraph.store.grpc.common.Kv;
import org.apache.hugegraph.store.grpc.query.AggregateFunc;
import org.apache.hugegraph.store.grpc.query.AggregationType;
import org.apache.hugegraph.store.grpc.query.DeDupOption;
import org.apache.hugegraph.store.grpc.query.Index;
import org.apache.hugegraph.store.grpc.query.QueryRequest;
import org.apache.hugegraph.store.grpc.query.QueryResponse;
import org.apache.hugegraph.store.grpc.query.QueryResultFormat;
import org.apache.hugegraph.store.grpc.query.ScanType;
import org.apache.hugegraph.store.grpc.query.ScanTypeParam;
import org.apache.hugegraph.store.query.BaseElementComparator;
import org.apache.hugegraph.store.query.KvSerializer;
import org.apache.hugegraph.store.query.QueryTypeParam;
import org.apache.hugegraph.store.query.StoreQueryParam;
import org.apache.hugegraph.store.query.StoreQueryType;
import org.apache.hugegraph.store.query.Tuple2;
import org.apache.hugegraph.store.query.func.AggregationFunctionParam;
import org.apache.hugegraph.store.query.util.KeyUtil;
import org.apache.hugegraph.structure.BaseElement;
import org.apache.hugegraph.structure.KvElement;

import com.google.protobuf.ByteString;

import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class QueryExecutor {

    private final HgStoreNodePartitioner nodePartitioner;

    private static final QueryV2Client client = new QueryV2Client();

    private static final BinaryElementSerializer serializer = new BinaryElementSerializer();

    private final HugeGraphSupplier supplier;

    /**
     * Timeout duration for StreamObserver receiving response
     */
    private long timeout = 60_000;

    /**
     * Used for testing single machine
     */
    private static final ThreadLocal<String> filterStore = new ThreadLocal<>();

    public QueryExecutor(HgStoreNodePartitioner nodePartitioner, HugeGraphSupplier supplier,
                         Long timeout) {
        this.nodePartitioner = nodePartitioner;
        this.supplier = supplier;
        this.timeout = timeout;
    }

    /**
     * Get iterator list based on query condition
     *
     * @param query query parameter
     * @return iterator list
     * @throws PDException throw PDException if any error occurs
     */
    public List<HgKvIterator<BaseElement>> getIterators(StoreQueryParam query) throws PDException {
        QueryResultScope result = new QueryResultScope();
        if (isSimpleQuery(query)) {
            return result.guardAll(getSimpleIterator(query, result));
        }

        List<HgKvIterator<BaseElement>> iterators;

        if (isSimpleCountQuery(query)) {
            iterators = getCountIterator(query, result);
        } else {
            try {
                var tasks = getNodeTasks(query);
                boolean multipleStoreStreams = tasks.size() > 1;
                iterators = tasks.parallelStream()
                        .map(tuple -> getIterator(tuple.getV1(), tuple.getV2().build(),
                                                  multipleStoreStreams, result))
                        .collect(Collectors.toList());
            } catch (RuntimeException | Error failure) {
                result.fail(failure);
                throw failure;
            }
        }

        if (isEmpty(query.getFuncList()) && isEmpty(query.getOrderBy()) && query.getLimit() == 0) {
            return result.guardAll(iterators);
        }

        HgKvIterator<BaseElement> iterator;

        if (!isEmpty(query.getFuncList())) {
            // agg: sort first, and then calculate
            iterator = new StreamSortedIterator<>(iterators, (o1, o2) -> {
                if (o1 == null && o2 == null) {
                    return 0;
                }
                if (o1 != null && o2 != null) {
                    if (o1 instanceof KvElement first && o2 instanceof KvElement second) {
                        try {
                            return first.compareTo(second);
                        } catch (ClassCastException cause) {
                            throw new HgStoreClientException("Incompatible Store grouping keys", cause);
                        }
                    }
                    if (!(o1 instanceof KvElement)) {
                        throw new IllegalStateException(
                                "Expected KvElement but got: " + o1.getClass().getName());
                    }
                    // !(o2 instanceof KvElement)
                    throw new IllegalStateException(
                            "Expected KvElement but got: " + o2.getClass().getName());
                }

                return o1 != null ? 1 : -1;
            }, result::reportMergeFailure);

            iterator = new StreamFinalAggregationIterator<>(iterator, query.getFuncList());
            if (query.getSampleFactor() != 1) {
                // Sampling is not conducted during the process, but performed at the end
                iterator = new StreamSampleIterator<>(iterator, query.getSampleFactor());
            }
        } else if (!isEmpty(query.getOrderBy())) {
            // If sort
            if (query.getSortOrder() != StoreQueryParam.SORT_ORDER.STRICT_ORDER) {
                var comparator = new BaseElementComparator(query.getOrderBy(),
                                                           query.getSortOrder() == StoreQueryParam.SORT_ORDER.ASC);
                iterator = new StreamSortedIterator<>(iterators, (left, right) -> {
                    try {
                        return comparator.compare(left, right);
                    } catch (ClassCastException cause) {
                        throw new HgStoreClientException("Incompatible Store order-by values", cause);
                    }
                }, result::reportMergeFailure);
            } else {
                iterator = new StreamStrictOrderIterator<>(query.getQueryParam(), iterators,
                                                           query.getGraph(), this.nodePartitioner);
            }
        } else {
            // with limit
            iterator = new MultiStreamIterator<>(iterators);
        }

        if (query.getLimit() > 0) {
            iterator = new StreamLimitIterator<>(iterator, query.getLimit());
        }

        return List.of(result.guard(iterator));
    }

    /**
     * Use StreamKvIterator to encapsulate the returned result
     *
     * @param address store node addr
     * @param request initial request
     * @param multipleStoreStreams whether the query opens more than one Store stream
     * @param result lifecycle shared by the Store streams for this query
     * @return iterator result
     */
    private StreamKvIterator<BaseElement> getIterator(String address, QueryRequest request,
                                                      boolean multipleStoreStreams, QueryResultScope result) {
        var stub = client.getQueryServiceStub(address);
        var observer = new CommonKvStreamObserver<QueryResponse, BaseElement>(
                response -> decodeRows(request.getTable(), response, request.getFunctionsCount(),
                                       !QueryResultFormat.returnsTaggedElements(request),
                                       multipleStoreStreams, result),
                QueryExecutor::responseState,
                QueryExecutor::responseErrorMessage);

        observer.setWatcherQueryId(request.getQueryId() + '-' + address);
        stub.query(new ClientResponseObserver<QueryRequest, QueryResponse>() {
            @Override
            public void beforeStart(ClientCallStreamObserver<QueryRequest> requestStream) {
                observer.setRequestSender(ignored -> requestStream.onNext(request));
                observer.setTransferComplete(finished -> {
                    if (finished) {
                        requestStream.onCompleted();
                    } else {
                        requestStream.cancel("Query iterator closed", null);
                    }
                });
            }

            @Override
            public void onNext(QueryResponse response) {
                observer.onNext(response);
            }

            @Override
            public void onError(Throwable error) {
                observer.onError(error);
            }

            @Override
            public void onCompleted() {
                observer.onCompleted();
            }
        });
        observer.setTimeout(this.timeout);

        var itr = new StreamKvIterator<>(b -> observer.clear(), observer::consume);
        result.add(itr);
        observer.sendRequest();
        return itr;
    }

    static ResultState responseState(QueryResponse response) {
        if (!response.getIsOk()) {
            return ResultState.ERROR;
        }
        return response.getIsFinished() ? ResultState.FINISHED : ResultState.IDLE;
    }

    static String responseErrorMessage(QueryResponse response) {
        // A failed response that also marks the stream finished means the server is busy.
        return response.getIsFinished() ? "server is busy" : response.getMessage();
    }

    private static <E> boolean isEmpty(Collection<E> c) {
        return c == null || c.isEmpty();
    }

    // return node addr -> query proto
    // Only split the id scan, and broadcast the rest to all stores
    private List<Tuple2<String, QueryRequest.Builder>> getNodeTasks(StoreQueryParam query) throws
                                                                                           PDException {
        var graph = query.getGraph();
        var stores = this.nodePartitioner.getStores(graph);

        if (stores.isEmpty()) {
            log.warn("no stores found, query: {}", query);
        }

        Map<String, QueryRequest.Builder> tasks = new HashMap<>();

        if (query.getQueryType() == StoreQueryType.PRIMARY_SCAN) {
            // The primary operation is to split the query parameters, primarily focusing on the
            // id scan
            for (var param : query.getQueryParam()) {
                if (param.getCode() != -1) {
                    var addr = this.nodePartitioner.partition(graph, param.getCode());
                    if (!tasks.containsKey(addr)) {
                        tasks.put(addr, fromQuery(query));
                    }
                    tasks.get(addr).addScanTypeParam(fromParam(query.getTable(), param));
                } else {
                    for (String addr : stores) {
                        if (!tasks.containsKey(addr)) {
                            tasks.put(addr, fromQuery(query));
                        }
                        tasks.get(addr).addScanTypeParam(fromParam(query.getTable(), param));
                    }
                }
            }
        } else {
            for (String addr : stores) {
                tasks.computeIfAbsent(addr, t -> fromQuery(query));
            }
        }

        if (filterStore.get() != null) {
            String filterStoreStr = filterStore.get();
            return tasks.containsKey(filterStoreStr) ?
                   List.of(Tuple2.of(filterStoreStr, tasks.get(filterStoreStr))) : List.of();
        }

        return tasks.entrySet().stream()
                    .map(entry -> Tuple2.of(entry.getKey(), entry.getValue()))
                    .collect(Collectors.toList());
    }

    /**
     * Build QueryRequest.Builder object from query param
     *
     * @param query query param
     * @return QueryRequest.Builder
     */
    private static QueryRequest.Builder fromQuery(StoreQueryParam query) {
        var builder = QueryRequest.newBuilder()
                                  .setQueryId(query.getQueryId())
                                  .setGraph(query.getGraph())
                                  .setTable(query.getTable())
                                  .addAllFunctions(getAggregationProto(query.getFuncList()))
                                  .addAllProperty(idToBytes(query.getProperties().getPropertyIds()))
                                  .setNullProperty(query.getProperties().isEmptyId())
                                  .addAllGroupBy(idToBytes(query.getGroupBy()))
                                  .addAllOrderBy(idToBytes(query.getOrderBy()))
                                  .addAllHaving(getOrCreate(query.getHaving()))
                                  .setScanType(ScanType.forNumber(query.getQueryType().ordinal()))
                                  // .addAllScanTypeParam(fromParams(query.getTable(), query
                                  // .getQueryParam()))
                                  .setDedupOption(
                                          DeDupOption.forNumber(query.getDedupOption().ordinal()))
                                  .setOffset(query.getOffset())
                                  .addAllOlapProperty(idToBytes(query.getOlapProperties()))
                                  .setLoadPropertyFromIndex(query.isLoadPropertyFromIndex())
                                  .setGroupBySchemaLabel(query.isGroupBySchemaLabel());

        if (query.getSortOrder() != StoreQueryParam.SORT_ORDER.STRICT_ORDER) {
            builder.setSortOrder(query.getSortOrder() == StoreQueryParam.SORT_ORDER.ASC);
        }

        // When a count doesn't require a reverse lookup (no deduplication or union needed),
        // change it to NO_SCAN. Each result set will have a size of 1 (all are index scans)
        if (query.getQueryType() == StoreQueryType.INDEX_SCAN
            && query.getDedupOption() == StoreQueryParam.DEDUP_OPTION.NONE) {
            if (!isEmpty(query.getFuncList()) &&
                query.getFuncList().stream().allMatch(f -> f.getFunctionType() ==
                                                           AggregationFunctionParam.AggregationFunctionType.COUNT) &&
                query.getConditionQuery() == null) {
                if (query.getIndexes().stream()
                         .allMatch(i -> i.size() == 1 && i.get(0).isIndexScan())) {
                    log.info("trans query id {} from INDEX_SCAN to NO_SCAN", query.getQueryId());
                    builder.setScanType(ScanType.NO_SCAN);
                }
            }
        }

        if (query.getConditionQuery() != null) {
            builder.setCondition(ByteString.copyFrom(query.getConditionQuery().bytes()));
        }

        if (query.getPosition() != null) {
            builder.setPosition(ByteString.copyFrom(query.getPosition()));
        }

        // sample and limit are set to default when has function list.
        builder.setSampleFactor(isEmpty(query.getFuncList()) ? query.getSampleFactor() : 1.0);
        builder.setLimit(isEmpty(query.getFuncList()) ? query.getLimit() : 0);

        if (query.getIndexes() != null) {
            builder.addAllIndexes(fromIndex(query.getIndexes()));
        }

        builder.setCheckTtl(query.isCheckTTL());

        return builder;
    }

    private static ScanTypeParam fromParam(String table, QueryTypeParam param) {
        var builder = ScanTypeParam.newBuilder()
                                   .setKeyStart(ByteString.copyFrom(param.getStart()))
                                   .setScanBoundary(param.getBoundary())
                                   .setIsPrefix(param.isPrefix())
                                   .setIsSecondaryIndex(param.isSecondaryIndex());

        if (param.getEnd() != null) {
            builder.setKeyEnd(ByteString.copyFrom(param.getEnd()));
        }

        if (param.isIdScan() && param.getCode() == -1) {
            builder.setCode(
                    PartitionUtils.calcHashcode(KeyUtil.getOwnerKey(table, param.getStart())));
        } else {
            builder.setCode(param.getCode());
        }

        if (param.getIdPrefix() != null) {
            builder.setIdPrefix(ByteString.copyFrom(param.getIdPrefix()));
        }
        return builder.build();
    }

    private static List<ScanTypeParam> fromParams(String table, List<QueryTypeParam> params) {
        if (isEmpty(params)) {
            return new ArrayList<>();
        }
        return params.stream().map(p -> fromParam(table, p)).collect(Collectors.toList());
    }

    private static List<Index> fromIndex(List<List<QueryTypeParam>> indexes) {
        return indexes.stream()
                      .map(x -> Index.newBuilder().addAllParams(fromParams("", x)).build())
                      .collect(Collectors.toList());
    }

    private static List<AggregateFunc> getAggregationProto(
            List<AggregationFunctionParam> aggParams) {
        if (isEmpty(aggParams)) {
            return new ArrayList<>();
        }
        return aggParams.stream().map(param -> {

            var builder = AggregateFunc.newBuilder();

            builder.setFuncType(AggregationType.forNumber(param.getFunctionType().ordinal()));

            if (param.getField() != null) {
                builder.setField(idToBytes(param.getField()));
            }

            if (param.getFieldType() != null) {
                builder.setType(param.getFieldType().getGenericType());
            }
            return builder.build();
        }).collect(Collectors.toList());
    }

    private static List<ByteString> idToBytes(List<Id> ids) {
        if (isEmpty(ids)) {
            return new ArrayList<>();
        }

        return ids.stream().map(QueryExecutor::idToBytes).collect(Collectors.toList());
    }

    public static ByteString idToBytes(Id id) {
        BytesBuffer buffer = BytesBuffer.allocate(2);
        buffer.writeId(id);
        return ByteString.copyFrom(buffer.bytes());
    }

    private static <E> List<E> getOrCreate(List<E> list) {
        if (list != null) {
            return list;
        }
        return new ArrayList<>();
    }

    private HgKvIterator<BaseElement> decodeRows(String table, QueryResponse response, int aggregates,
                                                 boolean schemaRow, boolean multipleStoreStreams,
                                                 QueryResultScope result) {
        Iterator<Kv> rows = response.getDataList().iterator();
        return new HgKvIterator<>() {
            @Override
            public boolean hasNext() {
                return result.failure == null && rows.hasNext();
            }

            @Override
            public BaseElement next() {
                if (result.failure != null) {
                    throw new NoSuchElementException();
                }
                Kv row = rows.next();
                BaseElement decoded;
                try {
                    decoded = fromKv(table, row, aggregates > 0, schemaRow);
                    if (decoded instanceof KvElement aggregate) {
                        if (multipleStoreStreams && aggregate.getKeys().contains(null)) {
                            // Store and client ordering of null keys can differ during a streaming merge.
                            throw new IllegalArgumentException("Store returned a null grouping key");
                        }
                        if (aggregate.getValues() == null || aggregate.getValues().size() != aggregates) {
                            throw new IllegalArgumentException("Invalid number of Store aggregate values");
                        }
                    }
                } catch (RuntimeException cause) {
                    var failure = new HgStoreClientException(
                            "Failed to decode a Store query row for " + table, cause);
                    result.fail(failure);
                    throw result.primaryFailure(failure);
                }
                result.checkFailure();
                return decoded;
            }
        };
    }

    private BaseElement fromKv(String table, Kv kv, boolean isAgg, boolean schemaRow) {
        if (isAgg) {
            return KvElement.of(KvSerializer.fromBytes(kv.getKey().toByteArray()),
                                KvSerializer.fromObjectBytes(kv.getValue().toByteArray()));
        }

        var backendColumn = BackendColumn.of(kv.getKey().toByteArray(), kv.getValue().toByteArray());
        if (IN_EDGE_TABLE.equals(table) || OUT_EDGE_TABLE.equals(table)) {
            return schemaRow ? serializer.parseSchemaEdge(this.supplier, backendColumn, null, true) :
                   serializer.parseEdge(this.supplier, backendColumn, null, true);
        }
        return schemaRow ? serializer.parseSchemaVertex(this.supplier, backendColumn, null) :
               serializer.parseVertex(this.supplier, backendColumn, null);
    }

    /**
     * execute plan is empty, simple query
     *
     * @param param query param
     * @return true if id simple scan query
     */
    private boolean isSimpleQuery(StoreQueryParam param) {
        if (param.getQueryType() == StoreQueryType.PRIMARY_SCAN && !param.isCheckTTL() &&
            param.getLimit() == 0) {
            // all id scan:
            if (param.getQueryParam().stream().allMatch(QueryTypeParam::isIdScan)) {
                return isEmpty(param.getFuncList()) &&
                       isEmpty(param.getOrderBy()) &&
                       isEmpty(param.getGroupBy()) &&
                       isEmpty(param.getOlapProperties()) &&
                       !param.getProperties().needSerialize() &&
                       param.getConditionQuery() == null &&
                       param.getSampleFactor() == 1.0;
            }
        }

        return false;
    }

    /**
     * Judge if it is a simple agg query
     *
     * @param param query param
     * @return true if it is a simple agg query, false if not
     */
    private boolean isSimpleCountQuery(StoreQueryParam param) {
        if (param.getQueryType() == StoreQueryType.TABLE_SCAN && (!isEmpty(param.getFuncList()))) {
            return param.getFuncList()
                        .stream()
                        .allMatch(f -> f.getFunctionType() ==
                                       AggregationFunctionParam.AggregationFunctionType.COUNT)
                   && isEmpty(param.getGroupBy())
                   && isEmpty(param.getOrderBy())
                   && param.getConditionQuery() == null
                   && !param.isGroupBySchemaLabel()
                   && !param.isCheckTTL();
        }

        return false;
    }

    /**
     * Get simple iterator from query param
     *
     * @param query query param
     * @return List contains BaseElement
     * @throws PDException if failed
     */
    private List<HgKvIterator<BaseElement>> getSimpleIterator(StoreQueryParam query,
                                                              QueryResultScope result) throws PDException {

        return getNodeTasks(query).parallelStream()
                                  .map(entry -> {
                                      var stub = client.getQueryServiceBlockingStub(entry.getV1());
                                      var response = stub.query0(entry.getV2().build());
                                      if (!response.getIsOk()) {
                                          throw new RuntimeException(response.getMessage());
                                      }

                                      return decodeRows(query.getTable(), response, 0, true, false, result);
                                  })
                                  .collect(Collectors.toList());
    }

    /**
     * Get an iterator for the count of elements in the query result
     *
     * @param query query param
     * @return List contains count iterator
     * @throws PDException if failed
     */
    private List<HgKvIterator<BaseElement>> getCountIterator(StoreQueryParam query,
                                                             QueryResultScope result) throws PDException {

        var tasks = getNodeTasks(query);
        boolean multipleStoreStreams = tasks.size() > 1;
        return tasks.parallelStream()
                    .map(entry -> {
                        var stub = client.getQueryServiceBlockingStub(entry.getV1())
                                         .withDeadlineAfter(3600, TimeUnit.SECONDS);
                        var response = stub.count(entry.getV2().build());
                        if (!response.getIsOk()) {
                            throw new RuntimeException(response.getMessage());
                        }

                        return decodeRows(query.getTable(), response, query.getFuncList().size(),
                                          false, multipleStoreStreams, result);
                    })
                    .collect(Collectors.toList());
    }

    static final class QueryResultScope {

        private final List<StreamKvIterator<BaseElement>> streams = new ArrayList<>();
        private final CompletableFuture<Void> cleanupComplete = new CompletableFuture<>();
        private volatile Throwable failure;

        void add(StreamKvIterator<BaseElement> stream) {
            synchronized (this) {
                if (this.failure == null) {
                    this.streams.add(stream);
                    return;
                }
            }
            closeStream(stream, this.failure);
        }

        void fail(Throwable failure) {
            List<StreamKvIterator<BaseElement>> active;
            synchronized (this) {
                if (this.failure != null) {
                    if (this.failure != failure) {
                        this.failure.addSuppressed(failure);
                    }
                    return;
                }
                this.failure = failure;
                active = new ArrayList<>(this.streams);
                this.streams.clear();
            }
            try {
                for (var stream : active) {
                    closeStream(stream, failure);
                }
            } finally {
                this.cleanupComplete.complete(null);
            }
        }

        private static void closeStream(StreamKvIterator<BaseElement> stream, Throwable failure) {
            try {
                stream.close();
            } catch (RuntimeException | Error closeFailure) {
                if (closeFailure != failure) {
                    failure.addSuppressed(closeFailure);
                }
            }
        }

        private RuntimeException reportMergeFailure(RuntimeException observed) {
            if (observed instanceof HgStoreClientException) {
                fail(observed);
            }
            return primaryFailure(observed);
        }

        private RuntimeException primaryFailure(RuntimeException observed) {
            if (this.failure instanceof RuntimeException primary) {
                this.cleanupComplete.join();
                return primary;
            }
            return observed;
        }

        void checkFailure() {
            if (this.failure instanceof RuntimeException primary) {
                this.cleanupComplete.join();
                throw primary;
            }
        }

        List<HgKvIterator<BaseElement>> guardAll(List<HgKvIterator<BaseElement>> iterators) {
            return iterators.stream().map(this::guard).collect(Collectors.toList());
        }

        HgKvIterator<BaseElement> guard(HgKvIterator<BaseElement> iterator) {
            return new HgKvIterator<>() {
                private boolean failureReported;

                private void reportFailure() {
                    if (!this.failureReported && QueryResultScope.this.failure instanceof RuntimeException primary) {
                        this.failureReported = true;
                        throw primaryFailure(primary);
                    }
                }

                private RuntimeException report(RuntimeException observed) {
                    if (observed instanceof HgStoreClientException && QueryResultScope.this.failure == null) {
                        fail(observed);
                    }
                    if (QueryResultScope.this.failure != null) {
                        this.failureReported = true;
                    }
                    return primaryFailure(observed);
                }

                @Override
                public boolean hasNext() {
                    if (QueryResultScope.this.failure != null) {
                        this.reportFailure();
                        return false;
                    }
                    boolean more;
                    try {
                        more = iterator.hasNext();
                    } catch (RuntimeException observed) {
                        throw this.report(observed);
                    }
                    this.reportFailure();
                    return more;
                }

                @Override
                public BaseElement next() {
                    if (QueryResultScope.this.failure != null) {
                        this.reportFailure();
                        throw new NoSuchElementException();
                    }
                    BaseElement row;
                    try {
                        row = iterator.next();
                    } catch (RuntimeException observed) {
                        throw this.report(observed);
                    }
                    this.reportFailure();
                    return row;
                }

                @Override
                public void close() {
                    iterator.close();
                }

                private <T> T metadata(Supplier<T> accessor) {
                    try {
                        QueryResultScope.this.checkFailure();
                        T value = accessor.get();
                        QueryResultScope.this.checkFailure();
                        return value;
                    } catch (RuntimeException observed) {
                        // A metadata accessor can initialize a merge that records its own failure.
                        this.reportFailure();
                        throw primaryFailure(observed);
                    }
                }

                @Override
                public byte[] key() {
                    return this.metadata(iterator::key);
                }

                @Override
                public byte[] value() {
                    return this.metadata(iterator::value);
                }

                @Override
                public byte[] position() {
                    return this.metadata(iterator::position);
                }

                @Override
                public void seek(byte[] position) {
                    this.metadata(() -> {
                        iterator.seek(position);
                        return null;
                    });
                }
            };
        }
    }
}
