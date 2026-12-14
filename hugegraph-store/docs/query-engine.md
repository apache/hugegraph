# Query Engine

HugeGraph Store serves point reads, scans and query pushdown over different gRPC services.
Use the matching service and messages from this checkout when inspecting or developing Store clients.

## Table of Contents

- [Query Processing Overview](#query-processing-overview)
- [Query Pushdown](#query-pushdown)
- [Multi-Partition Queries](#multi-partition-queries)
- [gRPC API Reference](#grpc-api-reference)
- [Query Optimization](#query-optimization)

## Query Processing Overview

The Server plans graph queries. With the HStore backend, the Store client uses PD partition
metadata to route reads to Store nodes. The operation determines what Store receives.

| Operation | Store interface | Result |
| --- | --- | --- |
| Read one key or a list of keys | `HgStoreSession` | One `FeedbackRes` per call |
| Scan a table, prefix or range | `HgStoreStream` | Pages of key-value rows |
| Request an explicit Store query plan | `QueryService` | One or more `QueryResponse` messages, depending on the RPC |
| Scan a partition as graph elements | `graph_pb.GraphStore` | Stream of vertex or edge batches |

Arguments to a graph query do not automatically select the `QueryService` RPC. The
[HStore backend](../../hugegraph-server/hugegraph-hstore/) uses the Store client's
get and scan methods for its backend reads.

## Query Pushdown

### Filter Pushdown

For an explicit Store query, `QueryRequest.condition` carries a serialized HugeGraph
`ConditionQuery` as bytes. The Store filter stage decodes it and tests rows locally.
The surrounding request identifies the graph, table and scan shape.

### Aggregation Pushdown

Use `QueryRequest.functions` to describe aggregations. Each `AggregateFunc`
specifies the function and its argument and initialization type. The protocol
declares `COUNT`, `SUM`, `MIN`, `MAX` and `AVG`. Requests can also select
grouping columns with `group_by`.

The unary `count` RPC scans the requested graph and table on the Store.
Include a `COUNT` function in `QueryRequest.functions`. The encoded count
is in the `Kv.value` returned in `QueryResponse.data`. The RPC ignores request
fields such as `condition` and `check_ttl`. The streaming `query` RPC carries
rows or aggregation results in the same response message. Streaming aggregate
requests with `group_by_schema_label` support a single `COUNT` function.

For `SUM`, `MIN` and `MAX`, Store combines partial results using double-precision
accumulators for both `FLOAT` and `DOUBLE` properties. `MAX` handles groups
containing only negative floating-point values. `SUM` and `AVG` accept
`FLOAT` inputs in their existing double-precision accumulators. `AVG` skips
missing values and returns `NaN` when all values in a group are missing.
For text, `MIN` and `MAX` compare values lexicographically. A partition with only
missing text values contributes no value to either operation, and a group with no
present text values returns `null`.

Floating-point extrema skip `NaN` when a numeric value is present. A group
containing only `NaN` or missing values returns `NaN`. When both signed zeros are
present, `MIN` returns `-0.0` and `MAX` returns `+0.0`.

The aggregate buffer encoding is compatible with version 1.7.0. During a
rolling upgrade, `FLOAT SUM` and `FLOAT AVG` need updated Store producers.
Skipping missing values in `AVG` also requires updating every contributing
Store, regardless of the numeric property type. For corrected text and
floating-point extrema, upgrade the Java clients
issuing these queries and every Store node that can contribute a partial
result. An older Store can lose a valid extremum when partition workers
update the same group. An older Java client can still merge partial results
incorrectly. Both versions can read the same encoding.

Grouped aggregation can still fail when a Store spills its partial results
to disk after exceeding 10,000 in-memory groups.

### Index Pushdown

Use `scan_type` and `scan_type_param` to describe the scan. The protocol
declares `TABLE_SCAN`, `PRIMARY_SCAN`, `INDEX_SCAN` and `NO_SCAN`.
The `indexes` field carries index scan parameters. The Server chooses indexes
when planning ordinary graph queries.

## Multi-Partition Queries

### Partition-Aware Routing

The client obtains partition and Store information from PD. Point operations can
route by owner key. A range or batch scan can touch several partitions according to
the request and the current placement.

### Multi-Partition Iterator

Within a Store, `MultiPartitionIterator` visits its partition IDs in sorted order.
Its `position()` method emits the current partition ID. The `seek()` method
accepts a partition ID followed by an optional key.
At the query protocol level, `QueryRequest.dedup_option` controls whether a plan
requests deduplication. The wire values are `NONE`, `DEDUP`, `LIMIT_DEDUP`
and `PRECISE_DEDUP`.

### Parallel Query Execution

Some client paths dispatch work to multiple Store nodes concurrently. Each Store
reads the partitions assigned to its request, and the caller consumes the returned
results. Actual concurrency depends on partition placement and the selected RPC.

## gRPC API Reference

The tables list wire method names. The linked definitions give field names,
numbers and types for each message.

### HgStoreSession Service

See [store_session.proto](../hg-store-grpc/src/main/proto/store_session.proto).

| RPC | Request | Response | Shape |
| --- | --- | --- | --- |
| `Get2` | `GetReq` | `FeedbackRes` | Unary |
| `BatchGet2` | `BatchGetReq` | `FeedbackRes` | Unary |
| `Batch` | `BatchReq` | `FeedbackRes` | Unary |
| `Table` | `TableReq` | `FeedbackRes` | Unary |
| `Graph` | `GraphReq` | `FeedbackRes` | Unary |
| `Clean` | `CleanReq` | `FeedbackRes` | Unary |

`GetReq` carries a graph header and a `Tk` containing a table, key and code.
`BatchGetReq` carries a table, partition and list of keys. The client inspects
`FeedbackRes.status` and its response variant for a value, key-value list or partition fault.

### HgStoreStream Service

The service bindings are in [HgStoreStreamGrpc.java](../hg-store-grpc/src/main/dev/org/apache/hugegraph/store/grpc/stream/HgStoreStreamGrpc.java).
See [store_stream_meta.proto](../hg-store-grpc/src/main/proto/store_stream_meta.proto) for the scan requests and `KvPageRes`. `ScanBatch2` uses the checked-in [KvStream.java](../hg-store-grpc/src/main/dev/org/apache/hugegraph/store/grpc/stream/KvStream.java) response.

| RPC | Request | Response | Shape |
| --- | --- | --- | --- |
| `Scan` | `ScanStreamReq` | `KvPageRes` | Bidirectional stream |
| `ScanOneShot` | `ScanStreamReq` | `KvPageRes` | Unary |
| `ScanBatch` | `ScanStreamBatchReq` | `KvPageRes` | Bidirectional stream |
| `ScanBatch2` | `ScanStreamBatchReq` | `KvStream` | Bidirectional stream |
| `ScanBatchOneShot` | `ScanStreamBatchReq` | `KvPageRes` | Unary |

### QueryService

See [query.proto](../hg-store-grpc/src/main/proto/query.proto).

| RPC | Request | Response | Shape |
| --- | --- | --- | --- |
| `query` | `QueryRequest` | `QueryResponse` | Bidirectional stream |
| `query0` | `QueryRequest` | `QueryResponse` | Unary |
| `count` | `QueryRequest` | `QueryResponse` | Unary |

`QueryRequest` carries the graph, table, scan parameters, condition bytes, optional
aggregation functions, and paging fields. `QueryResponse` carries `query_id`,
`is_ok`, `is_finished`, `message`, and repeated `Kv` data. Check
`is_ok` for each response and `is_finished` for query completion.

### GraphStore Service

See [graphpb.proto](../hg-store-grpc/src/main/proto/graphpb.proto).

| RPC | Request | Response | Shape |
| --- | --- | --- | --- |
| `ScanPartition` | `ScanPartitionRequest` | `ScanResponse` | Bidirectional stream |

The wire service name is `graph_pb.GraphStore`. Start the scan with the
`scan_request` variant. After consuming each data packet, send a `reply_request`
with its sequence number. `ScanResponse` carries the response header, sequence
number and repeated `vertex` or `edge` elements.

### HgStoreState Service

See [store_state.proto](../hg-store-grpc/src/main/proto/store_state.proto).

| RPC | Request | Response | Shape |
| --- | --- | --- | --- |
| `SubState` | `SubStateReq` | `NodeStateRes` | Server stream |
| `UnsubState` | `SubStateReq` | `google.protobuf.Empty` | Unary |
| `getScanState` | `SubStateReq` | `ScanState` | Unary |
| `getPeers` | `PartitionRequest` | `PeersResponse` | Unary |

`NodeStateRes` carries the node state. `ScanState` reports the Store address
and scan executor metrics, including active tasks and remaining queue capacity.

Use a distinct, nonblank `subId` for each subscription. Both subscription RPCs
return `INVALID_ARGUMENT` for a blank ID. The Store keeps one stream per ID on
each node. Subscribing again with the same ID completes the previous stream.
Cancelling or disconnecting an individual stream removes only that stream.

`UnsubState` completes the stream currently registered for the ID and returns
one `Empty` response. It returns the same response for an inactive ID. Use a new
ID when reconnecting if an unsubscribe from the previous call may still be in
flight. A notification already being sent can finish before stream completion.

## Query Optimization

### Best Practices

1. Use an appropriate graph index for a selective Server query. Confirm the index and
   predicate match before relying on it to reduce scans.
2. Use scan limits and choose the RPC shape that fits the expected result size.
3. Use `count` for an unfiltered full-table count on a Store when the request
   needs no TTL checks. Check the request for filters or TTL requirements
   before choosing this path.
4. Use `BatchGet2` for batches of keys in a partition.

### Query Performance Metrics

Measure latency and result volume with the actual partition layout, filter selectivity
and RocksDB workload. Compare one partition with the relevant multi-partition case.

For monitoring, see the [Operations Guide](operations-guide.md). For RocksDB tuning,
see [Best Practices](best-practices.md).
