# HugeGraph Server

<!-- TODO: update release image tags and version examples after 1.8.0 is published. -->

HugeGraph Server consists of two layers of functionality: the graph engine layer, and the storage layer.

- Graph Engine Layer:
  - REST Server: Provides a RESTful API for querying graph/schema information, supports the [Gremlin](https://tinkerpop.apache.org/gremlin.html) and [Cypher](https://en.wikipedia.org/wiki/Cypher) query languages, and offers APIs for service monitoring and operations.
  - See [Cypher HTTP contracts](../docs/server-runtime.md#cypher-http-contracts) for request forms, verified behavior, and
    unverified scope.
  - See [REST Gremlin execution](../docs/gremlin-rest-execution.md) for automatic local in-process
    execution, supported configurations and compatibility boundaries.
  - Graph Engine: Supports both OLTP and OLAP graph computation types, with OLTP implementing the [Apache TinkerPop3](https://tinkerpop.apache.org) framework.
  - Backend Interface: Implements the storage of graph data to the backend.

- Storage Layer:
  - Storage Backend: Includes RocksDB (default, embedded), HStore (distributed), HBase (deprecated and planned for removal in 2.0), and the test-only Memory backend. Users can extend custom backends without modifying the existing source code.

See [launcher GC options](../docs/server-runtime.md#launcher-gc-options) for explicit collector selection
and caller JVM tuning.
See [cache RPC graph lifecycle](../docs/server-runtime.md#cache-rpc-graph-lifecycle) for dynamic
graph registration, resource cleanup and notification delivery limits.
See [local loading ownership](../docs/server-runtime.md#local-loading-ownership) for
concurrent import mode protection and its compatibility limits.
See [pairwise same neighbors](../docs/same-neighbors-batch.md) for the batch traverser request and response.

## Backend Evolution and Compatibility

The current mainline does not include implementations for the historical backends. The following timeline distinguishes current support from legacy compatibility guidance:

```text
┌─────────────────────────┐     ┌─────────────────────────┐     ┌─────────────────────────┐
│           1.0           │     │           1.5           │     │           2.x           │
│     Historical era      │     │ Compatibility boundary  │     │     Future roadmap      │
│                         │     │            ↓            │     │                         │
│    MySQL · PostgreSQL   │────▶│    1.7–2.0 mainline     │────▶│    RocksDB · HStore     │
│   Cassandra · ScyllaDB  │     │    RocksDB · HStore     │     │                         │
│       Palo · HBase      │     │    HBase: deprecated    │     │    (HBase: removed)     │
└─────────────────────────┘     └─────────────────────────┘     └─────────────────────────┘
```

Memory remains a test-only backend throughout. Historical backend users must operate and
maintain a compatible release; these implementations are not restored to the current source
tree or distribution packages.

## Readiness endpoint

`GET /readiness` answers `200` while this Server can serve graph traffic and `503` otherwise. It is
unauthenticated and needs no graphspace prefix, so a Kubernetes `httpGet` probe can call it as is. The
JSON body carries `ready`, `storage` (`embedded`, `hstore`, `hbase`, or a comma-separated list), a
`reason`, whether the answer was `cached`, and one `probes` entry per probed backend configuration
(backend, `ready`, `reason`); it carries no addresses and no graph names.

What ready means:

- `embedded`: no graph on a remote storage; ready once the REST layer is up.
- `hstore`: this Server knows a Store list and at least one Store answers a direct status ping
  (`HgStoreState.getScanState`). A Store whose status answers while its raft or partition path is
  broken is not detected.
- `hbase`: every table of the graph (schema store, graph store, system store) exists, is enabled and
  is available.
- A configured graph that failed to load at startup makes the Server not ready whatever its backend
  (`reason` says how many, `failed_graphs` carries the count, `failed_backends` the backends of the
  failed configs, and `storage` includes them). The gate holds until the Server restarts or a graph of
  that name is created through the graphs API (which replaces the failed load).

Graphs that share a backend configuration (the same `pd.peers`; for hbase every graph is its own
scope, since the table namespace is derived from the graph name) share one probe; independent
configurations are probed side by side within one time budget and the Server is ready only when all
of them are.

Options in `rest-server.properties`:

| option | default | meaning |
|---|---|---|
| `readiness.timeout` | `1000` | time budget of one probe in ms; a backend that does not answer within it reads as not ready |
| `readiness.cache_ttl` | `2000` | a probe result is reused for this many ms |
| `readiness.max_waiters` | `16` | callers that may wait for the probe in flight; beyond it a caller gets `503` at once |

## Docker

### Standalone Mode

```bash
docker run -itd --name=hugegraph -p 8080:8080 hugegraph/hugegraph:1.7.0
```

> Use release tags (e.g., `1.7.0`) for stable deployments. The `latest` tag is intended for testing or development only.

### Distributed Mode (PD + Store + Server)

For a full distributed deployment, use the compose file in the `docker/` directory at the repository root:

```bash
cd docker
HUGEGRAPH_VERSION=1.7.0 docker compose -f docker-compose-3pd-3store-3server.yml up -d
```

See [docker/README.md](../docker/README.md) for the full setup guide.

## Map Microbenchmarks

Build the local JMH artifact with Java 17 from the repository root. The build skips running tests
and still compiles the benchmark sources.

```bash
mvn -pl hugegraph-server/hugegraph-test -am -P microbenchmarks,memory \
  -DskipTests -Dskip-assembly-hugegraph -Dskip-tar-package package
java -jar hugegraph-server/hugegraph-test/target/microbenchmarks.jar -l
```

Run a short smoke with a bounded heap:

```bash
java -jar hugegraph-server/hugegraph-test/target/microbenchmarks.jar \
  MapRandomGetPutThroughputTest -p MAP_CAPACITY=1000 -wi 0 -i 1 -r 200ms -f 1 -t 2 \
  -jvmArgs '-Xms128m -Xmx256m' -foe true
```

At the start of each JMH iteration, the worker index and iteration number determine the
seed. All variants draw keys from `0` through `MAP_CAPACITY - 1` and average 90% reads
and 10% writes. Each write draws a new nonnegative value from that worker's sequence.

Map creation happens once per trial, outside measured operations. The maps retain their
contents through warmup and measurement and can keep growing during measurement. JMH can
run operations before the timed portion of each iteration, so timed samples can begin at
different offsets. Compare mixed-operation throughput with the same capacity, thread count
and warmup settings.

In the results, `randomGetPutOfIntMapBySegmentsWithInitCap` uses
`min(MAP_CAPACITY, 8)` segments independently of the worker count. The default segmented
map selected by `CollectionFactory.newIntMap()` uses a CPU-dependent segment count.

To verify the workload without running JMH, run the focused unit test:

```bash
mvn -pl hugegraph-server/hugegraph-test -am -P 'memory,!core-test' \
  -Dtest=MapRandomGetPutWorkloadTest test
```

## RISC-V Development and Testing

The [RISC-V Server CI](../.github/workflows/riscv64-ci.yml) validates a RocksDB-only Server build and runtime smoke test on 64-bit Linux RISC-V through QEMU. It is a correctness check,
not a performance benchmark. (other backends & non-64-bit Linux RISC-V environments are out of scope)
