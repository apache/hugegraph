# HugeGraph Store

[![License](https://img.shields.io/badge/license-Apache%202-0E78BA.svg)](https://www.apache.org/licenses/LICENSE-2.0.html)
[![Version](https://img.shields.io/badge/version-1.7.0-blue)](https://github.com/apache/hugegraph)

<!-- TODO: update the version badge and release examples after 1.8.0 is published. -->

> **Note**: From revision 1.5.0, the HugeGraph-Store code has been adapted to this location.

## Overview

HugeGraph Store is a distributed storage backend for HugeGraph that provides high availability, horizontal scalability, and strong consistency for production graph database deployments. Built on RocksDB and Apache JRaft, it serves as the data plane for large-scale graph workloads requiring enterprise-grade reliability.

### Core Capabilities

- **Distributed Storage**: Hash-based partitioning with automatic data distribution across multiple Store nodes
- **High Availability**: Multi-replica data replication using Raft consensus, tolerating node failures without data loss
- **Horizontal Scalability**: Dynamic partition allocation and rebalancing for seamless cluster expansion
- **Query Optimization**: Advanced query pushdown (filter, aggregation, index) and multi-partition parallel execution
- **Metadata Coordination**: Tight integration with HugeGraph PD for cluster management and service discovery
- **High Performance**: gRPC-based communication with streaming support for large result sets

### Technology Stack

- **Storage Engine**: RocksDB 8.10.2 (see the [upgrade guidance](../docs/storage-lifecycle.md#runtime-compatibility-and-upgrades))
- **Consensus Protocol**: Apache JRaft (Ant Financial's Raft implementation)
- **RPC Framework**: gRPC + Protocol Buffers
- **Deployment**: Java 17 (currently supported release), Docker/Kubernetes support

### When to Use HugeGraph Store

**Use Store for**:
- Production deployments requiring high availability (99.9%+ uptime)
- Workloads exceeding single-node storage capacity (100GB+)
- Multi-tenant or high-concurrency scenarios (1000+ QPS)
- Environments requiring horizontal scalability and fault tolerance

**Use RocksDB Backend for**:
- Development and testing environments
- Single-node deployments with moderate data size (<100GB)
- Embedded scenarios where simplicity is preferred over distribution

---

## Architecture

HugeGraph Store is a Maven multi-module project consisting of 9 modules:

| Module | Description |
|--------|-------------|
| **hg-store-grpc** | gRPC protocol definitions (7 `.proto` files) and generated Java stubs for Store communication |
| **hg-store-common** | Shared utilities, query abstractions, constants, and buffer management |
| **hg-store-rocksdb** | RocksDB abstraction layer with session management and optimized scan iterators |
| **hg-store-core** | Core storage engine: partition management, Raft integration, metadata coordination, business logic |
| **hg-store-client** | Java client library for applications to connect to Store cluster and perform operations |
| **hg-store-node** | Store node server implementation with gRPC services, Raft coordination, and PD integration |
| **hg-store-cli** | Command-line utilities for Store administration and debugging |
| **hg-store-test** | Comprehensive unit and integration tests for all Store components |
| **hg-store-dist** | Distribution assembly: packaging, configuration templates, startup scripts |

### Three-Tier Architecture

```
Client Layer (hugegraph-server)
    ↓ (hg-store-client connects via gRPC)
Store Node Layer (hg-store-node)
    ├─ gRPC Services (Session, Query, State)
    ├─ Partition Engines (each partition = one Raft group)
    └─ PD Integration (heartbeat, partition assignment)
         ↓
Storage Engine Layer (hg-store-core + hg-store-rocksdb)
    ├─ HgStoreEngine (manages all partition engines)
    ├─ PartitionEngine (per-partition Raft state machine)
    └─ RocksDB (persistent storage)
```

### Key Architectural Features

- **Partition-based Distribution**: Data is split into partitions (default: hash-based) and distributed across Store nodes
- **Raft Consensus per Partition**: Each partition is a separate Raft group with 1-3 replicas (typically 3 in production)
- **PD Coordination**: Store nodes register with PD for partition assignment, metadata synchronization, and health monitoring
- **Query Pushdown**: Filters, aggregations, and index scans are pushed to Store nodes for parallel execution

For detailed architecture, Raft consensus mechanisms, and partition management, see [Distributed Architecture](docs/distributed-architecture.md).

---

For lightweight Raft dashboard counters and the detailed metrics contract, see
[Store monitoring metrics](docs/monitoring.md).

## Upgrading from 1.7

Before starting 1.8 on existing HStore data, follow the [GraphID upgrade checks and recovery guide](../docs/graphid-upgrade.md). The Store distribution includes a read-only `bin/hugegraph-store-check.sh --check` command.

## Quick Start

### Prerequisites

- **Java**: 17 (currently the only supported release)
- **Maven**: 3.6.3 or higher
- **HugeGraph PD Cluster**: Store requires a running PD cluster for metadata coordination (see [PD README](../hugegraph-pd/README.md))
- **Disk Space**: At least 10GB per Store node for data and Raft logs
- **Network**: Low-latency network (<5ms) between Store nodes for Raft consensus

### Build

**Important**: Build `hugegraph-struct` first, as it's a required dependency.

From the project root:

```bash
# Build struct module
mvn install -pl hugegraph-struct -am -DskipTests

# Build Store and all dependencies
mvn clean package -pl hugegraph-store/hg-store-dist -am -DskipTests
```

The assembled distribution will be available at:
```
hugegraph-store/apache-hugegraph-store-<version>/lib/hg-store-node-<version>.jar
```

The Node module keeps a regular JAR for development dependencies and attaches its
Spring Boot executable as `hg-store-node-<version>-exec.jar`. The distribution
uses the executable JAR with the filename shown above, so the start script is
unchanged. To run the Store server tests through the package phase:

```bash
mvn clean package -pl hugegraph-store/hg-store-test -am -Pstore-server-test
```

### Configuration

Extract the distribution package and edit `conf/application.yml`:

#### Core Settings

| Parameter | Default | Description |
|-----------|---------|-------------|
| `pdserver.address` | `localhost:8686` | **Required**: PD cluster endpoints (comma-separated, e.g., `192.168.1.10:8686,192.168.1.11:8686`) |
| `grpc.host` | `127.0.0.1` | gRPC server bind address (**use actual IP for production**) |
| `grpc.port` | `8500` | gRPC server port for client connections |
| `raft.address` | `127.0.0.1:8510` | Raft service address for this Store node |
| `raft.rpc-connect-timeout` | `500` | Timeout for opening a raft connection to another Store, in milliseconds. Set it to `1000`, the fixed value of earlier versions, when a round trip between two Stores takes more than 250 ms, see [Connect Timeout](docs/distributed-architecture.md#connect-timeout) |
| `raft.snapshotInterval` | `1800` | Raft snapshot interval in seconds (30 minutes) |
| `raft.maxSegmentFileSize` | `1073741824` | Maximum bytes per newly allocated segment log file when `raft.useRocksDBSegmentLogStorage=true`; nonempty files retain their size and incompatible blank allocations are isolated on restart |
| `server.port` | `8520` | REST API port for management and metrics |
| `app.data-path` | `./storage` | Directory for RocksDB data storage (supports multiple paths for multi-disk setups) |
| `app.fake-pd` | `false` | Enable built-in PD mode for standalone testing (not for production) |

#### Development REST routes

Store leaves its `/test` routes unregistered by default. To use them in an isolated
development instance, append `-Dapp.debug-rest.enabled=true` to the Store service's
local `JDK_JAVA_OPTIONS` and restart Store. Set it in the service environment if
it should survive restarts. The switch is read from the Store JVM only. Regular
management, health and metrics routes use their existing settings.

#### Single-Node Development Example (with fake-pd)

```yaml
pdserver:
  address: localhost:8686  # Ignored when fake-pd is true

grpc:
  host: 127.0.0.1
  port: 8500

raft:
  address: 127.0.0.1:8510
  snapshotInterval: 1800

server:
  port: 8520

app:
  data-path: ./storage
  fake-pd: true  # Built-in PD mode (development only)
```

#### 3-Node Cluster Example (production)

**Prerequisites**: A running 3-node PD cluster at `192.168.1.10:8686`, `192.168.1.11:8686`, `192.168.1.12:8686`

**Store Node 1** (`192.168.1.20`):
```yaml
pdserver:
  address: 192.168.1.10:8686,192.168.1.11:8686,192.168.1.12:8686

grpc:
  host: 192.168.1.20
  port: 8500

raft:
  address: 192.168.1.20:8510

app:
  data-path: ./storage
  fake-pd: false
```

**Store Node 2** (`192.168.1.21`):
```yaml
pdserver:
  address: 192.168.1.10:8686,192.168.1.11:8686,192.168.1.12:8686

grpc:
  host: 192.168.1.21
  port: 8500

raft:
  address: 192.168.1.21:8510

app:
  data-path: ./storage
  fake-pd: false
```

**Store Node 3** (`192.168.1.22`):
```yaml
pdserver:
  address: 192.168.1.10:8686,192.168.1.11:8686,192.168.1.12:8686

grpc:
  host: 192.168.1.22
  port: 8500

raft:
  address: 192.168.1.22:8510

app:
  data-path: ./storage
  fake-pd: false
```

For detailed configuration options, RocksDB tuning, and deployment topologies, see [Deployment Guide](docs/deployment-guide.md).

### Run

Start the Store server:

```bash
# Replace {version} with your hugegraph version
# For historical 1.7.0 and earlier releases, use
# apache-hugegraph-store-incubating-{version} instead.
cd apache-hugegraph-store-{version}

# Start Store node
bin/start-hugegraph-store.sh

# Stop Store node
bin/stop-hugegraph-store.sh

# Restart Store node
bin/restart-hugegraph-store.sh
```

#### Startup Options

```bash
bin/start-hugegraph-store.sh [-c CONF_DIR] [-l LOGS_DIR] [-i PID_FILE] [-o PLUGINS_DIR] \
    [-g GC_TYPE] [-j "JVM_OPTIONS"] [-d DAEMON]
```

- `-c`: Conf directory (default: `conf` under the install root). Resolved to an
  absolute path if relative; must already exist (it is read, never created).
- `-l`: Logs directory (default: `logs` under the install root). Resolved to an
  absolute path if relative; created if missing.
- `-i`: PID file (default: `bin/pid` under the install root). Resolved to an
  absolute path if relative; its parent directory is created if missing by
  `start-hugegraph-store.sh` (and `restart-hugegraph-store.sh`, which
  pre-validates the override before restarting). `stop-hugegraph-store.sh`
  resolves the same `-i` path read-only, without creating it.
- `-o`: Plugins directory (default: `plugins` under the install root). Resolved
  to an absolute path if relative; created if missing. Its contents are joined
  into a `:`-separated CLASSPATH, so avoid `:`/`;` in this path.
- `-g`: Explicit GC selection (`g1`/`G1` or `zgc`/`ZGC`). Without `-g`, JVM defaults or the collector
  set in `JAVA_OPTIONS` apply. Explicit `-g g1` selects G1 even when JVM ergonomics would choose Serial GC;
  unknown values are rejected. When using explicit `-g`, do not select another collector in `JAVA_OPTIONS`
  or `-j`; conflicting selections are rejected by the JVM.
- `-j`: Custom JVM options (e.g., `-j "-Xmx16g -Xms8g -XX:MaxDirectMemorySize=2g"`). A `-j` heap replaces the
  launcher's direct-memory cap, so pass one with it; otherwise the RocksDB budget counts a second heap
  of direct memory (see the deployment guide's Store Configuration).
- `-d`: Daemon mode (`true` = daemon, `false` = foreground; default: `true`). Set to `false` when running under Docker or a process supervisor so the container exits if Java dies.

`-c`/`-l`/`-i`/`-o` must avoid embedded CR/LF characters; `stop-hugegraph-store.sh`
and `restart-hugegraph-store.sh` accept the same flags so they can locate the
paths a non-default `start` used. `restart-hugegraph-store.sh` validates
`-c`/`-l`/`-o` before stopping the running Store, so an unusable override is
rejected while the old process is still up rather than after it has been killed.

Store applies script policies to scan filters by default. See the
[migration and rollback guide](../docs/security/groovy-script-policies.md#upgrade-checklist).

The launcher always loads `bin/jvm-module.options`, including with custom `JAVA_OPTIONS` or `-j`.
Keep this file in the distribution: it grants the Java 17 access required by Hessian Raft serialization;
startup fails if the file is missing or unreadable. Direct Java launches must include `@bin/jvm-module.options`.

On supported architectures, startup reuses a checksum-verified jemalloc library or tries to download it.
The optional download allows 5 seconds to connect and 30 seconds for the complete transfer. If it fails
or times out, Store continues without adding jemalloc to `LD_PRELOAD`; partial downloads are discarded.
If `LD_PRELOAD` already contains a jemalloc library, startup uses that one and downloads nothing. The Docker
image does this with the Ubuntu package `libjemalloc2`, so its Stores do not need internet access for it.
To use another build in a container, set `LD_PRELOAD` to its path, which must contain `libjemalloc`.

Default JVM memory settings (defined in `start-hugegraph-store.sh`):
- Max heap: 32GB
- Min heap: 512MB

### Verify Deployment

Check if Store is running and registered with PD:

```bash
# Check process
ps aux | grep hugegraph-store

# Test gRPC endpoint (requires grpcurl)
grpcurl -plaintext localhost:8500 list

# Check REST API health
curl http://localhost:8520/v1/health

# Check logs
tail -f logs/hugegraph-store.log

# Verify registration with PD (from PD node). PD REST needs HTTP Basic auth: an internal service name (hg, store, hubble, vermeer) and PD's auth.secret-key value. Without it this returns 401, not the store list.
curl -u hg:"${PD_SECRET}" http://localhost:8620/v1/stores
```

For production deployment, see [Deployment Guide](docs/deployment-guide.md) and [Best Practices](docs/best-practices.md).

---

## Integration with HugeGraph Server

HugeGraph Store serves as a pluggable backend for HugeGraph Server. To use Store as the backend:

### 1. Configure HugeGraph Server Backend

Edit `hugegraph-server/conf/graphs/<graph-name>.properties`:

```properties
# Backend configuration
backend=hstore
serializer=binary

# Store connection (PD addresses)
store.provider=org.apache.hugegraph.backend.store.hstore.HstoreProvider
store.pd_peers=192.168.1.10:8686,192.168.1.11:8686,192.168.1.12:8686

# Connection pool settings
store.max_sessions=4
store.session_timeout=30000
```

### 2. Start HugeGraph Server

Ensure PD and Store clusters are running, then start HugeGraph Server:

```bash
cd hugegraph-server
bin/init-store.sh  # Initialize schema
bin/start-hugegraph.sh
```

### 3. Verify Backend

```bash
# Check backend via REST API
curl --location --request GET 'http://localhost:8080/metrics/backend' \
--header 'Authorization: Bearer <YOUR_ACCESS_TOKEN>'
# Response should show:
# {"backend": "hstore", "nodes": [...]}
```

---

## Testing

Run Store tests:

```bash
# All tests (from hugegraph root)
mvn test -pl hugegraph-store/hg-store-test -am

# Specific test module
mvn test -pl hugegraph-store/hg-store-test -am -Dtest=HgStoreEngineTest

# From hugegraph-store directory
cd hugegraph-store
mvn test
```

### Test Profiles

Store tests are organized into 6 profiles (all active by default):

- `store-client-test`: Client library tests
- `store-core-test`: Core storage and partition management tests
- `store-common-test`: Common utilities and query abstraction tests
- `store-rocksdb-test`: RocksDB abstraction layer tests
- `store-server-test`: Store node server and gRPC service tests
- `store-raftcore-test`: Raft consensus integration tests

For development workflows and debugging, see [Development Guide](docs/development-guide.md).

---

## Docker

### Build Docker Image

From the project root:

```bash
docker build -f hugegraph-store/Dockerfile -t hugegraph/store:latest .
```

### Run Container

```bash
# The image runs as UID 10001; a host data directory must be writable by it
# (see docker/README.md, "Container user")
mkdir -p /path/to/storage && sudo chown 10001:10001 /path/to/storage

docker run -d \
  -p 8520:8520 \
  -p 8500:8500 \
  -p 8510:8510 \
  -e HG_STORE_PD_ADDRESS=<pd-ip>:8686 \
  -e HG_STORE_GRPC_HOST=<your-ip> \
  -e HG_STORE_RAFT_ADDRESS=<your-ip>:8510 \
  -v /path/to/storage:/hugegraph-store/storage \
  --name hugegraph-store \
  hugegraph/store:latest
```

Add `-e HG_STORE_ROCKSDB_TOTAL_MEMORY_SIZE=<bytes>` to pin the off-heap RocksDB budget.
Without it the Store sizes the budget from the container memory limit; see
[Store Configuration](docs/deployment-guide.md#store-configuration) in the deployment guide.

**Exposed Ports**:
- `8520`: REST API (management, metrics)
- `8500`: gRPC (client connections)
- `8510`: Raft consensus

### Docker Compose Example

For a complete HugeGraph distributed deployment (PD + Store + Server), see:

```
docker/docker-compose-3pd-3store-3server.yml
```

See [docker/README.md](../docker/README.md) for the full setup guide.

For Docker and Kubernetes deployment details, see [Deployment Guide](docs/deployment-guide.md).

---

## Stopping a Store node

See [Store-wide shutdown](../docs/storage-lifecycle.md#store-node-shutdown) for stop commands,
timeout handling, diagnostics and resource drain behavior.

## Documentation

For offline diagnosis of a running node without restarting it, see
[Arthas diagnostics](../docs/server-runtime.md#arthas-diagnostics).

See the [storage lifecycle guide](../docs/storage-lifecycle.md) for request ownership,
shutdown, recovery and provider configuration.

Comprehensive documentation for HugeGraph Store:

| Documentation | Description |
|---------------|-------------|
| [Distributed Architecture](docs/distributed-architecture.md) | Deep dive into three-tier architecture, Raft consensus, partition management, and PD coordination |
| [Deployment Guide](docs/deployment-guide.md) | Production deployment topologies, configuration reference, Docker/Kubernetes setup |
| [Integration Guide](docs/integration-guide.md) | Integrating Store with HugeGraph Server, client API usage, migrating from other backends |
| [Query Engine](docs/query-engine.md) | Query pushdown mechanisms, multi-partition queries, gRPC API reference |
| [Operations Guide](docs/operations-guide.md) | Monitoring and metrics, troubleshooting common issues, backup and recovery, rolling upgrades |
| [Best Practices](docs/best-practices.md) | Hardware sizing, performance tuning, security configuration, high availability design |
| [Development Guide](docs/development-guide.md) | Development environment setup, module architecture, testing strategies, contribution workflow |

---

## Production Deployment Notes

### Cluster Topology

**Minimum Cluster** (development/testing):
- 3 PD nodes
- 3 Store nodes
- 1-3 Server nodes

**Recommended Production Cluster**:
- 3-5 PD nodes (odd number for Raft quorum)
- 6-12 Store nodes (depends on data size and throughput)
- 3-6 Server nodes (depends on query load)

**Large-Scale Cluster**:
- 5 PD nodes
- 12+ Store nodes (horizontal scaling)
- 6+ Server nodes (load balancing)

### High Availability

- Store uses Raft consensus for leader election and data replication
- Each partition has 1-3 replicas (default: 3 in production)
- Cluster can tolerate up to `(N-1)/2` Store node failures per partition (e.g., 1 failure in 3-replica setup)
- Automatic failover and leader re-election (typically <10 seconds)
- PD provides cluster-wide coordination and metadata consistency

### Partition Strategy

- **Default Partitioning**: Hash-based (configurable in PD)
- **Partition Count**: Recommended 3-5x the number of Store nodes for balanced distribution
- **Replica Count**: 3 replicas per partition for production (configurable)
- **Rebalancing**: [Request replica or leader balancing](docs/operations-guide.md#issue-2-partition-imbalance) from the PD leader

### Network Requirements

- **Latency**: <5ms between Store nodes for Raft consensus performance
- **Bandwidth**: 1Gbps+ recommended for data replication and query traffic
- **Ports**: Ensure firewall allows traffic on 8500 (gRPC), 8510 (Raft), 8520 (REST)
- **Topology**: Consider rack-aware or availability-zone-aware placement for fault isolation

### Monitoring

Store exposes metrics via:
- **REST API**: `http://<store-host>:8520/actuator/metrics`
- **Health Check**: `http://<store-host>:8520/actuator/health`
- **Prometheus Integration**: Metrics exported in Prometheus format

**Key Metrics to Monitor**:
- Raft leader election count and duration
- Partition count and distribution
- RocksDB read/write latency and throughput
- gRPC request QPS and error rate
- Disk usage and I/O metrics

For detailed operational guidance, see [Operations Guide](docs/operations-guide.md) and [Best Practices](docs/best-practices.md).

---

## Community

- **Website**: https://hugegraph.apache.org
- **Documentation**: https://hugegraph.apache.org/docs/
- **GitHub**: https://github.com/apache/hugegraph
- **Mailing List**: dev@hugegraph.apache.org
- **Issue Tracker**: https://github.com/apache/hugegraph/issues

## Contributing

Contributions are welcome! Please read our [Development Guide](docs/development-guide.md) and follow the Apache HugeGraph contribution guidelines.

For development workflows, code structure, and testing strategies, see the [Development Guide](docs/development-guide.md).

## License

HugeGraph Store is licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).

---

HugeGraph Store is under active development. Please report issues via GitHub or the mailing list.
