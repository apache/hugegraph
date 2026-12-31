# Deployment Guide

<!-- TODO: update release package, image and dependency examples after 1.8.0 is published. -->

This guide provides comprehensive instructions for deploying HugeGraph Store in various environments, from development to production clusters.

> **PD REST credential.** Calls to a PD REST endpoint on port 8620, other than `/v1/health`, `/v1/ready`, `/actuator/**` and `/v1/prom/targets/*`, need HTTP Basic auth: one of the internal service names (`hg`, `store`, `hubble`, `vermeer`) and PD's `auth.secret-key` value as the password. A call without it gets HTTP 401 and a `{"status":-1,"error":"Unauthorized"}` body, not the payloads shown below. Export the secret before following a step that uses `${PD_SECRET}`:
>
> ```bash
> read -rs PD_SECRET && export PD_SECRET
> ```
>
> Store endpoints on port 8520 are unaffected. `-u` puts the secret in curl's process arguments; on a shared host pass it in a `curl -K` file mode 0600 instead, as `hugegraph-pd/docs/configuration.md` shows.

## Table of Contents

- [Deployment Topologies](#deployment-topologies)
- [Configuration Reference](#configuration-reference)
- [Deployment Steps](#deployment-steps)
- [Docker Deployment](#docker-deployment)
- [Kubernetes Deployment](#kubernetes-deployment)
- [Verification and Testing](#verification-and-testing)

---

## Deployment Topologies

### Topology 1: Minimal Development Setup

**Use Case**: Local development and testing

**Components**:
- 1 PD node (fake-pd mode or real PD)
- 1 Store node
- 1 Server node (optional)

**Configuration**:

**Store Node** (with fake-pd):
```yaml
pdserver:
  address: localhost:8686

grpc:
  host: 127.0.0.1
  port: 8500

raft:
  address: 127.0.0.1:8510

app:
  data-path: ./storage
  fake-pd: true  # Built-in PD mode
```

**Characteristics**:
- ✅ Simple setup, fast startup
- ✅ No external PD cluster required
- ❌ No high availability
- ❌ No data replication
- ❌ Not for production

---

### Topology 2: Small Production Cluster

**Use Case**: Small production deployments, testing environments

**Components**:
- 3 PD nodes
- 3 Store nodes
- 2-3 Server nodes

**Architecture**:
```
┌─────────────────────────────────────────────────┐
│  Client Applications                             │
└──────────────┬──────────────────────────────────┘
               │
        ┌──────┴──────┬──────────────┐
        │             │              │
   ┌────▼────┐   ┌────▼────┐   ┌────▼────┐
   │ Server1 │   │ Server2 │   │ Server3 │
   │ :8080   │   │ :8080   │   │ :8080   │
   └────┬────┘   └────┬────┘   └────┬────┘
        │             │              │
        └──────┬──────┴──────┬───────┘
               │             │
        ┌──────▼─────────────▼──────┐
        │   PD Cluster (3 nodes)    │
        │   192.168.1.10:8686       │
        │   192.168.1.11:8686       │
        │   192.168.1.12:8686       │
        └──────┬────────────────────┘
               │
        ┌──────┴──────┬──────────────┐
        │             │              │
   ┌────▼────┐   ┌────▼────┐   ┌────▼────┐
   │ Store1  │   │ Store2  │   │ Store3  │
   │ :8500   │   │ :8500   │   │ :8500   │
   │ Raft:   │◄──┤ Raft:   │◄──┤ Raft:   │
   │ :8510   │   │ :8510   │   │ :8510   │
   └─────────┘   └─────────┘   └─────────┘
```

**IP Allocation Example**:
- PD: 192.168.1.10-12
- Store: 192.168.1.20-22
- Server: 192.168.1.30-32

**Partition Configuration** (in PD):
```yaml
partition:
  default-shard-count: 3     # 3 replicas per partition
  store-max-shard-count: 12  # Max 12 partitions per Store
```

**Capacity**:
- Data size: Up to 1TB (with proper disk)
- QPS: ~5,000-10,000 queries/second
- Availability: Tolerates 1 node failure per component

**Characteristics**:
- ✅ High availability (HA)
- ✅ Data replication (3 replicas)
- ✅ Automatic failover
- ✅ Production-ready
- ⚠️ Limited horizontal scalability

---

### Topology 3: Medium Production Cluster

**Use Case**: Medium-scale production deployments

**Components**:
- 3 PD nodes
- 6-9 Store nodes
- 3-6 Server nodes

**Architecture**:
```
Load Balancer (Nginx/HAProxy)
        │
   ┌────┴────┬────────┬────────┬────────┐
   │         │        │        │        │
Server1  Server2  Server3  Server4  Server5
   │         │        │        │        │
   └────┬────┴────┬───┴────┬───┴────┬───┘
        │         │        │        │
    PD Cluster (3 nodes)
        │
   ┌────┴────┬────────┬────────┬────────┬────────┐
   │         │        │        │        │        │
Store1   Store2   Store3   Store4   Store5   Store6
  (Rack 1)  (Rack 1) (Rack 2) (Rack 2) (Rack 3) (Rack 3)
```

**Rack-Aware Placement** (configured in PD):
- Distribute replicas across racks for fault isolation
- Each partition has replicas on different racks

**Partition Configuration**:
```yaml
partition:
  default-shard-count: 3        # 3 replicas
  store-max-shard-count: 20     # More partitions per Store
```

**Capacity**:
- Data size: 5-10TB
- QPS: ~20,000-50,000 queries/second
- Availability: Tolerates rack-level failures

**Characteristics**:
- ✅ High availability with rack isolation
- ✅ Better horizontal scalability
- ✅ Higher throughput
- ⚠️ More complex deployment

---

### Topology 4: Large-Scale Cluster

**Use Case**: Large-scale production deployments with high throughput

**Components**:
- 5 PD nodes
- 12+ Store nodes
- 6+ Server nodes

**Architecture**:
```
         Load Balancer Layer
                │
        ┌───────┴───────┐
        │               │
   Server Pool     Server Pool
   (Zone A)        (Zone B)
        │               │
        └───────┬───────┘
                │
         PD Cluster (5 nodes)
         (Multi-Zone)
                │
        ┌───────┴───────────┐
        │                   │
  Store Pool (Zone A)  Store Pool (Zone B)
  6-12 nodes           6-12 nodes
```

**Multi-Zone Deployment**:
- PD: 5 nodes across 2-3 availability zones
- Store: Distributed across zones with zone-aware replica placement
- Server: Load-balanced across zones

**Partition Configuration**:
```yaml
partition:
  default-shard-count: 3
  store-max-shard-count: 30-50  # High partition count for load distribution
```

**Capacity**:
- Data size: 20TB+
- QPS: 100,000+ queries/second
- Availability: Tolerates zone-level failures

**Characteristics**:
- ✅ Maximum availability and scalability
- ✅ Zone-level fault tolerance
- ✅ Elastic scaling
- ⚠️ Complex operational overhead

---

### Topology 5: Co-located Deployment

**Use Case**: Resource optimization, smaller deployments

**Components**:
- 3 nodes, each running: PD + Store + Server

**Architecture**:
```
Node 1 (192.168.1.10)          Node 2 (192.168.1.11)          Node 3 (192.168.1.12)
┌─────────────────────┐        ┌─────────────────────┐        ┌─────────────────────┐
│ Server :8080        │        │ Server :8080        │        │ Server :8080        │
│ PD     :8686, :8620 │        │ PD     :8686, :8620 │        │ PD     :8686, :8620 │
│ Store  :8500, :8510 │        │ Store  :8500, :8510 │        │ Store  :8500, :8510 │
└─────────────────────┘        └─────────────────────┘        └─────────────────────┘
```

**Port Allocation** (per node):
- Server: 8080 (REST), 8182 (Gremlin)
- PD: 8686 (gRPC), 8620 (REST), 8610 (Raft)
- Store: 8500 (gRPC), 8520 (REST), 8510 (Raft)

**Characteristics**:
- ✅ Lower hardware cost (fewer machines)
- ✅ Simplified networking
- ⚠️ Resource contention between components
- ⚠️ Lower fault isolation (node failure affects all components)

**Recommendations**:
- Use for small to medium workloads
- Ensure sufficient CPU (16+ cores) and memory (64GB+) per node
- Use separate disks for Store data and PD metadata

---

## Configuration Reference

### PD Configuration

File: `hugegraph-pd/conf/application.yml`

```yaml
# PD gRPC Server
grpc:
  host: 192.168.1.10          # Bind address (use actual IP)
  port: 8686                  # gRPC port

# PD REST API
server:
  port: 8620

# Raft Configuration
raft:
  address: 192.168.1.10:8610                                   # This PD's Raft address
  peers-list: 192.168.1.10:8610,192.168.1.11:8610,192.168.1.12:8610  # All PD nodes

# PD Data Path
pd:
  data-path: ./pd_data
  initial-store-count: 3      # Min stores before auto-activation
  initial-store-list: 192.168.1.20:8500,192.168.1.21:8500,192.168.1.22:8500  # Auto-activate stores

# Partition Settings
partition:
  default-shard-count: 3      # Replicas per partition
  store-max-shard-count: 20   # Max partitions per Store node

# Store Monitoring
store:
  max-down-time: 172800       # Seconds before marking Store permanently offline (48h)
  monitor_data_enabled: true
  monitor_data_interval: 1 minute
  monitor_data_retention: 7 days
```

### Store Configuration

File: `hugegraph-store/conf/application.yml`

```yaml
# PD Connection
pdserver:
  address: 192.168.1.10:8686,192.168.1.11:8686,192.168.1.12:8686  # PD cluster endpoints

# Store gRPC Server
grpc:
  host: 192.168.1.20                    # Bind address (use actual IP)
  port: 8500                            # gRPC port for client connections
  max-inbound-message-size: 1000MB      # Max request size
  netty-server-max-connection-idle: 3600000  # Connection idle timeout (ms)

# Store REST API
server:
  port: 8520                            # REST API for management/metrics

# Raft Configuration
raft:
  address: 192.168.1.20:8510            # Raft RPC address
  rpc-connect-timeout: 500              # 1000 when a round trip between Stores takes over 250 ms
  snapshotInterval: 1800                # Snapshot interval (seconds)
  disruptorBufferSize: 1024             # Raft log buffer
  maxSegmentFileSize: 1073741824        # 1 GiB per new segment log file
  max-log-file-size: 10737418240        # Max log file: 10GB

# Data Storage
app:
  data-path: ./storage                  # Data directory (supports multiple paths: ./storage,/data1,/data2)
  fake-pd: false                        # Use real PD cluster
```

With `raft.useRocksDBSegmentLogStorage=true` (the default),
`raft.maxSegmentFileSize` controls newly allocated segment files. The default is
1 GiB, preserving the effective size used before this setting was connected to
the log storage factory. Previously declared 64 MiB defaults were ignored; an
explicit 64 MiB value now takes effect. For a small development cluster,
`16777216` selects 16 MiB. An explicit `raft.maxSegmentFileSize` takes priority;
when it is unset, the existing `-Djraft.log_storage.segment.max.size.bytes`
system property remains a fallback, followed by 1 GiB if neither is set. The
distribution's default placeholder preserves this fallback too.
Existing segments containing logs retain their original size and remain readable after
this setting changes. On restart, an incompatible **blank preallocated** segment is
atomically renamed to `<sequence>.s.blank-<old-size>-<unique-id>` before JRaft loads its
allocation pool. JRaft then allocates blank segments at the configured size. This also
avoids a write failure after increasing the size when an entry fits the new limit but
does not fit an old blank segment. No nonempty segment is renamed or resized.

Blank detection follows JRaft 1.3.x's segment header format and runs after RocksDB has
acquired the log directory lock, before segment mapping and background allocation.
Unknown or incomplete headers are retained and fail startup with a diagnostic when
their size differs; the code does not guess that sparse or zero-filled files are empty.
Recheck this compatibility handling when upgrading JRaft. Renamed files are retained
for diagnosis and are outside JRaft's normal log retention. Renaming does not reclaim
their allocated blocks; review them during offline maintenance before deleting them.
Keep the configured size larger than the largest encoded Raft entry, including
entries that a newly added Store must receive. Reading an existing large segment
does not make a smaller segment large enough for new writes or replica catch-up.
The limit is per segment, not a limit on total Raft log or database disk usage.
Segment files may be sparse: compare allocated filesystem blocks with apparent
file sizes when investigating disk consumption, and allow space for RocksDB WAL,
snapshots, compaction and container images as well.

When `app.data-path` lists multiple data directories, Store evaluates placement
for each new partition. By default it picks the writable directory with the
fewest assigned partitions. If the total logical size of files under any
eligible data directory reaches 20% of that directory's filesystem capacity,
Store ranks candidates by usable space, allowing each existing partition
directory to grow to the size of the largest one at that path. Files outside
the data directory can reduce usable space and do not count toward the 20%
threshold. Existing partitions retain their saved locations. The first
configured directory also stores the partition metadata and must remain
available. Store reports an allocation failure if none of the configured
directories has writable space.

The `job.uninterruptibleThreadPool` settings in the Store configuration size the
pool used for jobs such as Raft snapshot saves.

| Property | Default | Effect of `0` |
| --- | --- | --- |
| `job.uninterruptibleThreadPool.core` | `0` | Use the number of processors available to the JVM, capped at the effective maximum |
| `job.uninterruptibleThreadPool.max` | `0` | Use the larger of four times the number of processors available to the JVM and the configured core size |
| `job.uninterruptibleThreadPool.queue` | `2147483647` | Hand off tasks directly to workers without a queue |

A positive `queue` sets the capacity of a `LinkedBlockingQueue`, with a default
of 2,147,483,647 entries. Once all core workers are busy, new tasks wait in this
queue while it has capacity. The pool can grow toward `max` when the queue is full.

Before upgrading, check both thread counts in your Store configuration and deployment overrides.
Store now uses these values when creating the pool. Use `0` for automatic sizing. If you set
both counts to positive values, set `core` at or below `max`. Negative thread counts are invalid.

File: `hugegraph-store/conf/application-pd.yml` (RocksDB tuning)

```yaml
rocksdb:
  # Memory Configuration
  total_memory_size: auto               # Off-heap RocksDB budget: auto or bytes
  write_buffer_size: 134217728          # Memtable size (128MB)
  max_write_buffer_number: 6            # Max memtables
  min_write_buffer_number_to_merge: 2   # Min memtables to merge

  # Compaction
  level0_file_num_compaction_trigger: 4
  max_background_jobs: 8                # Background compaction/flush threads

  # Budget split: this share goes to memtables, the rest to the block cache
  write_buffer_ratio: 0.66

  # SST File Size
  target_file_size_base: 134217728      # Target SST size (128MB)
  max_bytes_for_level_base: 1073741824  # L1 size (1GB)
```

`total_memory_size` bounds the memtables (`write_buffer_ratio` of it) and the block cache
(the rest). Both live outside the Java heap, so `-Xmx` does not limit them. A fixed 1 GiB
cache for the Raft log comes on top of this budget; the Raft log memtables of all partitions
share a 256 MiB write buffer charged to that cache, so they don't add to it.

With `total_memory_size: auto` (the shipped value; a missing, blank or `0` value means the same)
the Store sizes the budget at startup as half of what is left after the heap, the maximum direct
memory and a 1.5 GiB reserve (the 1 GiB Raft log cache plus 512 MiB for other native memory),
clamped to 256 MiB–32 GB. Inside a container the starting point is the cgroup memory limit, including a
limit set only on a parent cgroup when the Store can see that cgroup; inside a private cgroup
namespace, or when only a subtree of the cgroup2 hierarchy is mounted, a limit above it is not
visible, so pin the value there if only the pod or slice is limited. The Store uses the lowest
limit it can see and logs a warning when it can't see the whole hierarchy; it doesn't guess at
limits it can't read. If the JVM cannot represent one mount path, the Store still uses the
limits from other readable mounts of the same controller. A Store with a 4 GiB limit,
`-Xmx1g` and `-XX:MaxDirectMemorySize=512m` gets 512 MiB. Without
`-XX:MaxDirectMemorySize` the JVM allows as much direct memory as heap, and the budget counts
it that way. `bin/start-hugegraph-store.sh` sets the flag to the heap it picks; when `-j` sets
`-Xmx`, `-XX:MaxHeapSize` or `-XX:MaxDirectMemorySize` itself, or `JAVA_TOOL_OPTIONS` or
`JDK_JAVA_OPTIONS` sets `-XX:MaxDirectMemorySize`, the launcher leaves the flag out and the JVM's
default (that heap) or the given cap applies. Either way the budget counts a limit the JVM
enforces. In small containers set a
cap below the heap, or the budget falls to the 256 MiB floor.

On a host without a container limit the starting point is physical memory. The default
`bin/start-hugegraph-store.sh` caps the heap at 2 GiB and direct memory at the same 2 GiB, so a
16 GiB host gets about 5.25 GiB. When you raise the heap, pass a direct-memory cap with it,
for example `-j "-Xmx36g -XX:MaxDirectMemorySize=2g"`; otherwise direct memory counts as a
second heap. With a 2 GiB cap a 16 GiB host with `-Xmx8g` gets 2.25 GiB and a 64 GiB host with
`-Xmx36g` gets 12.25 GiB. Before this default every host got a fixed `32000000000`, so pin the
value after upgrading if a large node relied on it.

At startup the Store logs the budget and what it was computed from, for example:

```text
RocksDB memory budget: 512 MiB (536870912 bytes), mode=auto, physical-limit=4 GiB, source=cgroup-v2, heap=1 GiB, direct=512 MiB, reserve=1.5 GiB, cgroup-view=complete
```

It warns when the floor applies, or when an explicit value is under 256 MiB or exceeds the
memory left after the heap, direct memory and the reserve. Set a number of bytes, at least
1048576 (1 MiB), to pin the budget; a smaller value or a unit suffix such as `4GB` is rejected. Before this default existed the
shipped value was `32000000000`, which can exceed a container limit and get the Store
OOM-killed. Both caps are soft: RocksDB can briefly go over them under heavy writes, and a
small budget with many partitions means frequent memtable flushes.

**Upgrading an existing deployment.** Auto-sizing applies only when the loaded configuration
has `total_memory_size: auto` (or `0`, or no value). A Store that mounts its own `conf/application-pd.yml`,
or a tarball install that kept its `conf/` from an earlier release, still has `32000000000` and
keeps that fixed budget; the Store logs a warning naming the old value at startup. Set the key
to `auto`, or set `HG_STORE_ROCKSDB_TOTAL_MEMORY_SIZE` in Docker.

PD can also hold the old value. When PD has no shared copy yet, the first Store to start uploads
its local `application-pd.yml` to PD (KV key `S:FS`). At startup a Store loads that copy over its
local file only when it has no local file or the file is no newer than PD's `S:Timestamp`. The
upload sets no timestamp and a missing one counts as 0, so changing `S:FS` alone changes nothing.
The simplest upgrade is to set `HG_STORE_ROCKSDB_TOTAL_MEMORY_SIZE=auto` (or
`-Drocksdb.total_memory_size=auto`) on every Store and restart it; the Store keeps this value
above both its local file and PD's copy, as it does a `--rocksdb.total_memory_size` argument to
the Store jar. An environment variable such as `ROCKSDB_TOTAL_MEMORY_SIZE` doesn't set the
budget, because Spring binds it to a different key. To change the shared copy instead, set
`rocksdb.total_memory_size` to `0` or remove it in `S:FS`, then put the current time in
milliseconds into `S:Timestamp` through PD's KV service (gRPC `KvService.put`). Use `auto` there
only once every Store runs this release: an earlier release can't parse `auto` and fails to start,
while it reads `0` as its old heap-sized default. This also applies to a copy that a Store of this
release uploaded when PD had none, since the shipped file says `auto`. Every running Store watches
`S:Timestamp`: it reloads PD's copy, writes it over its local file and runs
`bin/restart-hugegraph-store.sh` within 60 seconds. If the Store process is still running when the
script fails, its log records the script's nonzero exit status. A stopped Store loads the copy
at its next start. That self-restart passes no arguments, so `-j`
and `-g` from the original start are dropped and the launcher's default heap applies; only JVM
settings in an exported `JAVA_OPTIONS` carry over. A Docker Store doesn't restart at all: Java is
the entrypoint's last process, so stopping it ends the container with exit code 143. The container
stays down unless a restart policy (the bundled compose files use `restart: unless-stopped`) starts
it again through the entrypoint. On Docker, set `HG_STORE_ROCKSDB_TOTAL_MEMORY_SIZE` instead of
publishing `S:Timestamp`. Elsewhere, prefer the per-Store override on Stores started with a custom
heap.

### Server Configuration

File: `hugegraph-server/conf/graphs/hugegraph.properties`

```properties
# Backend Type
backend=hstore
serializer=binary

# Store Connection
store.provider=org.apache.hugegraph.backend.store.hstore.HstoreProvider
store.pd_peers=192.168.1.10:8686,192.168.1.11:8686,192.168.1.12:8686

# Connection Pool
store.max_sessions=4
store.session_timeout=30000

# Graph Configuration
graph.name=hugegraph
```

---

## Deployment Steps

### Step 1: Prerequisites

**On all nodes**:

```bash
# Check Java version (Java 17 is the only currently supported release)
java -version

# Check Maven (for building from source)
mvn -version

# Check network connectivity
ping 192.168.1.10
ping 192.168.1.11

# Check available disk space
df -h

# Open required ports (firewall)
# PD: 8620, 8686, 8610
# Store: 8500, 8510, 8520
# Server: 8080, 8182
```

**Disk Recommendations**:
- PD: 50GB+ (for metadata and Raft logs)
- Store: 500GB+ per node (depends on data size)
- Server: 20GB (for logs and temp data)

---

### Step 2: Deploy PD Cluster

**On each PD node**:

```bash
# Extract PD distribution
# Note: use "-incubating" only for historical 1.7.0 and earlier package/directory names.
tar -xzf apache-hugegraph-pd-incubating-1.7.0.tar.gz
cd apache-hugegraph-pd-incubating-1.7.0

# Edit configuration
vi conf/application.yml
# Update grpc.host, raft.address, raft.peers-list
```

**Node 1** (192.168.1.10):
```yaml
grpc:
  host: 192.168.1.10
  port: 8686
raft:
  address: 192.168.1.10:8610
  peers-list: 192.168.1.10:8610,192.168.1.11:8610,192.168.1.12:8610
```

**Node 2** (192.168.1.11):
```yaml
grpc:
  host: 192.168.1.11
  port: 8686
raft:
  address: 192.168.1.11:8610
  peers-list: 192.168.1.10:8610,192.168.1.11:8610,192.168.1.12:8610
```

**Node 3** (192.168.1.12):
```yaml
grpc:
  host: 192.168.1.12
  port: 8686
raft:
  address: 192.168.1.12:8610
  peers-list: 192.168.1.10:8610,192.168.1.11:8610,192.168.1.12:8610
```

**Start PD nodes**:

```bash
# On each PD node
bin/start-hugegraph-pd.sh

# Check logs
tail -f logs/hugegraph-pd.log

# Verify PD is running
curl http://localhost:8620/actuator/health
```

**Verify PD cluster**:

```bash
# Check cluster members
curl -u hg:"${PD_SECRET}" http://192.168.1.10:8620/v1/members

# Expected output:
{
  "message":"OK",
  "data":{
    "pdLeader":null,
    "pdList":[{
      "raftUrl":"127.0.0.1:8610",
      "grpcUrl":"",
      "restUrl":"",
      "state":"Offline",
      "dataPath":"",
      "role":"Leader",
      "replicateState":"",
      "serviceName":"-PD",
      "serviceVersion":"1.7.0",
      "startTimeStamp":1761818483830
      }],
    "stateCountMap":{
      "Offline":1
      },
      "numOfService":1,
      "state":"Cluster_OK",
      "numOfNormalService":0
      },
    "status":0
}
```

---

### Step 3: Deploy Store Cluster

**On each Store node**:

```bash
# Extract Store distribution
# Note: use "-incubating" only for historical 1.7.0 and earlier package/directory names.
tar -xzf apache-hugegraph-store-incubating-1.7.0.tar.gz
cd apache-hugegraph-store-incubating-1.7.0

# Edit configuration
vi conf/application.yml
```

**Store Node 1** (192.168.1.20):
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

**Store Node 2** (192.168.1.21):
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

**Store Node 3** (192.168.1.22):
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

**Start Store nodes**:

```bash
# On each Store node
bin/start-hugegraph-store.sh

# Check logs
tail -f logs/hugegraph-store.log

# Verify Store is running
curl http://localhost:8520/v1/health
```

On Store versions that provide it, `GET /-/lifecycle` reports the process
startup lifecycle as `{"status":0,"text":"STARTING"}`, `STARTED`,
`STOPPING`, or `UNAVAILABLE`. `STARTED` means the application reached Spring
Ready and the gRPC listener started and has not shut down. It does **not**
establish PD registration, partition recovery, Raft catch-up, or graph read/write
readiness. `STOPPING` takes precedence once context shutdown begins;
`UNAVAILABLE` means the gRPC server has shut down before that point. An older
Store may return 404, which means this signal is unavailable, not that the Store
is down. The existing `/-/state` operator-controlled flag is unchanged and must
not be inferred from this lifecycle value. Continue to assess data readiness
separately; do not use this endpoint as a rolling-update safety gate.

**Verify Store registration with PD**:

```bash
# Query PD for registered stores
curl -u hg:"${PD_SECRET}" http://192.168.1.10:8620/v1/stores

# Expected output:
{
  "message":"OK",
  "data":{
    "stores":[{
      "storeId":"1783423547167821026",
      "address":"192.168.1.10:8500",
      "raftAddress":"192.168.1.10:8510",
      "version":"","state":"Up",
      "deployPath":"/Users/user/hugegraph/hugegraph-store/hg-store-node/target/classes/",
      "dataPath":"./storage",
      "startTimeStamp":1761818547335,
      "registedTimeStamp":1761818547335,
      "lastHeartBeat":1761818727631,
      "capacity":245107195904,
      "available":118497292288,
      "partitionCount":0,
      "graphSize":0,
      "keyCount":0,
      "leaderCount":0,
      "serviceName":"192.168.1.10:8500-store",
      "serviceVersion":"",
      "serviceCreatedTimeStamp":1761818547000,
      "partitions":[]}],
      "stateCountMap":{"Up":1},
      "numOfService":1,
      "numOfNormalService":1
      },
      "status":0
}
```

---

### Step 4: Deploy HugeGraph Server

**On each Server node**:

```bash
# Extract Server distribution
# Note: use "-incubating" only for historical 1.7.0 and earlier package/directory names.
tar -xzf apache-hugegraph-incubating-1.7.0.tar.gz
cd apache-hugegraph-incubating-1.7.0

# Configure backend
vi conf/graphs/hugegraph.properties
```

**Configuration**:
```properties
backend=hstore
serializer=binary

store.provider=org.apache.hugegraph.backend.store.hstore.HstoreProvider
store.pd_peers=192.168.1.10:8686,192.168.1.11:8686,192.168.1.12:8686

store.max_sessions=4
store.session_timeout=30000

graph.name=hugegraph
```

**Initialize and start**:

```bash
# Initialize schema (only needed once)
bin/init-store.sh

# Start Server
bin/start-hugegraph.sh

# Check logs
tail -f logs/hugegraph-server.log

# Verify Server is running
curl http://localhost:8080/versions
```

---

## Docker Deployment

### Docker Compose: Complete Cluster

For a production-like 3-node distributed deployment, use the compose file at `docker/docker-compose-3pd-3store-3server.yml` in the repository root. See [docker/README.md](../../docker/README.md) for the full setup guide.

> **Prerequisites**: Allocate at least **12 GB** memory to Docker Desktop (Settings → Resources → Memory). The cluster runs 9 JVM processes.

```bash
cd docker
# The PD REST secret is required; the Compose file refuses to start without it. Generate it once and keep it, every PD node and PD client needs the same value (docker/README.md has the full .env recipe).
export HG_PD_AUTH_SECRET_KEY="$(openssl rand -hex 24)"
# Hubble reads the secret from a generated, untracked properties file that the Compose file mounts; create it before `up` or Hubble starts unconfigured.
./set-hubble-pd-password.sh hstore-ha
docker compose -f docker-compose-3pd-3store-3server.yml up -d
```

The compose file uses container hostnames for service discovery on two Docker bridge networks. PD and Store join only the internal `hg-backend` network and publish no host port. Servers and Hubble also join `hg-frontend`, which carries their published ports. To query PD or Store, see [Reach PD and Store for debugging](../../docker/README.md#reach-pd-and-store-for-debugging). Configuration is injected via environment variables using the `HG_*` prefix:

**PD environment variables** (per node):

```yaml
environment:
  HG_PD_GRPC_HOST: pd0                                # maps to grpc.host
  HG_PD_GRPC_PORT: "8686"                             # maps to grpc.port
  HG_PD_REST_PORT: "8620"                             # maps to server.port
  HG_PD_RAFT_ADDRESS: pd0:8610                        # maps to raft.address
  HG_PD_RAFT_PEERS_LIST: pd0:8610,pd1:8610,pd2:8610   # maps to raft.peers-list
  HG_PD_INITIAL_STORE_LIST: store0:8500,store1:8500,store2:8500  # maps to pd.initial-store-list
  HG_PD_DATA_PATH: /hugegraph-pd/pd_data              # maps to pd.data-path
  HG_PD_INITIAL_STORE_COUNT: 3                         # maps to pd.initial-store-count
  JAVA_OPTS: "-Dpartition.default-shard-count=3"      # replicas per partition; used only when a new cluster first starts
  HG_PD_AUTH_SECRET_KEY: ${HG_PD_AUTH_SECRET_KEY:?}    # maps to auth.secret-key; required
  # optional; maps to management.endpoints.web.exposure.include
  HG_PD_ACTUATOR_EXPOSURE: health,metrics,prometheus
```

`HG_PD_ACTUATOR_EXPOSURE` is the only way to change the actuator allowlist in this image: the entrypoint emits it in `SPRING_APPLICATION_JSON`, which outranks a mounted `conf/application.yml`. Add an endpoint here to expose it, for example `health,metrics,prometheus,loggers`. A value containing `*` is refused, because every actuator endpoint is anonymous on port 8620 and `/actuator/env` returns the `SPRING_APPLICATION_JSON` entry verbatim, PD's REST secret included.

**Store environment variables** (per node):

```yaml
environment:
  HG_STORE_PD_ADDRESS: pd0:8686,pd1:8686,pd2:8686     # maps to pdserver.address
  HG_STORE_GRPC_HOST: store0                           # maps to grpc.host
  HG_STORE_GRPC_PORT: "8500"                           # maps to grpc.port
  HG_STORE_REST_PORT: "8520"                           # maps to server.port
  HG_STORE_RAFT_ADDRESS: store0:8510                   # maps to raft.address
  HG_STORE_DATA_PATH: /hugegraph-store/storage         # maps to app.data-path
  # optional; maps to rocksdb.total_memory_size (auto or bytes); unset = config file
  # HG_STORE_ROCKSDB_TOTAL_MEMORY_SIZE: "2147483648"
```

`HG_STORE_ROCKSDB_TOTAL_MEMORY_SIZE` must be `auto` or a plain number of bytes; the entrypoint
refuses anything else. When set it outranks `rocksdb.total_memory_size` in a mounted
`conf/application-pd.yml`, a `-Drocksdb.total_memory_size` in `JAVA_OPTS`, and an
`application-pd.yml` that PD distributes to every Store. Leave it unset
to let the Store size the budget from the container memory limit, provided the loaded config
also has `total_memory_size: auto` (or `0`, or no value); a mounted `application-pd.yml` from an earlier
release still has `32000000000` (see [Store Configuration](#store-configuration)). A container
limit bounds only the RocksDB budget: the launcher still picks `-Xmx` from the host's free
memory (up to 2 GiB) and sets direct memory to the same size, so size both for the limit through
`JAVA_OPTS`, for example `JAVA_OPTS: "-Xmx1g -XX:MaxDirectMemorySize=512m"` for a 4 GiB limit.
With the defaults, heap and direct memory plus the 1.5 GiB reserve already exceed a 2 GiB limit.

**Server environment variables**:

```yaml
environment:
  HG_SERVER_BACKEND: hstore                            # maps to backend
  HG_SERVER_PD_PEERS: pd0:8686,pd1:8686,pd2:8686      # maps to pd.peers
  HG_SERVER_CLUSTER: hg                                # maps to cluster
  HG_SERVER_USE_PD: "true"                             # maps to usePD; registers the Server in PD
  HG_SERVER_REST_URL: http://0.0.0.0:8080             # maps to restserver.url; listens on both networks
  HG_SERVER_URLS_TO_PD: http://server0:8080           # maps to server.urls_to_pd; the URL registered in PD
  HG_SERVER_DEPLOY_IN_K8S: "true"                     # maps to server.deploy_in_k8s; required for HG_SERVER_URLS_TO_PD
  STORE_REST: store0:8520                              # used by wait-partition.sh
```

**Startup ordering** is enforced via `depends_on` with `condition: service_healthy`:
1. PD nodes start first and must pass healthchecks (`/v1/health`, liveness only)
2. Store nodes start after all PD nodes are healthy
3. Server nodes start after all Store nodes are healthy

`/v1/health` answers `200` as soon as the PD REST listener is up, so step 1 does not wait for a raft quorum to form. PD also serves `/v1/ready`, which answers `200` only while the PD sees a raft leader; `docker/README.md` covers what pointing the healthchecks at it requires.

> **Note**: The deprecated env var names (`GRPC_HOST`, `RAFT_ADDRESS`, `RAFT_PEERS`, `PD_ADDRESS`, `BACKEND`, `PD_PEERS`) still work but log a warning. Use the `HG_*` prefixed names for new deployments.

**Deploy**:

```bash
# Start cluster (run from the docker/ directory)
docker compose -f docker-compose-3pd-3store-3server.yml up -d

# Check status
docker ps

# View logs
docker logs hg-store0

# Stop cluster
docker compose -f docker-compose-3pd-3store-3server.yml down
```

---

## Kubernetes Deployment

### StatefulSet: Store Cluster

File: `hugegraph-store-statefulset.yaml`

```yaml
apiVersion: v1
kind: Service
metadata:
  name: hugegraph-store
  labels:
    app: hugegraph-store
spec:
  clusterIP: None  # Headless service
  selector:
    app: hugegraph-store
  ports:
    - name: grpc
      port: 8500
    - name: raft
      port: 8510
    - name: rest
      port: 8520

---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: hugegraph-store
spec:
  serviceName: hugegraph-store
  replicas: 3
  selector:
    matchLabels:
      app: hugegraph-store
  template:
    metadata:
      labels:
        app: hugegraph-store
    spec:
      containers:
      - name: store
        image: hugegraph/store:1.7.0
        ports:
        - containerPort: 8500
          name: grpc
        - containerPort: 8510
          name: raft
        - containerPort: 8520
          name: rest
        env:
        - name: POD_NAME
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
        - name: HG_STORE_PD_ADDRESS
          value: "hugegraph-pd-0.hugegraph-pd:8686,hugegraph-pd-1.hugegraph-pd:8686,hugegraph-pd-2.hugegraph-pd:8686"
        - name: HG_STORE_GRPC_HOST
          value: "$(POD_NAME).hugegraph-store"
        - name: HG_STORE_RAFT_ADDRESS
          value: "$(POD_NAME).hugegraph-store:8510"
        # Optional: pin the off-heap RocksDB budget (bytes). Unset, it is sized
        # from the container memory limit below.
        # - name: HG_STORE_ROCKSDB_TOTAL_MEMORY_SIZE
        #   value: "4294967296"
        volumeMounts:
        - name: data
          mountPath: /hugegraph-store/storage
        resources:
          requests:
            cpu: "2"
            memory: "8Gi"
          limits:
            cpu: "4"
            memory: "16Gi"
  volumeClaimTemplates:
  - metadata:
      name: data
    spec:
      accessModes: ["ReadWriteOnce"]
      resources:
        requests:
          storage: 500Gi
      storageClassName: fast-ssd
```

**Deploy**:

```bash
# Create namespace
kubectl create namespace hugegraph

# Deploy PD cluster (prerequisite)
kubectl apply -f hugegraph-pd-statefulset.yaml -n hugegraph

# Deploy Store cluster
kubectl apply -f hugegraph-store-statefulset.yaml -n hugegraph

# Check pods
kubectl get pods -n hugegraph

# Check Store logs
kubectl logs -f hugegraph-store-0 -n hugegraph

# Access Store service
kubectl port-forward svc/hugegraph-store 8500:8500 -n hugegraph
```

---

## Verification and Testing

### Health Check

```bash
# PD liveness (REST listener up)
curl http://192.168.1.10:8620/v1/health

# PD readiness (200 only while the PD sees a raft leader, 503 otherwise)
curl -i http://192.168.1.10:8620/v1/ready

# Store health
curl http://192.168.1.20:8520/v1/health
```

> **Note**: `/v1/ready` ships from the release after `1.7.0`. Use a current `latest` image, `1.8.0` or newer once it is published, or images built from source. On `1.7.0` the PD answers `200` with `{"status":-1,"error":"Unauthorized!"}` on any path its auth interceptor does not exclude, `/v1/ready` included, so match on the body rather than the status code. See [docker/README.md](../../docker/README.md) for the details.

### Cluster Status

```bash
# PD cluster members
curl -u hg:"${PD_SECRET}" http://192.168.1.10:8620/v1/members

# Registered stores
curl -u hg:"${PD_SECRET}" http://192.168.1.10:8620/v1/stores

# Partitions
curl -u hg:"${PD_SECRET}" http://192.168.1.10:8620/v1/partitions

# Graph list
curl -u hg:"${PD_SECRET}" http://192.168.1.10:8620/v1/graphs
```

### Basic Operations Test

```bash
# Create vertex via Server
curl -X POST "http://192.168.1.30:8080/graphspaces/{graphspace_name}/graphs/{graph_name}/graph/vertices" \
     -H "Content-Type: application/json" \
     -d '{
         "label": "person",
         "properties": {
             "name": "marko",
             "age": 29
         }
     }'

# Query vertex (using -u if auth is enabled)
curl -u admin:admin \
     -X GET "http://localhost:8080/graphspaces/{graphspace_name}/graphs/graphspace_name}/graph/vertices/{graph_id}
```

### Performance Baseline Test

```bash
# Install HugeGraph-Loader (for bulk loading)
tar -xzf apache-hugegraph-loader-1.7.0.tar.gz

# Run benchmark
bin/hugegraph-loader.sh -g hugegraph -f ./example/struct.json -s ./example/schema.groovy
```

For production monitoring and troubleshooting, see [Operations Guide](operations-guide.md).

For performance tuning, see [Best Practices](best-practices.md).
