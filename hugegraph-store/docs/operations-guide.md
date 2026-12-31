# Operations Guide

This guide covers monitoring, troubleshooting, backup & recovery, and operational procedures for HugeGraph Store in production.

> **PD REST credentials.** Protected PD endpoints on port 8620 require HTTP Basic authentication.
> Use an internal service name (`hg`, `store`, `hubble` or `vermeer`) and the configured PD
> `auth.secret-key`. Set `PD_REST` to the leader's REST address and enter the secret before
> running the PD examples:
>
> ```bash
> PD_REST=http://192.168.1.10:8620
> read -rs PD_SECRET
> ```
>
> PD health, readiness, Actuator and Prometheus target endpoints are exempt from this check.
> If a protected request returns HTTP 401, verify the credential before continuing.

## Table of Contents

- [Monitoring and Metrics](#monitoring-and-metrics)
- [Common Issues and Troubleshooting](#common-issues-and-troubleshooting)
- [Backup and Recovery](#backup-and-recovery)
  - [Graph ID repair](#graph-id-repair)
- [Capacity Management](#capacity-management)
- [Rolling Upgrades](#rolling-upgrades)

---

## Monitoring and Metrics

### Metrics Endpoints

**Store Node Metrics**:
```bash
# Health check
curl http://<store-host>:8520/actuator/health

# All metrics
curl http://<store-host>:8520/actuator/metrics

# Specific metric
curl http://<store-host>:8520/actuator/metrics/jvm.memory.used
```

**PD Metrics**:
```bash
curl http://<pd-host>:8620/actuator/metrics
```

For a single Raft group, request `GET /v1/partition/{id}` on the Store node (default REST
port 8520). If that group is absent from the node, the endpoint returns HTTP 404.
The response includes group and partition details even on a follower or if leadership is
lost while reading membership. Treat null or omitted `peers` and `learners` as unavailable.

### Key Metrics to Monitor

#### 1. Raft Metrics

**Metric**: `raft.leader.election.count`
- **Description**: Number of leader elections
- **Normal**: 0-1 per hour (initial election)
- **Warning**: >5 per hour (network issues or node instability)

**Metric**: `raft.log.apply.latency`
- **Description**: Time to apply Raft log entries (ms)
- **Normal**: <10ms (p99)
- **Warning**: >50ms (disk I/O bottleneck)

**Metric**: `raft.snapshot.create.duration`
- **Description**: Snapshot creation time (ms)
- **Normal**: <30,000ms (30 seconds)
- **Warning**: >60,000ms (large partition or slow disk)

#### 2. RocksDB Metrics

**Metric**: `rocksdb.read.latency`
- **Description**: RocksDB read latency (microseconds)
- **Normal**: <1000μs (1ms) for p99
- **Warning**: >5000μs (5ms) - check compaction or cache hit rate

**Metric**: `rocksdb.write.latency`
- **Description**: RocksDB write latency (microseconds)
- **Normal**: <2000μs (2ms) for p99
- **Warning**: >10000μs (10ms) - check compaction backlog

**Metric**: `rocksdb.compaction.pending`
- **Description**: Number of pending compactions
- **Normal**: 0-2
- **Warning**: >5 (write stall likely)

**Metric**: `rocksdb.block.cache.hit.rate`
- **Description**: Block cache hit rate (%)
- **Normal**: >90%
- **Warning**: <70% (increase cache size)

#### 3. Partition Metrics

**Metric**: `partition.count`
- **Description**: Number of partitions on this Store node
- **Normal**: Evenly distributed across nodes
- **Warning**: >2x average (rebalancing needed)

**Metric**: `partition.leader.count`
- **Description**: Number of Raft leaders on this node
- **Normal**: ~partitionCount / 3 (for 3 replicas)
- **Warning**: 0 (node cannot serve writes)

**Queries**:
```bash
# Check partitions and partitionStats by graph
curl --fail-with-body --user "hg:${PD_SECRET}" "${PD_REST}/v1/partitionsAndStats"
```

#### 4. gRPC Metrics

**Metric**: `grpc.request.qps`
- **Description**: Requests per second
- **Normal**: Depends on workload
- **Warning**: Sudden drops (connection issues)

**Metric**: `grpc.request.latency`
- **Description**: gRPC request latency (ms)
- **Normal**: <20ms for p99
- **Warning**: >100ms (network or processing bottleneck)

**Metric**: `grpc.error.rate`
- **Description**: Error rate (errors/sec)
- **Normal**: <1% of QPS
- **Warning**: >5% (investigate errors)

#### 5. System Metrics

**Disk Usage**:
```bash
# Check Store data directory
df -h | grep storage

# Recommended: <80% full
# Warning: >90% full
```

**Memory Usage**:
```bash
# JVM heap usage
curl http://192.168.1.20:8520/actuator/metrics/jvm.memory.used

# RocksDB memory (block cache + memtables)
curl http://192.168.1.20:8520/actuator/metrics/rocksdb.memory.usage
```

**CPU Usage**:
```bash
# Overall CPU
top -p $(pgrep -f hugegraph-store)

# Recommended: <70% average
# Warning: >90% sustained
```

### Prometheus Integration

**Configure Prometheus** (`prometheus.yml`):
```yaml
scrape_configs:
  - job_name: 'hugegraph-store'
    static_configs:
      - targets:
          - '192.168.1.20:8520'
          - '192.168.1.21:8520'
          - '192.168.1.22:8520'
    metrics_path: '/actuator/prometheus'
    scrape_interval: 15s
```

**Grafana Dashboard**: Import HugeGraph Store dashboard (JSON available in project)

**Partition state metrics**:
- `hg_partitions_offline`: local partitions whose work state is not `PState_Normal`.
- `hg_raft_leader_count`: Raft groups this Store currently leads.

### Alert Rules

**Example Prometheus Alerts** (`alerts.yml`):
```yaml
groups:
  - name: hugegraph-store
    rules:
      # Raft leader elections too frequent
      - alert: FrequentLeaderElections
        expr: rate(raft_leader_election_count[5m]) > 0.01
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Frequent Raft leader elections on {{ $labels.instance }}"

      # RocksDB write stall
      - alert: RocksDBWriteStall
        expr: rocksdb_compaction_pending > 10
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "RocksDB write stall on {{ $labels.instance }}"

      # Disk usage high
      - alert: HighDiskUsage
        expr: disk_used_percent > 85
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Disk usage >85% on {{ $labels.instance }}"

      # Store node down
      - alert: StoreNodeDown
        expr: up{job="hugegraph-store"} == 0
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "Store node {{ $labels.instance }} is down"
```

---

## Common Issues and Troubleshooting

### Issue 1: Raft Leader Election Failures

**Symptoms**:
- Write requests fail with "No leader"
- Frequent leader elections in logs
- `raft.leader.election.count` metric increasing rapidly

**Diagnosis**:
```bash
# Check Store logs
tail -f logs/hugegraph-store.log | grep "Raft election"

# Check network latency between Store nodes
ping 192.168.1.21
ping 192.168.1.22

# Inspect the shard roles in each entry under data.partitions
curl --fail-with-body --user "hg:${PD_SECRET}" "${PD_REST}/v1/partitions"
```

**Root Causes**:
1. **Network Partition**: Store nodes cannot communicate
2. **High Latency**: Network latency >50ms between nodes
3. **Disk I/O Stall**: Raft log writes timing out
4. **Clock Skew**: System clocks out of sync

**Solutions**:
1. **Fix Network**: Check switches, firewalls, routing
2. **Reduce Latency**: Deploy nodes in same datacenter/zone
3. **Check Disk**: Use `iostat -x 1` to check disk I/O
4. **Sync Clocks**: Use NTP to synchronize system clocks
   ```bash
   ntpdate -u pool.ntp.org
   ```

---

### Issue 2: Partition Imbalance

**Symptoms**:
- Some Store nodes have 2x more partitions than others
- Uneven disk usage across Store nodes
- Some nodes overloaded, others idle

**Diagnosis**

Use the PD leader's REST address for `PD_REST`. Check that `/v1/ready` reports `isLeader: true`,
then compare partition replicas and leaders across Stores.

```bash
PD_REST=http://192.168.1.10:8620
curl --fail-with-body "${PD_REST}/v1/ready"
curl --fail-with-body --user "hg:${PD_SECRET}" "${PD_REST}/v1/partitionsAndStats"
```

Adding a Store can leave replicas or leaders unevenly distributed. PD polls Store health
every 60 seconds. Shard and leader balancing are requested operations, and
`pd.patrol-interval` is unused by the scheduler.

**Request a rebalance**

Wait for current maintenance and replica moves to finish. Choose the request that matches the
imbalance. Both routes use HTTP GET and can change cluster state.

- To redistribute partition replicas, request a shard balance.

  ```bash
  curl --fail-with-body --user "hg:${PD_SECRET}" "${PD_REST}/v1/task/balancePartitions"
  ```

- To redistribute leadership across existing replicas, request a leader balance.

  ```bash
  curl --fail-with-body --user "hg:${PD_SECRET}" "${PD_REST}/v1/task/balanceLeaders"
  ```

An empty response can mean PD skipped the task. For leader balance, an empty map can also come
from a follower or a cluster that needs no transfers. A leader-balance response with
`status: 1001` means another maintenance task is active. Check the PD leader and current tasks
before retrying. A returned move or transfer plan describes work PD requested. Poll
`/v1/partitions` and `/v1/stores` to verify the resulting placement, leadership and Store health.

---

### Issue 3: Data Migration Slow

**Symptoms**:
- Partition migration takes hours
- Raft snapshot transfer stalled
- High network traffic but low progress

**Diagnosis**:
```bash
# Check Raft snapshot status
tail -f logs/hugegraph-store.log | grep snapshot

# Check network throughput
iftop -i eth0

# Check disk I/O during snapshot
iostat -x 1
```

**Root Causes**:
1. **Large Partitions**: Partitions >10GB take long to transfer
2. **Network Bandwidth**: Limited bandwidth (<100Mbps)
3. **Disk I/O**: Slow disk on target Store

**Solutions**:
1. **Increase Snapshot Interval** (reduce snapshot size):
   ```yaml
   raft:
     snapshotInterval: 900  # Snapshot every 15 minutes
   ```

2. **Increase Network Bandwidth**: Use 1Gbps+ network

3. **Parallelize Migration**: PD migrates one partition at a time by default
   - Edit PD configuration to allow concurrent migrations (advanced)

4. **Monitor Progress**:
   ```bash
   # Inspect partition states and shard progress under data.partitions
   curl --fail-with-body --user "hg:${PD_SECRET}" "${PD_REST}/v1/partitions"
   ```

---

### Issue 4: RocksDB Performance Degradation

**Symptoms**:
- Query latency increasing over time
- `rocksdb.read.latency` >5ms
- `rocksdb.compaction.pending` >5

**Diagnosis**:
```bash
# Check Store logs for compaction
tail -f logs/hugegraph-store.log | grep compaction
```

**Root Causes**:
1. **Write Amplification**: Too many compactions
2. **Low Cache Hit Rate**: Block cache too small
3. **SST File Proliferation**: Too many SST files in L0

**Solutions**:
1. **Increase Block Cache** (in `application-pd.yml`):
   ```yaml
   rocksdb:
     block_cache_size: 32000000000  # 32GB (from 16GB)
   ```

2. **Increase Write Buffer** (reduce L0 files):
   ```yaml
   rocksdb:
     write_buffer_size: 268435456  # 256MB (from 128MB)
     max_write_buffer_number: 8    # More memtables
   ```

3. **Restart Store Node** (last resort, triggers compaction on startup):
   ```bash
   bin/stop-hugegraph-store.sh
   bin/start-hugegraph-store.sh
   ```

---

### Issue 5: Store Node Unresponsive

**Symptoms**:
- gRPC requests timing out
- Health check fails
- CPU or memory at 100%

**Diagnosis**:
```bash
# Check if process is alive
ps aux | grep hugegraph-store

# Check CPU/memory
top -p $(pgrep -f hugegraph-store)

# Check logs
tail -100 logs/hugegraph-store.log

# Check for OOM killer
dmesg | grep -i "out of memory"

# Check disk space
df -h
```

**Root Causes**:
1. **Out of Memory (OOM)**: JVM heap exhausted
2. **Disk Full**: No space for Raft logs or RocksDB writes
3. **Thread Deadlock**: Internal deadlock in Store code
4. **Network Saturation**: Too many concurrent requests

**Solutions**:
1. **OOM**:
   - Increase JVM heap: Edit `start-hugegraph-store.sh`, set `Xmx32g`
   - Restart Store node

2. **Disk Full**:
   - Clean up old Raft snapshots:
     ```bash
     rm -rf storage/raft/partition-*/snapshot/*  # Keep only latest
     ```
   - Add more disk space

3. **Thread Deadlock**:
   - Take thread dump:
     ```bash
     jstack $(pgrep -f hugegraph-store) > threaddump.txt
     ```
   - Restart Store node
   - Report to HugeGraph team with thread dump

4. **Network Saturation**:
   - Check connection count:
     ```bash
     netstat -an | grep :8500 | wc -l
     ```
   - Reduce `store.max_sessions` in Server config
   - Add more Store nodes to distribute load

---

### State Machine Apply Failures

A partition that reports a Raft state machine error stops applying logs and is
not automatically restarted, including by the activity check. Inspect the Store
error log and repair the underlying storage or apply failure before manually
restarting the Store process. Restarting without repairing the cause may replay
the same failing entry. This protection does not undo writes already performed
by the failed entry.

### Raft Completion Timeouts

A write, table, graph or partition clean request waits up to `raft.rpc-timeout`
(10000 ms by default) for Raft. If Raft has not finished by then, the Store logs
`Raft did not finish in ... ms` and ends the call with the gRPC status
`DEADLINE_EXCEEDED`. The outcome is unknown: the change may still be applied
later, and other partitions in the same request may already have applied it.
Check the data before repeating a request that is not safe to run twice.

A 1.8.0 Java client does not repeat a write, table or graph change after this
error, and it keeps its cached partition routes. Its own `grpc.timeout.seconds`
is 100 seconds by default. If you raise `raft.rpc-timeout`, keep the client value
higher. Otherwise the client gives up before the Store answers and reads the
routes for all graphs from PD again.

A 1.7.0 Java client repeats the whole request or transaction up to ten times
(except for partition clean), including partitions and Stores that already
applied it. With the default timeout that takes about 148 seconds. After every
timeout it also drops its cached partition routes for all graphs and reads them
from PD again. See [Rolling Upgrades](#rolling-upgrades) before you run 1.8.0
Stores with 1.7.0 Servers.

A repeated graph delete can report success while the first one is still deleting
data. Check the Store log for `Raft did not finish` before reusing the graph name.

## Backup and Recovery

### Graph ID repair

To delete a graph ID prefix on one Store member, keep writes to the affected
graph paused. Avoid concurrent per-graph deletion, migration or cleanup on
the target partition.

1. Take a [full cold backup](#full-store-member-backup). Verify that an
   isolated restore can read known data in the affected partition.
2. On the PD leader, use `GET /v1/shardGroups` to check that the target
   Store ID belongs to the partition's shard group. Verify the numeric
   graph ID separately. Stop if either is uncertain. An invalid mapping can
   cause the Store's `GET /v1/partition/{id}` metrics lookup to fail even
   when the partition is present.
3. With the target Store running, send
   `GET /fix/delete_graph_id/{partition}/{graph_id}` to that Store.
   Use the partition ID for `{partition}` and the numeric graph ID for
   `{graph_id}`.
4. Check for `OK` and verify the result against the local data before
   resuming writes. The partition endpoint cannot verify prefix deletion.

The delete endpoint accepts graph IDs from `0` through `65534`. It returns
HTTP `400` for values outside that range before checking the partition.
It deletes the prefix from existing data tables in one batch. `OK` confirms
the local operation completed, including when none of those tables exist.
The operation bypasses Raft and uses RocksDB with its write-ahead log
disabled. A successful response carries no replica or crash-durability
guarantee.

Graph ID mapping and next-ID updates also run locally on that Store node. All
three repair writes return HTTP `404` before borrowing a session if the local
partition engine is absent or replaced while waiting. Once a repair acquires
the partition maintenance guard, engine destruction and shard-group departure
for that same partition wait for it. Independent per-graph deletion does not
use that guard.

### Backup Strategies

#### Full Store member backup

Use this procedure for a Store that will return as the same member. Keep the
configuration, Store ID, gRPC and Raft addresses, and configured storage paths
and order. PD must still recognize the original Store ID and partition
assignments.

1. Stop writes to the affected graph and gracefully stop the Store. Wait until
   the process exits before copying files.
2. Save the Store configuration and copy the complete contents of every
   configured `app.data-path` and `app.raft-path` directory. If `app.raft-path`
   is unset, Raft uses the data paths. The first data path also contains the
   Store identity and local partition metadata.
3. Rehearse recovery in an isolated deployment with matching PD metadata.
   Restore the files into empty directories at the original configured paths
   and start the Store with its saved configuration. Read known graph data in
   the affected partition and compare it with the expected values.

For same-member recovery, keep the original instance stopped while its
replacement is running. A local Raft snapshot archive is insufficient for this
procedure. The snapshot loader skips the RocksDB checkpoint while the
`should_not_load` marker is present.

### Disaster Recovery Procedures

#### Scenario 1: Single Store Node Failure

**Impact**: Partitions with replicas on this node lose one replica

**Action**:
1. **No immediate action needed**: Remaining replicas continue serving
2. **Monitor**: Check if Raft leaders re-elected
   ```bash
   curl --fail-with-body --user "hg:${PD_SECRET}" "${PD_REST}/v1/partitions"
   ```

3. **Replace Failed Node**:
   - Deploy new Store node with same configuration
   - PD automatically assigns partitions to new node
   - Wait for data replication (may take hours)
   - If the new node reuses the failed node's raft address with an empty data directory (for
     example a Kubernetes StatefulSet Pod rebuilt after its volume was lost), it registers under
     a new store ID while the old ID still holds its partitions. Retire the old ID on the PD
     leader so the replicas move to the new node:
     ```bash
     # Two entries share the address: the new ID and the old one
     curl --fail-with-body --user "hg:${PD_SECRET}" "${PD_REST}/v1/stores"
     ```
     Set `OLD_STORE_ID` to the old numeric store ID from that response, then run:
     ```bash
     curl --fail-with-body --user "hg:${PD_SECRET}" \
          -H 'Content-Type: application/json' -d '{"storeState":"Tombstone"}' \
          "${PD_REST}/v1/store/${OLD_STORE_ID}"
     ```
     Verify that the response reports the store as `Tombstone` before requesting a patrol:
     ```bash
     curl --fail-with-body --user "hg:${PD_SECRET}" "${PD_REST}/v1/task/patrolPartitions"
     ```
     Every shard group in `/v1/shardGroups` should then list the new ID, and the new node's
     `http://<store>:8520/v1/partition/<partitionId>` should answer for each group. After
     confirming those conditions, delete the old record:
     ```bash
     curl --fail-with-body --user "hg:${PD_SECRET}" -X DELETE "${PD_REST}/v1/store/${OLD_STORE_ID}"
     ```
     A successful removal returns the body `OK`. A failure can still return HTTP 200
     with a body other than `OK`. After confirming `OK`, query `/v1/stores`, check that the response
     has `status: 0` and that `data.stores` is an array, then confirm that no entry has
     the old `storeId`.

     Store versions that lack the fix for apache/hugegraph#3227 retain the old ID in the shard
     groups and leave the new node empty.

4. **Verify**: Check partition distribution
   ```bash
   curl --fail-with-body --user "hg:${PD_SECRET}" "${PD_REST}/v1/partitionsAndStats"
   ```

#### Scenario 2: Complete Store Cluster Failure

**Impact**: All data inaccessible

**Action**:
1. Use a rehearsed cluster recovery plan with coordinated PD and full Store
   member backups. Restore matching PD metadata if PD was lost.
2. Restore each member's complete data and Raft paths and start the Stores
   with their saved configurations. Check that the expected partitions have
   elected leaders.
3. **Verify Data**:
   ```bash
   # Check via Server
   curl http://192.168.1.30:8080/graphspaces/{graphspaces_name}/graphs/{graph_name}/vertices?limit=10
   ```

#### Scenario 3: Data Corruption

**Impact**: RocksDB corruption on one or more partitions

**Action**:
1. **Identify Corrupted Partition**:
   ```bash
   # Check logs for corruption errors
   tail -f logs/hugegraph-store.log | grep -i corrupt
   ```

2. **Stop Store Node**:
   ```bash
   bin/stop-hugegraph-store.sh
   ```

3. **Delete Corrupted Partition Data**:
   ```bash
   # Assuming partition 5 is corrupted
   rm -rf storage/raft/partition-5
   ```

4. **Restart Store Node**:
   ```bash
   bin/start-hugegraph-store.sh
   ```

5. **Re-replicate Data**:
   - Raft automatically re-replicates from healthy replicas
   - Monitor replication progress:
     ```bash
     tail -f logs/hugegraph-store.log | grep "snapshot install"
     ```

---

## Capacity Management

### Monitoring Capacity

**Disk Usage**:
```bash
# Per Store node
du -sh storage/

# Expected growth rate: Track over weeks
```

**Partition Count**:
```bash
# Point PD_REST at the PD leader.
PD_REST=http://192.168.1.10:8620
# Current partition count
curl --fail-with-body --user "hg:${PD_SECRET}" "${PD_REST}/v1/partitionsAndStats"

# Recommendation: 3-5x Store node count
# Example: 6 Store nodes → 18-30 partitions
```

### Adding Store Nodes

**When to Add**:
- Disk usage >80% on existing nodes
- CPU usage >70% sustained
- Query latency increasing

**Process**:
1. **Deploy New Store Node**:
   ```bash
   # Follow deployment guide
   # Historical 1.7.0 packages still include the "-incubating" suffix
   tar -xzf apache-hugegraph-store-incubating-1.7.0.tar.gz
   cd apache-hugegraph-store-incubating-1.7.0

   # Configure and start
   vi conf/application.yml
   bin/start-hugegraph-store.sh
   ```

2. **Verify Registration**:
   ```bash
   curl --fail-with-body --user "hg:${PD_SECRET}" "${PD_REST}/v1/stores"
   # New Store should appear
   ```

3. **Rebalance if needed.** On the PD leader, use the
   [partition imbalance procedure](#issue-2-partition-imbalance) to request replica moves.
   If only leadership is uneven, request a leader balance after any replica moves finish.

4. **Verify placement.** Query `/v1/partitions` and `/v1/stores` on the PD leader. Check that
   every shard group has the expected voting members and a leader, and that Store heartbeats
   are fresh.

Replica migration can leave learners in a Raft group while they receive a snapshot or catch up.
If the same membership change is retried after a catch-up timeout, Store resumes those learners
and promotes them to voting members after catch-up; it does not need to create them again.
Each catch-up check waits up to 600 seconds before returning `TASK_CONTINUE`. This is a
per-attempt wait, not an overall migration deadline; a peer that cannot catch up can keep
the operation pending across retries. Inspect its replication progress and errors before
continuing a node operation. This retry correction does not add durable task admission
or recovery of a migration task across a Leader change.
Verify the actual voter and learner lists before treating migration as complete: a target count
that includes learners is not proof of voting membership.

### Restoring Store Membership after a Restart

For a persisted partition, startup verifies the shard group directly with PD and refreshes
the derived local `SHARDGROUP` once per group when this Store is still a member and no
engine is running for the group. This lets JRaft restore its durable configuration even
when the business database contains older membership metadata. Running engines and
durable Raft configuration are not replaced by the PD bootstrap metadata.

Only PD's explicit `NOT_FOUND` response for a persisted graph partition skips that graph's
recovery, for example when it was dropped while the Store was offline. Other graphs can
still recover. The skipped graph's local data, partition-store location and Raft files
remain intact; a group with no remaining graph partitions does not start an engine.
A null/ambiguous result, invalid metadata or a failed PD lookup blocks recovery of the
whole Store process while retaining local data. This includes members with an unspecified
`None` role until PD reports usable member roles. Restore PD access or correct the reported
metadata before retrying startup; do not delete data or reset Raft peers to bypass a failure.
PD exclusion is not proof that a Store has been safely retired. Check every assigned
group after a restart before continuing a rolling operation. This recovery correction
does not establish why older derived metadata was persisted, or provide a complete
desired/observed membership protocol or protection against partial PD partition queries.

### Removing Store Nodes

**When to Remove**:
- Decommissioning hardware
- Downsizing cluster (off-peak hours)

**Process**:
1. **Start draining the Store**. Set `PD_REST` to the PD leader's REST URL, `PD_SECRET`
   to its REST password, and `STORE_ID` to the numeric ID of the Store to retire.

    ```bash
    curl --fail-with-body --user "hg:${PD_SECRET}" \
         -H 'Content-Type: application/json' -d '{"storeState":"Exiting"}' \
         "${PD_REST}/v1/store/${STORE_ID}"
    ```

   Check that the JSON response has `status: 0` and that `store.state` is `Exiting`.
   PD can return an error in the JSON body with HTTP 200. If a retry reports that
   the Store was already removed, query `/v1/stores` and confirm that this ID is
   `Tombstone` before proceeding to retirement verification. Resolve other errors
   before continuing.

2. **Verify retirement**. Keep the Store running while it drains. Wait for PD to report
   `Tombstone` for this Store and verify that no shard group references its ID. Check that
   the remaining replicas are healthy before stopping the Store. See the
   [PD Store lifecycle](../../hugegraph-pd/docs/api-reference.md#store).

3. **Stop Store Node**:
   ```bash
   bin/stop-hugegraph-store.sh
   ```

---

## Rolling Upgrades

<!-- TODO: verify the 1.8.0 package examples after publication; retain historical source-version and rollback paths. -->

The 1.8.0 package paths below illustrate a future release upgrade. Run these steps only after that release is published.

### Upgrade Strategy

**Goal**: Upgrade cluster with zero downtime

**Prerequisites**:
- Version compatibility: Check release notes
- Backup: Take full backup before upgrade
- Testing: Test upgrade in staging environment

**Writes during an upgrade from 1.7.0**: a 1.7.0 Server repeats a write when a
1.8.0 Store reports a [Raft completion timeout](#raft-completion-timeouts). The
repeat can overwrite a newer change to the same vertex or edge. To rule that out,
stop writes before Step 1 and start them again when all Servers run 1.8.0.

**Slow links between Stores**: the raft connect timeout of a Store is 500 ms in
1.8.0, it was 1000 ms in 1.7.0. When a round trip between two Stores takes more than
250 ms, set `raft.rpc-connect-timeout: 1000` in the copied `application.yml` before you
start the new version, see [Connect Timeout](distributed-architecture.md#connect-timeout).
PD can hold a shared `application-pd.yml` (KV key `S:FS`). When that copy also has this
setting, its value takes precedence once a Store has applied it, so check it as well, see
[Store Configuration](deployment-guide.md#store-configuration).

### Upgrade Procedure

#### Step 1: Upgrade Store Nodes (one at a time)

**Node 1**:
```bash
# Stop Store node
bin/stop-hugegraph-store.sh

# Backup current version
mv apache-hugegraph-store-incubating-1.7.0 apache-hugegraph-store-incubating-1.7.0-backup

# Extract new version (newer releases no longer include "-incubating")
tar -xzf apache-hugegraph-store-1.8.0.tar.gz
cd apache-hugegraph-store-1.8.0

# Copy configuration from backup
cp ../apache-hugegraph-store-incubating-1.7.0-backup/conf/application.yml conf/

# Start new version
bin/start-hugegraph-store.sh

# Verify
curl http://192.168.1.20:8520/v1/health
tail -f logs/hugegraph-store.log
```

**Wait 5-10 minutes**, then repeat for Node 2, then Node 3.

#### Step 2: Upgrade PD Nodes (one at a time)

Same process as Store, but upgrade PD cluster first or last (check release notes).

#### Step 3: Upgrade Server Nodes (one at a time)

```bash
# Stop Server
bin/stop-hugegraph.sh

# Upgrade and restart
# (same process as Store)

bin/start-hugegraph.sh
```

**Meta key prefix (`usePD=true`)**: the Server keeps its schema, graph spaces
and users in PD under `HUGEGRAPH/<cluster>/...`, where `<cluster>` is the
`cluster` option of `rest-server.properties` (default `hg-test`). Release 1.7.0
bound that name; master builds between #3008 (2026-07-10) and #3220 bound the
literal `hg` instead, because a graph was opened before the Server's own
binding. Since #3220 the Server binds `cluster` again and logs
`Meta cluster bound to '<cluster>' (keys under HUGEGRAPH/<cluster>/)` at
startup. If a Server comes up with an empty schema after an upgrade, compare
that line with the prefix your data lives under (1.7.0: `hg-test`; a master
snapshot from that window: `hg`) and set `cluster` in `rest-server.properties`
to the prefix that holds your data.

### Rollback Procedure

If upgrade fails:

```bash
# Stop new version
bin/stop-hugegraph-store.sh

# Restore backup
rm -rf apache-hugegraph-store-1.8.0
mv apache-hugegraph-store-incubating-1.7.0-backup apache-hugegraph-store-incubating-1.7.0
cd apache-hugegraph-store-incubating-1.7.0

# Restart old version
bin/start-hugegraph-store.sh
```

---

For performance tuning, see [Best Practices](best-practices.md).

For development and debugging, see [Development Guide](development-guide.md).
