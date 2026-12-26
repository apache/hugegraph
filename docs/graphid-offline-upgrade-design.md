# Offline GraphID upgrade for HStore 1.7.0

This is a stopped, same-machine upgrade path for a **single verified historical
owner** of the reserved `0xFFFE` prefix. It prepares a new Store directory beside
each original. You keep the original paths, topology, Raft groups, schema,
vertex IDs and edge IDs. No logical export or import is required on this path.

See [the upgrade issue](https://github.com/apache/hugegraph/issues/3224)
and [the separate startup guard](https://github.com/apache/hugegraph/pull/3473).
The proposed guard can refuse an unsafe start. This command converts the data.
It runs only during a maintenance window and adds no branching to normal reads.

## Decide whether to use this path

| Cold 1.7 state | Action |
| --- | --- |
| No legacy graph records | Use the ordinary upgrade procedure after the usual checks. The converter has no work to do. |
| One proven owner, all replicas present, current matching snapshots, supported layout | Follow the steps below. |
| Replica or snapshot mismatch, pending data in the log, interrupted shutdown | Reconcile on 1.7 first. Quiesce writes and obtain fresh completed snapshots. |
| Mixed old and new prefixes, a previously assigned ID for an affected graph, unknown history, shared rows, key collisions | Stop. Preserve every copy, including backups from before any upgrade. Reconcile ownership and write/delete history separately. |

A physical key has two GraphID bytes, a logical key and a two-byte code. In 1.7
some batch writes used the missing-ID sentinel. In 1.8 a real ID can be allocated
during replay **before the first client write**. Reads then follow the new prefix
and stop seeing old rows. A binary downgrade cannot undo persisted mappings.

The operator must establish historical ownership from deployment history,
source records or an authoritative backup. The current graph list, a unique
graph name today, a sample of keys and an empty destination are each
insufficient. Check system graphs too. For example, a user graph and
`DEFAULT/~sys_graph/g` can share a physical key. Changing a setting, adding
a mapping or combining the two views cannot recover overwritten values.
If a trusted logical source still exists, full export to an empty cluster is
a fallback. It cannot restore rows already invisible to that source.

## Before stopping

1. Record the graph's exact internal name, the PD state, the Store IDs, Raft
   addresses, partition ranges, voters and data paths. Save schema IDs, typed
   vertex and edge records, direction, endpoints, indexes and query answers for
   comparison. Include application-specific expiry and task checks.
2. Arrange maintenance downtime. Fence client traffic, stop background writers,
   stop Server and disable automatic restarts. While 1.7 PD and all voters are
   healthy, obtain a completed 1.7 snapshot on every voter for every partition.
   For example, a JRaft administrator can request a snapshot for each
   `hg_<partition-id>` at each voter's Raft address via `CliService.snapshot`.
   Wait for replication and publication of the final snapshot on every voter.
   A successful request alone is insufficient.
3. Cleanly stop every Store and then PD. Keep an independent, restorable cold
   backup of PD, **all** Store roots and their configurations from this boundary.
   Preserve sparse Raft segment files. Ensure there is room for the backup,
   staged data, logs, checkpoints, WAL and subsequent compaction on each volume.

Use Java 17 and Linux with GNU coreutils. Run as the Store owner. The command
needs a single view of all stopped roots with reliable POSIX locks, stable paths
and writable parent directories. Mount the volume containing each Store
directory so the original and staged roots can be renamed on that volume.
Keep these paths stable and exclusive until cutover. Each root directly contains `db`, `raft` and
`hgstore-metadata`. Split data paths, multiple DB versions, custom tables,
symlinks, learners and membership changes are outside this path. Use only the
standard HStore RocksDB options. **Never run the converter once per replica**
of a multi-voter group.

## Inspect and stage

From the 1.8 Store distribution, use one invocation per step. For a single
Store, pass only that root. For a three-Store deployment the paths below
represent the original stopped volumes visible from the maintenance host.

```bash
owner='DEFAULT/hugegraph/g'
roots=(/mnt/store1/storage /mnt/store2/storage /mnt/store3/storage)
bin/upgrade-graph-id.sh --check "$owner" "${roots[@]}"
```

Compare the Store IDs and Raft addresses with your PD inventory. Review each
partition's voter count, snapshot index and term, target ID and record digest.
The check reads the data and snapshots in full. Its byte counts are the
uncompressed keys and values per voter. They do **not** predict peak disk
space. Include repeated replicas. Do not add free space twice for roots on
the same volume. Rehearse with the actual data and allow for separate backups,
logs, WAL and compaction.

If the command reports nothing to stage, do not switch paths. Run the next
command only after the ready message and after confirming ownership, backup
and available space.

```bash
bin/upgrade-graph-id.sh --stage "$owner" "${roots[@]}"
```

The tool rechecks the inputs. It creates `storage.graphid-1.8` **beside** each
`storage` root. The tool never switches live paths or starts services. Require
a zero exit, the final `All roots staged` message and a complete set of sibling
roots with no `INCOMPLETE` marker. On any error, leave everything stopped and
quarantine the entire output set away from the Store discovery paths. Resolve
the cause and rerun from the unchanged originals. Existing outputs block a
retry. Never use an individual verified DB or a subset of the staged roots.

## Switch and verify

1. Keep all services stopped. At each original host path move `storage` to an
   unused sibling such as `storage.1.7`, then rename `storage.graphid-1.8` to
   `storage` on the same filesystem. For example, on each stopped volume,
   with `root` set to the corresponding full path in `roots`, run

   ```bash
   test ! -e "$root.1.7" && test ! -L "$root.1.7" &&
     mv -T -- "$root" "$root.1.7" &&
     mv -T -- "$root.graphid-1.8" "$root"
   ```

   Verify the full inventory before any
   restart. A rename is local to one filesystem. If interrupted, complete or
   reverse the whole set with traffic and automatic restarts still fenced.
2. Start the matched 1.8 PD, all Stores and Server in that order. Keep the
   original Store identities, addresses and graph configuration. Confirm
   that every partition has the expected voters, a leader and healthy replicas.
   Compare the full read baseline. Check cross-graph isolation independently.
3. Before accepting business writes, prove the first batch write, cold restart,
   log replay, remote snapshot installation and follower recovery on a rehearsal
   copy. After sign-off reopen writes and monitor these checks in service.

**Rollback boundary.** Before accepting writes, stop the entire candidate set
and restore the matched 1.7 PD, every original Store root, the old configuration
and the old binaries. Verify the original baseline before opening traffic.
Restoring a backup after writes loses later changes unless reconciled separately.
There is no automatic post-write downgrade.

## What the converter preserves

- Only the first two bytes of affected graph keys change. The remainder of
  each key and every value are compared byte for byte on reopen. The default
  column family is metadata. The converter adds a legal GraphID mapping and
  reserves its allocator slot. It never points an unmapped graph at legacy rows.
- New DBs use bounded batches and isolated mutable files. Immutable SSTs may
  use hard links where available. Hard links save space but do not provide an
  independent backup. Work remains proportional to the data on all replicas.
- The input snapshot must have the same logical contents as its own active
  DB. Across voters the tool compares graph records, partition metadata, target
  mappings and Raft membership, index and term. An empty, lazily created table
  may exist on only one voter. A suffix is allowed only for consecutive
  configuration entries with unchanged voters. The JRaft configuration
  column family must agree with the log. Any data tail requires returning
  to 1.7 and taking another snapshot.
- The output checkpoint is made from the verified converted DB at that same
  boundary. JRaft gets a new file table and file checksums. The local
  `should_not_load` marker stays outside the transfer list. Raft log segments
  and voting state are copied without editing indexes, terms or log entries.

## Verification

Run the native DB and snapshot tests on Linux from the repository root.

```bash
mvn test -pl hugegraph-store/hg-store-test -am -Pstore-core-test \
  -Dtest=GraphIdUpgradeTest -Dsurefire.failIfNoSpecifiedTests=false
```

Confirm that Surefire reports tests for `GraphIdUpgradeTest`.
The two standalone probes in `hugegraph-store/hg-store-test/src/test/graphid-rekey`
exercise the planner and conversion kernel. The separate official 1.7 source workflow
checks 29 vertices, 63 edges and 16 query answers. That job creates the source
fixture only. To reproduce the 34-vertex upgrade case, add five custom-ID
vertices after the initial snapshot and take a second completed snapshot
before shutdown. Retain the exact 1.7 distributions and candidate hashes with
the rehearsal results.

The single-owner rehearsal uses local Server graph registration
(`usePD=false`) with the HStore backend and a real PD. The Server setting does
not disable Store replication. Do not change the setting of a live deployment
to try to qualify it. A cluster with shared system and business data is a
separate recovery case. A successful rehearsal does not certify custom merge
operators, application TTL or large-volume performance.
