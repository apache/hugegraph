# Offline GraphID upgrade for HStore 1.7.0

This offline upgrade reuses the original Store volumes for a **single verified
historical owner** of the reserved `0xFFFE` prefix. It prepares a new Store directory beside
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
| Pending file deletion in Store metadata | Stop. Check the original paths offline against a trusted 1.7 backup before any restart. Startup can delete the listed directories. If a path is absent, its record can persist across restarts. |
| Replica or snapshot mismatch, pending data in the log, interrupted shutdown | Reconcile on 1.7 first. Quiesce writes and obtain fresh completed snapshots. |
| Legacy rows alongside mapped rows or an allocation in the same partition, unknown history, shared rows or key collisions | Stop. Preserve every copy, including backups from before any upgrade. Reconcile ownership and write/delete history separately. |

The converter rewrites graph tables only. A key starting with `0xFFFE` in the
default column family would survive conversion and prevent Store startup.
Both `--check` and `--stage` stop before creating output in this case.
Keep the original data intact and investigate the key offline.

GraphID allocation is local to a partition. Ordinary 1.7 batch writes do
not allocate IDs. If a mapping already exists, verify when and why it was
created **before** proceeding. Stop if its origin is unknown or 1.8 ever
opened the Store. For example, a documented 1.7 mapping set before the first
write can put every row in one partition under ID 7 while a second partition
uses only `0xFFFE`. The tool copies the first partition with its mapping, slot
and snapshot intact. It converts the second only if it has no mapping, slot
or allocator cursor. All voters of each partition must agree.

A physical key has two GraphID bytes, a logical key and a two-byte code. In 1.7
some batch writes used the missing-ID sentinel. In 1.8 a real ID can be allocated
during replay **before the first client write**. Reads then follow the new prefix
and stop seeing old rows. A binary downgrade cannot undo persisted mappings.

**Run the check before the first 1.8 Store startup on these 1.7 files.**
If an earlier attempt reached Store startup, preserve that state and return to a trusted
pre-upgrade backup. Check for deleted graphs and system graphs before
requesting new snapshots. Snapshotting may remove older log evidence.
The command checks the current files. A clean result cannot prove historical
ownership or rule out an earlier write, delete or truncate.

Establish historical ownership from deployment history,
source records or an authoritative backup. The current graph list, a unique
graph name today, a sample of keys and an empty destination are each
insufficient. Check system graphs too. For example, a user graph and
`DEFAULT/~sys_graph/g` can share a physical key. Changing a setting, adding
a mapping or combining the two views cannot recover overwritten values.
If a trusted logical source still exists, full export to an empty cluster is
a fallback. It cannot restore rows already invisible to that source.

## Before stopping

1. Confirm that one maintenance host can exclusively mount all Store parent
   volumes together. Record each volume ID, original host, path and owner.
   Record the graph's exact internal name, PD state, Store IDs, Raft addresses,
   partition ranges and voters. Rehearse on an isolated, matched copy.
2. Fence clients, stop background writers and disable automatic restarts.
   With writes frozen, record schema IDs, typed vertices and edges, direction,
   endpoints, indexes, query answers and application-specific expiry and task
   checks for comparison. Stop Server. While 1.7 PD and all voters are
   healthy, obtain a completed 1.7 snapshot on every voter for every partition.
   Use the 1.7 Store snapshot operation on each Store. On a host with the
   local 1.7 management endpoint enabled on its default port, run
   `curl -fsS http://127.0.0.1:8520/test/snapshot`. Keep the endpoint private.
   The request commits a small Raft command per group through the leader.
   Completion is asynchronous. Wait for a new published `snapshot_<index>`
   directory on **every** voter. Confirm a common index, term and membership
   per group. Direct JRaft requests can leave different boundaries.
3. Cleanly stop every Store and then PD. Keep an independent, restorable cold
   backup of PD, **all** Store roots and their configurations from this boundary.
   Preserve sparse Raft segments when copying the files. For example, use
   GNU `cp -a --sparse=always` for a cold file backup on independent media.
   Compare `du -sh` with `du -sh --apparent-size` to detect sparse allocation.
   Allow space on each volume for the backup, staged data, logs, checkpoints,
   WAL and subsequent compaction. Check that you can restore the backup.

Use Java 17 and Linux with GNU coreutils. Run as the Store owner. The command
needs a single view of all stopped roots with reliable POSIX locks, stable paths
and writable parent directories. Mount the volume containing each Store
directory so the original and staged roots can be renamed on that volume.
The root itself cannot be a mount point. Keep paths stable and exclusive
until cutover. A deletion path absent on the maintenance host can refer to
a live directory when the volume returns to its original location. The tool
therefore refuses every pending deletion record.

Each root contains `db`, `raft` and `hgstore-metadata`.
Each partition needs exactly one DB directory, such as `00000` or
`00000_52` after an earlier snapshot install. Split data paths, multiple
DB versions, custom tables, symlinks, learners and membership changes
are outside this path. Use only the
standard HStore RocksDB options. **Never run the converter once per replica**
of a multi-voter group.

## Inspect and stage

From the 1.8 Store distribution, use one invocation per step. For a single
Store, use its local path, for example `roots=(/srv/hg/storage)`.
If three hosts each use `/srv/hg/storage`, mount their stopped parent volumes
as `/mnt/store1`, `/mnt/store2` and `/mnt/store3` on the maintenance host.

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
roots with no `INCOMPLETE` marker. The tool runs GNU `sync -f` on the staging
volumes to persist the markers, then all outputs before clearing any marker,
and finally the removals. A missing marker alone cannot establish success.
On failure some markers may already be gone. Treat every output as unusable.
Keep services stopped and quarantine the whole set outside Store discovery paths. Resolve
the cause and rerun from the unchanged originals. Existing outputs block a
retry. Never use an individual verified DB or a subset of the staged roots.

### If a populated partition is missing its owner

A follower can hold all the rows without a local graph partition record.
A successful leader read does not establish that every voter has this record.
For `Missing owner for a nonempty partition`, keep the original backup and
compare PD, graph history, data and membership before restarting anything.

Before a restart, rule out pending file deletions on **every** root. The
check stops at the first error. If it stopped at a missing owner, later
Stores may not have been examined. Repeat the same all-root `--check`
with each unchecked root first. A missing-owner error during partition
inspection comes after the deletion check for that Store. Stop on any
other error or uncertainty. Never stage a subset of the roots.

On an isolated copy of a healthy, single-owner 1.7 cluster, try one normal
1.7 restart with the original PD and all Stores, keeping writers fenced.
In a three-Store rehearsal each Store already knew the graph on at least one
partition. Restart and fresh snapshots brought matching registrations from
five to nine out of nine replicas. This recovery is not guaranteed. Never
create a mapping or copy a registration by hand.

Repeat the read comparison, snapshot and shutdown steps. Verify that graph
data, mappings, ranges and voters are unchanged. Take a new matched cold
backup and run `--check` on all roots again. If any record is still missing
or the comparison fails, stop and investigate on 1.7.

## Switch and verify

Keep all writers and automatic restarts disabled. The tool releases its
locks when it exits. A write to the old Store after staging will be absent
from the new copy. The post-switch check cannot detect it. If the source
may have changed, stop the switch, preserve both sets and repeat the
procedure from a verified 1.7 state.

1. Keep every service stopped. After successful staging, check **all**
   destination paths before moving any root. In the same Bash session,
   with the original `roots` and `owner` still set, run

   ```bash
   (
     set -eu
     (( ${#roots[@]} > 0 ))
     for root in "${roots[@]}"; do
       next="$root.graphid-1.8"
       [[ -d "$root" && ! -L "$root" && -d "$next" && ! -L "$next" ]]
       [[ ! -e "$root.1.7" && ! -L "$root.1.7" ]]
       [[ ! -e "$next/INCOMPLETE" && ! -L "$next/INCOMPLETE" ]]
       [[ -d "$next/db" && -d "$next/raft" && -d "$next/hgstore-metadata" ]]
     done
     sync -f -- "${roots[@]}"
     for root in "${roots[@]}"; do
       mv -T -- "$root" "$root.1.7"
       mv -T -- "$root.graphid-1.8" "$root"
     done
     sync -f -- "${roots[@]}"
     bin/upgrade-graph-id.sh --check "$owner" "${roots[@]}"
   )
   ```

   Require exit zero and `No legacy graph keys found. Nothing staged.`
   Compare the resulting inventory with the recorded one. Renames are local
   to each volume. If a check fails before the first rename, leave all roots
   in place. A pre-existing `storage.1.7` is not a rollback copy from this
   switch. If a rename has started, keep everything stopped and follow the
   rollback steps below. After success, unmount any maintenance mounts, return each
   volume to its recorded host and verify the configured path and ownership.
2. Start the matched 1.8 PD, all Stores and Server in that order. Keep the
   original Store identities, addresses and graph configuration. Confirm
   that every partition has the expected voters, a leader and healthy replicas.
   Compare the full read baseline. Check cross-graph isolation independently.
3. Confirm the rehearsal covered first batch write, cold restart and log replay.
   For groups with followers, also verify remote snapshot installation and
   follower recovery. Open writes only after all checks pass.

## Roll back before opening writes

Stop all services. Inspect every root before undoing a partial switch. Leave
untouched originals in place. Reverse only renames confirmed to belong to
this attempt. On each such volume, move any activated `storage` to a fresh
quarantine path, then rename `storage.1.7` to `storage`.
Keep unused staged copies separate. If uncertain, restore the independent
cold backup. Sync the volumes and return them to their original hosts.

Restore the matched 1.7 PD state, configuration and binaries with all original
Stores. Start PD, Stores and Server in order. Verify the baseline before
opening traffic. Retain the old roots through acceptance and backup retention.
After writes resume, restoring the backup loses later changes unless reconciled
separately. There is no automatic post-write downgrade.

## What the converter preserves

- Only the first two bytes of affected graph keys change. The remainder of
  each key and every value are compared byte for byte on reopen. The default
  column family is metadata. An affected partition must contain only legacy
  graph rows and no mappings, slots or cursor. This makes GraphID 0 available
  for its sole owner. The converter adds that mapping and reserves its slot.
  It never uses logical-key prefixes to divide one table between graphs.
- New DBs use bounded batches and isolated mutable files. Immutable SSTs may
  use hard links where available. Hard links save space but do not provide an
  independent backup. Work remains proportional to the data on all replicas.
- The input snapshot must have the same logical contents as its own active
  DB. A leadership callback can create the local shard record or advance
  its configuration counter. The voters must still match. The checkpoint
  keeps the original value or absence of that record. Across voters the
  tool compares graph records, partition metadata, GraphID mapping,
  allocator cursor, Raft membership, index and term. A read can create an
  extra empty table on one voter.
- An untouched group can lack a graph partition record on all voters.
  Its DB and Raft directories must exist with a matching snapshot and no
  records except optional local shard metadata. The group keeps its empty
  state and receives no mapping. This exception requires the original 1.7
  layout with one graph partition per shard group. Different counts or
  custom ranges require separate review. Compare the entire inventory with
  PD before switching.
- A log suffix is allowed only for consecutive
  configuration entries with unchanged voters. The JRaft configuration
  column family must agree with the log. The last retained configuration
  through the snapshot, if present, must match the snapshot voters.
  Any data tail requires returning
  to a verified 1.7 state and taking another snapshot. A retained boundary
  entry is checked inline or read directly from its segment. The segment
  reader limits one record to 64 MiB. Investigate read or metadata errors
  before taking a fresh snapshot. Never change an index or discard log files
  to make a check pass.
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
exercise the planner and conversion kernel. The separate source workflow
uses the official 1.7.0 PD, Store and Server images pinned by digest. It
checks 29 vertices, 63 edges, four index states and 16 query answers. It
archives the stopped 1.7 source. Upgrade acceptance requires separate tests.

To reproduce the source check on Linux with Docker Compose v2+, Python 3.9+
and curl, select a fresh output directory and run

```bash
python3 hugegraph-store/hg-store-test/src/test/graphid-rekey/official-17-source.py \
  ./graphid-17-source
```

To reproduce the 34-vertex upgrade case, add five custom-ID
vertices after the initial snapshot and take a second completed snapshot
before shutdown. Retain the exact 1.7 distributions and candidate hashes with
the rehearsal results.

The single-owner rehearsal uses local Server graph registration
(`usePD=false`) with the HStore backend and a real PD. The Server setting does
not disable Store replication. Do not change the setting of a live deployment
to try to qualify it. A cluster with shared system and business data is a
separate recovery case. A successful rehearsal does not certify custom merge
operators, application TTL or large-volume performance.
