# Upgrade HStore 1.7.0 on the same cluster

Use a matching 1.8 Store distribution with both the converter and the
startup guard. The guard provides `bin/hugegraph-store-check.sh`. A
converter-only build lacks that checker. Stop before downtime if either
command is missing. Obtain the integrated target distribution instead of
copying a script between releases.

```bash
test -x bin/upgrade-graph-id.sh && test -x bin/hugegraph-store-check.sh
```

For agent operation, use the `PROMPT.md` at the top of that package.

**Stop after verified staging by default.** The commands never switch paths,
start a service or open traffic. They build a new directory next to each
stopped Store root. Keep the original PD, Store and Server configuration,
Store IDs, addresses, graph names and topology together.

| Site | Route |
| --- | --- |
| Standalone Server with `backend=rocksdb` | Skip these HStore commands. Rehearse the ordinary backend upgrade on a matched cold copy. |
| HStore with no legacy rows and no previous upgrade attempt | Follow the regular upgrade procedure and run the stock preflight on every Store. |
| One proven historical owner, healthy stopped voters, all parent volumes visible together | Use the two central commands below. |
| Same conditions with disks staying on each host | Exchange small reports, one plan and one receipt per Store. |
| Populated replica missing a local registration | Only proceed with the additional PD comparison below. |
| Unknown ownership, competing graph registrations, partial previous upgrade, or incomplete source | Stop. Preserve the original data and resolve the history independently. |

## Before changing data

1. Confirm from deployment and writer history that all affected records
   belonged to one graph, including system writes. A graph list today,
   matching copies or PD records cannot prove this. The full backend name
   might be `DEFAULT/hugegraph/g`. Verify yours. In 1.7 even two graphs
   with different names can share and overwrite the same physical key.
   Do not change `usePD` to qualify. If 1.8 has opened these files, locate a
   trusted pre-upgrade backup. If a partition already has a real ID, confirm
   that it was allocated on 1.7 before the first write to that partition.
2. Rehearse in isolation. Inventory every PD, Store and Server, effective
   paths, owners, free space, addresses, partitions, ranges and voting
   replicas. Record graph and schema IDs, vertex and edge IDs, property
   types and values, endpoints, directions, indexes and query results.
   Resolve splits, moves, missing members and incomplete writes first.
3. Fence clients, stop background writers and prevent automatic starts.
   Stop Server after recording the baseline. While 1.7 PD and all Store
   replicas are still healthy, take a completed snapshot on every voter.
   Where the 1.7 local management operation is already enabled, the default
   request on each Store is `curl -fsS http://127.0.0.1:8520/test/snapshot`.
   It is asynchronous. Check the published snapshot and index on each
   voter and confirm that no temporary snapshot remains. Stop all Stores
   together. Verify that every Store JVM has exited before stopping PD
   and copying data. The 1.7 stop script can time out while the JVM is
   still shutting down, even after a shutdown message. Check the process
   and logs and let shutdown finish. Do not force termination.
   Preserve a separate immutable cold backup of every volume, PD state,
   configuration and binaries.
4. Use the Store OS account on Linux, Bash, Java 17 and GNU coreutils.
   Each worker needs the writable parent of its Store directory, on the
   same filesystem. Mount the parent, not the Store directory itself.
   Keep one real root per Store containing `db`, `raft` and
   `hgstore-metadata`. Separate DB and Raft paths, multiple roots per Store,
   linked directories, pending file deletion and Topling are outside this
   procedure. Use ordinary RocksDB options. Budget for the cold backup,
   a full new root, log segments, snapshots and compaction. Preserve sparse
   files. Logical record bytes in the report are not a free-space estimate.

**If the cluster is already stopped, do not boot it just to refresh a
snapshot.** A post-snapshot MERGE may already be reflected in the live DB.
Even starting the old binary can add the same value again. A mismatched
snapshot, unverified log boundary or data entry after the checkpoint stops
this procedure. Keep all copies and establish a consistent source and
application baseline independently. Never edit log entries, indexes, graph
registrations or ID mappings by hand.

## All volumes together

Run from the 1.8 Store directory. Substitute the verified owner and actual
roots. Put only the full set of stopped Store roots in the array. Keep a
written mapping from each maintenance mount to its original host and path.

```bash
set -eo pipefail
owner=DEFAULT/hugegraph/g
roots=(/mnt/a/storage /mnt/b/storage /mnt/c/storage)
pd=()
bin/upgrade-graph-id.sh --check "$owner" "${roots[@]}" "${pd[@]}"
```

For one Store use one element in `roots`. Compare the `placement` lines
with the recorded PD inventory. Each lists a half-open range and the
voting Store IDs paired with their Raft addresses. An untouched group
without a graph range is marked `empty unregistered group`. Stop on any
discrepancy. With no legacy keys, do not stage. Otherwise require a clean
check, proven history and enough space.

The partition summary's `data` digest covers business records and must
agree across voters of that partition. The `Staged` line reports a whole
database digest including local metadata. Those digests can differ across
voters. The tool checks each database against its own source.

```bash
bin/upgrade-graph-id.sh --stage "$owner" "${roots[@]}" "${pd[@]}"
```

Expect exit zero and `All roots staged`. Proceed to the checks before cutover.

## Disks stay on separate hosts

The same topology checks run on a coordinator without Store mounts.
Use an empty private directory per attempt, on each machine. The example
uses `/work/gid` on each and assumes the directory already exists.
Use distinct filenames. Transfer only the named files, unchanged, through
a trusted channel. Do not edit JSON or round Store IDs in a spreadsheet.

1. On each stopped Store host, set the exact graph name, local root and
   a unique name for this Store. Send the resulting report to the
   coordinator. A successful report alone says nothing about other voters.

   ```bash
   set -euo pipefail
   owner=DEFAULT/hugegraph/g
   root=/srv/hg/storage
   name=a
   bin/upgrade-graph-id.sh --report "$owner" "$root" "/work/gid/$name.json"
   ```

2. On the coordinator, check that every expected Store is represented.
   Use the same distribution and owner. Supply the cold PD directories
   as described below when needed.

   ```bash
   set -eo pipefail
   owner=DEFAULT/hugegraph/g
   pd=()
   bin/upgrade-graph-id.sh --plan "$owner" /work/gid/plan.json /work/gid/{a,b,c}.json "${pd[@]}"
   ```

   If no legacy records were found, no plan is written. Otherwise send
   the exact same plan to all workers. It includes the checked inventory,
   graph, voting sets, snapshot boundaries, ranges and logical digests.
   Each report or plan is limited to 64 MiB.

3. On each worker use its original variables. The worker repeats local
   inspection and must match the plan before it creates a new root.

   ```bash
   bin/upgrade-graph-id.sh --stage-local "$owner" "$root" /work/gid/plan.json "/work/gid/$name.ready"
   ```

   Keep `$root.graphid-1.8` fenced. Collect the successful receipts on
   the coordinator. If any worker fails, do not activate any output.

4. On the coordinator require every receipt exactly once.

   ```bash
   bin/upgrade-graph-id.sh --verify "$owner" /work/gid/plan.json /work/gid/{a,b,c}.ready
   ```

   This checks Store identity and the exact plan, including the attempt.
   It does not read remote disks, authenticate a sender or detect a later
   write. Preserve the source and staged roots exclusively until cutover.
   The operator coordinates the whole cluster. There is no distributed
   atomic rename.

## Resolve conflicting registrations first

If the diagnostic reports a partition ID and a record count, stop.
An absent requested registration with other records can mean the wrong
graph or partition. A present registration with extra records can mean
another graph shares the database. Check the original deployment and
write history. Never remove registrations or use `--pd` to override a
conflict. The following exception applies only to an empty registration
list in a populated database.

## When a populated voter lacks a local registration

Stop at a missing-owner message. If there is no independent proof of the
sole historical owner, stop here. A cold PD database can only confirm
current placement. Use this path only for real PD with the same graph
already registered in another partition on **each** affected Store.
At least one voter of each populated partition must have a normal
registration. Every voter must be present with identical graph data,
allocation, membership and snapshot boundary. If another
graph is registered in a partition DB, records conflict or a
populated group has no registration at all, the tool refuses conversion.

For a verified case, on the maintenance host or coordinator set the
following array **instead of** `pd=()` in the preceding examples. Supply
the actual `pd_data/rocksdb` directories of all PDs from the same clean
shutdown. Use one directory for one PD. Work on their private cold copies,
never on live PD files. The operator must account for every PD.

```bash
pd=(--pd /backup/a/pd_data/rocksdb /backup/b/pd_data/rocksdb /backup/c/pd_data/rocksdb)
```

Use that array for the central check and stage, or for planning only on
separate hosts. The tool checks the graph's ranges, Store IDs, Raft
addresses and voters against each supplied PD copy. It never manufactures
a local registration. After startup confirm that PD synchronization has
restored the missing local partitions and that every replica is healthy.
A genuinely untouched empty group is different. It receives no mapping.

## Check before cutover

For each staged root require intact `db`, `raft` and `hgstore-metadata`,
no `INCOMPLETE` marker, success for the complete attempt and the original
root still present. For either route, set `root` to each original root
at its current mount point and use that Store's effective configuration.

```bash
root=/srv/hg/storage
bin/hugegraph-store-check.sh --check --config /srv/hg/conf --data-path "${root}.graphid-1.8"
```

Require exit zero and match the reported DB and snapshot counts against
the inventory. Both the offline check and Store startup refuse a data root
containing `INCOMPLETE`, even before staging creates any databases. Never
delete the marker to force a check to pass. An unmarked empty directory
can pass with zero databases.

A clean checker cannot prove ownership, original completeness or a successful
switch elsewhere. On a nonzero exit, an unexpected result, an interrupted
operation or a possible source change, stop all cutover work. Quarantine
the entire output set outside Store discovery paths. Preserve the originals
and all reports. Never combine attempts or rely on a missing marker alone.

## Authorized cutover and rollback

1. Keep traffic fenced. Confirm all paths, volume identity and ownership
   before the first move. Require unused backup paths and no links. On
   each volume rename the original root to a dedicated sibling such as
   `storage.1.7`, then rename the staged sibling to the original path.
   Record each rename and sync each volume. The script never performs
   these moves. With all volumes together, repeat the following check on
   the complete switched set before unmounting. Require exit zero and
   `No legacy graph keys found. Nothing staged.`

   ```bash
   bin/upgrade-graph-id.sh --check "$owner" "${roots[@]}" "${pd[@]}"
   ```

   For separate hosts retain all verified receipts. Never substitute one
   voter for the entire cluster. On both routes restore the original mounts.
   Before starting any service, check every installed root with its own configuration.
   Require exit zero and the same DB and snapshot counts as above.

   ```bash
   root=/srv/hg/storage
   bin/hugegraph-store-check.sh --check --config /srv/hg/conf --data-path "$root"
   ```

2. Start matched 1.8 PDs, Stores, then Servers with the original identities
   and settings. Do not initialize a new graph. Confirm leaders, replicas,
   partition registration and application reads through every Server.
   A listening port or an Up heartbeat alone is insufficient. On an isolated
   rehearsal copy check a first write, new snapshots, a complete cold restart,
   and all old and new records. Verify remote snapshot installation separately
   where required. Open traffic only after acceptance.
3. On any failure keep traffic fenced. The rollback depends on whether
   any 1.8 process has started.

   - Before the first rename, leave all originals in place.
   - After **some or all** renames but before startup, including a failed
     installed-root check, keep every service stopped. Reverse only this
     attempt's recorded moves, in reverse order. Move each activated root
     to a fresh quarantine path before restoring its matching `storage.1.7`
     to `storage`. Leave untouched volumes alone. If any path or backup is
     uncertain, restore the complete matching cold backup.
   - After any 1.8 process starts, stop the new services. Restore the full
     cold backup including PD, all Stores, configuration and binaries.
     Reconcile any new writes separately. A binary downgrade cannot undo
     a persisted ID allocation.

   Verify the complete original inventory and baseline before reopening
   traffic.

4. When this procedure cannot be used, consider a logical migration only
   if an independently trusted source is complete and ownership is known.
   Never boot a copy whose replay could repeat a write. Check the files
   visible to the restore process against the export inventory before
   changing the target graph mode. See `docs/graphid-upgrade.md` in the
   Store distribution. An export cannot recreate lost or invisible records.
