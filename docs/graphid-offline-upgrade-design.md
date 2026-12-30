# Offline GraphID upgrade for HStore 1.7.0

Use the [operator guide](../hugegraph-store/docs/graphid-offline-upgrade.md)
or the [one-paste prompt](../hugegraph-store/docs/graphid-upgrade-prompt.md).
The Store package includes both. A standalone Server with
`backend=rocksdb` does not need the HStore converter.

In 1.7 some batch writes used the missing-ID sentinel `0xFFFE`. A physical
key consists of two GraphID bytes, a logical key and a two-byte code.
In 1.8 even replay can allocate a real ID before any new client write.
Reads then use the real prefix and can miss the old rows. Creating a
mapping alone cannot fix this. A binary downgrade does not undo an
allocation.

The tool needs one independently proven historical owner. A user graph
and a system graph such as `DEFAULT/~sys_graph/g` could have shared
physical keys. Today's registrations, PD placement, a scan and matching
replicas cannot establish who wrote every previous value. Preserve all
evidence of graph creation, deletion and writes. A logical migration is
only possible from an independently verified complete source.

## One plan for central and distributed staging

```text
co-mounted: --check  ->  --stage                 -> all roots staged
per host:   --report ->  --plan (coordinator)
                             |
                   one plan for all workers
                             |
                       --stage-local             -> one receipt per Store
                             |
                         --verify                -> all receipts accounted for

both:   stock preflight on every root -> operator cutover -> application checks
```

Local inspection reads each database and checkpoint, then produces an
inventory with Store identity, metadata digest, partition registration,
Raft boundary, allocation and data digest. Both routes run the same
membership, range and replica comparisons. Workers reopen only local
paths and verify their own complete inventory against the agreed plan.
A receipt is issued after the new root has been checked and synced. It
binds the Store ID and metadata digest to the SHA-256 of that exact plan.
Every plan has a new attempt ID, even for unchanged data. A coordinator
rejects missing, duplicate or mixed receipts. Receipts do not authenticate
senders or cover changes made after staging. Keep all paths exclusive
and transfer artifacts through a trusted channel.

A populated voter with no local partition registration is normally
refused. The optional cold PD comparison checks the registered graph's
partition ranges, IDs and voting Stores, including their Raft addresses.
All supplied PDs must agree. A peer must have the registration, the
affected Store must already know this graph in another partition, and
all copies must agree on the data, snapshot and ID allocation. This
excludes unregistered groups and unidentified Stores. A real PD can
synchronize a missing local partition at startup. The converter never
writes a registration. Verify that synchronization on the rehearsal
copy before admitting traffic.

The staged sibling has an `INCOMPLETE` marker while being built.
The tool syncs all affected volumes before creating usable data, before
clearing markers, and after removal. An interrupted command can leave
a subset with markers already removed. Require the entire operation to
succeed, including the complete receipt set for separately staged Stores.
The command never activates a subset or runs a background coordinator.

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
  Treat any data tail as a stop condition. Restarting 1.7 can itself
  repeat an addition that has already reached the database. A retained boundary
  entry is checked inline or read directly from its segment. The segment
  reader limits one record to 64 MiB. Resolve read or metadata errors on a
  trusted copy. Never change an index or discard log files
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
