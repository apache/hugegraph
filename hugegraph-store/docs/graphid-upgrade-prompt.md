# HStore 1.7.0 to 1.8 operator prompt

Paste the text below into a fresh agent with the unpacked Store distribution.
Provide the site facts or point to the existing maintenance record.

---

Help me upgrade HugeGraph on the original cluster. Read the packaged
`docs/graphid-offline-upgrade.md` before running anything. Work only on the
named deployment and within my authorization. Keep a short record of the
commands, durations, evidence, original paths and outstanding checks per site.

Use the supplied facts. Ask together for any essential facts still missing
before downtime. Do not infer ownership from keys, current registrations or PD.

- Site, maintenance scope and stop point (default to verified staging only)
- Actual backend, versions, effective configuration and distribution paths
- PD, Store and Server inventory, Store IDs, Raft addresses, data paths,
  partition ranges, replica counts, access and whether volumes can meet
- Exact historical owner of every affected row and independent evidence of
  that history, including system graphs and any prior ID allocation
- Write fence, clean shutdown and snapshot evidence, matched cold backup,
  free space and pre-upgrade application baseline

For standalone `backend=rocksdb` skip this HStore procedure. For HStore with
uncertain history, shared ownership or an earlier 1.8 write, keep all original
data and stop. A logical copy also requires a trusted complete source.
Before downtime verify that the target Store package includes both
`bin/upgrade-graph-id.sh` and the guard's `bin/hugegraph-store-check.sh`.
Stop if either is missing. Get authorization before stopping any service.
Freeze writes and record the baseline. Complete snapshots on all healthy
1.7 voters before shutdown. Confirm every Store JVM has exited before
copying the cold data. Never boot a stopped copy just to refresh a
snapshot. A logged addition may already be in the database.

For an eligible cold site with all Store parents mounted together use
`--check`, then `--stage` on the same complete list. For separate hosts
collect each `--report`, create one `--plan`, distribute its exact bytes,
run `--stage-local` per Store and `--verify` all receipts together.
Before staging compare the printed partition ranges and voting Store IDs
and addresses with the PD inventory. Compare business data across voters.
Whole-database digests include local metadata and can differ.
If a populated replica lacks a local registration, follow the guide's PD
comparison rules. Never fill in metadata yourself. Stop that site on
any failed command, mismatch, unknown owner or missing voter.

Run the matching stock Store preflight on every staged root. Report paths,
run ID where applicable, all verification results and remaining cutover steps.
Stop unless cutover was explicitly authorized. For an authorized switch keep
the cluster fenced, preserve the old roots, check the entire installed set,
and verify every Server against the baseline before traffic. Exercise a
first write, fresh snapshots and cold restart on an authorized rehearsal
copy. If verification fails, stop and preserve both sets.
