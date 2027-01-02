# Helm operations

Start with [installation and common settings](../README.md).
[values.yaml](../values.yaml) documents every available parameter; this page
covers settings that need coordination or diagnosis.

Commands below use the local chart from the repository root. For a published
Chart, replace `./helm/hugegraph` with
`oci://ghcr.io/hugegraph/hugegraph-helm --version <published-version>`.
Keep the installed version for configuration-only changes; choose and review a
new version for upgrades. See [version selection](distribution.md#choose-a-version-and-registry).

## Credentials

The base installation generates/reuses three kept Secrets:

| Default Secret | Data key | Readers |
|---|---|---|
| `<release>-admin` | `password` | Server, Helm test; enabled engines' deployment access |
| `<release>-auth-token` | `token_secret` | All Server replicas |
| `<release>-pd-auth` | `secret-key` | PD, Server storage wait, Hubble; enabled Vermeer |

`existingSecret` takes priority over an inline value, which takes priority over
auto-generation. Existing Secrets are not managed by the chart. Override their
key names through the corresponding `key` fields.

The admin password must be printable ASCII without spaces, colons or
backslashes. The PD REST secret must be printable ASCII without surrounding
whitespace or backslashes. JWT signing keys must be at least 32 bytes on a
single line: while `server.localCache` manages the caches, the wrapper refuses
a newline or carriage return in any environment variable value, including a
Secret's. These constraints match the current image's
authentication/property encoding.

Optional SeaTunnel and Vermeer are disabled in every HugeGraph preset. When
enabled, they add independent entry credentials: SeaTunnel's native HTTP Basic
account and Vermeer's separate native administrator password. New human
passwords are 6 random alphanumeric characters in `easy`, 16 in `strict`; upgrades and mode changes retain existing Secrets. Internal Vermeer
service authentication is automatic and separate from these passwords. These
credentials do not replace Server or PD credentials. Their Secret reuse, external-source and rotation procedures are in
the [SeaTunnel guide](seatunnel.md#seatunnel-entry-authentication) and
[Vermeer guide](vermeer.md#deployment-credentials-and-gitops). Account password
changes must also refresh dependent engines' deployment credentials.

The admin Secret supplies the **initial** password when the account is created.
To rotate an existing account, first call the Server API with the old credential:

```bash
curl --user 'admin:<old-password>' \
  -X PUT -H 'Content-Type: application/json' \
  -d '{"user_password":"<new-password>"}' \
  "http://<server-address>/graphspaces/DEFAULT/auth/users/admin"
```

Do not replace password placeholders with real credentials in recorded shell
commands: they can enter history or briefly appear in process arguments.
For interactive calls, `curl --user admin` (or `--user hg` for PD) prompts for
the password. Variable-based examples avoid literal passwords in shell history.

<details>
<summary>Optional credential files for shared terminals or repeated requests</summary>

Create a curl config and password-update JSON with an editor or secret manager,
using owner-only permissions (`600`). The config contains
`user = "admin:<old-password>"`; the JSON contains the `user_password` body above.
Then use `--config /path/to/server.curl` and
`--data-binary @/path/to/password-update.json` instead of inline credentials.
For PD commands, use a separate config containing `user = "hg:<pd-rest-password>"`
and replace `--user "hg:${PD_SECRET}"` with `--config /path/to/pd.curl`.
Do not log or commit these files; remove them when no longer needed.

</details>

Update the Secret and its source values to the same new password. The other
Server replicas follow the change within seconds. Images of 1.7.0 and before, and
older builds of `latest`, don't: restart all their replicas to clear cached
credentials:

```bash
kubectl -n hugegraph rollout restart deployment/hugegraph-server
```

Use your secret manager rather than storing real passwords in public files.
GitOps needs fixed encrypted values or external Secrets, because offline
renderers cannot reuse a live generated Secret through `lookup`.
[Both complete examples](../examples/README.md#gitops-credentials) include all
three credential sources. Changing PD credentials rolls PD, Server and Hubble;
verify Gremlin and UI login after that coordinated rollout.

### PD REST authentication

PD REST uses HTTP Basic auth with a service username: `hg`, `store`, `hubble`
or `vermeer`. Server's `admin` account is not a PD REST account and receives 401.
All four service names use the shared PD REST password, not the admin password.
For the default release/Secret, query a reachable PD REST address (port 8620):

```bash
PD_SECRET=$(kubectl -n hugegraph get secret hugegraph-pd-auth \
  -o jsonpath='{.data.secret-key}' | base64 --decode)
curl --user "hg:${PD_SECRET}" "http://<pd-rest-address>:8620/v1/stores"
```

With `pd.auth.existingSecret` or a custom `pd.auth.key`, read the actual Secret
and key instead. See the [PD REST API reference](../../../hugegraph-pd/docs/api-reference.md#rest-api)
for probe exceptions and API details. Management tasks below must target the PD leader.

## Storage and upgrades

Inspect saved values before upgrading. `--reuse-values` preserves old effective
settings, including disabled Hubble, ClusterIP and explicit helper images.
Adopt new defaults only with reviewed values and `--reset-values`.

PD, Store and Server images built from this version run as UID/GID `10001`. PD
and Store need `podSecurityContext.fsGroup: 10001` to write PVCs created by older
root images; the chart applies it unless `fsGroup` is set, including under
`--reuse-values` (see [Upgrade and verify](../README.md#upgrade-and-verify)). With
`fsGroupChangePolicy: OnRootMismatch` the kubelet fixes ownership only when the
volume root does not match, so switch to the `10001` images in the same rollout
that first applies `fsGroup`. If the release ran a root image after `fsGroup`
was already set, files that image created can stay unwritable: roll out the
first `10001` image with `fsGroupChangePolicy: Always` (update or clear a reused
`image.digest`, which wins over `image.tag`), then set it back to
`OnRootMismatch` explicitly, because `--reuse-values` keeps it (see
[Upgrade and verify](../README.md#upgrade-and-verify)), or change the owner once
with `chown -R 10001:10001`. Volumes
whose CSI driver ignores `fsGroup` (for example many NFS drivers) and
`hostPath` volumes need that `chown` too.
Restricted Pod Security also needs `securityContext.runAsNonRoot: true`, which
is safe only with images from this version.

PD/Store PVC size and StorageClass live in StatefulSet claim templates and are
not routine mutable settings. For capacity growth, the StorageClass must support
expansion: resize each PVC, wait for completion, then coordinate an orphaned
StatefulSet recreation with matching claim-template values. Preserve Pod/claim
names and persisted data; do not recreate claims as a resize workaround.

PD/Store storage-mode changes are rejected after initialization. Hubble uses
an embedded H2 database with connection metadata and saved graph credentials;
a PVC and `Recreate` deployment strategy preserve it across Pod replacement.
Disabling Hubble or uninstalling does not delete kept claims/Secrets automatically.
Changing Hubble storage requires a separate reviewed metadata migration.

An older Hubble Deployment may have no `data` volume: its H2 records live in
its container filesystem. The new persistent default is a storage change too,
so a live Helm upgrade rejects it rather than silently creating an empty database.
Keep `hubble.persistence.enabled=false` with `--reuse-values` or an explicit
GitOps value to preserve the previous storage mode. Move any records you need
to retain through a reviewed metadata migration before enabling persistence;
retaining the temporary mode does not make those records survive Pod replacement.
Export or back up required metadata before any rollout of that old Pod, including
an upgrade that retains `hubble.persistence.enabled=false`.
Offline `helm template` and GitOps rendering cannot inspect the existing Deployment
through `lookup`, so this live guard cannot enforce the migration requirement there.
Export and explicitly pin the existing storage flags before a GitOps sync; a
successful offline render does not establish a safe migration.

Local PVs bind to nodes and cannot move their files automatically on node loss.
The seven-volume base example does not allocate optional Vermeer data volumes.
Vermeer uses separate Master/Worker claims even when both containers share one
standalone Pod; see [storage and recovery](vermeer.md#storage-and-recovery).
Its persisted metadata does not provide transparent task or in-memory result
recovery. SeaTunnel's checkpoint directory is temporary and adds no PVCs.
See [all seven local PVs](../examples/README.md#storage) for directory, capacity,
claim binding and scheduling requirements. `Retain` preserves files on claim
deletion; reclamation/recovery needs explicit inspection.

### Hubble Text2GQL credentials

The chart stores the Text2GQL encryption master key at
`/hubble-data/text2gql-master.key`, on the same volume as H2. With Hubble
persistence enabled, both the saved API key and its encryption key survive Pod
replacement. Back up and restore them together. With
`hubble.persistence.enabled=false` (or inherited `persistence.enabled=false`),
the `emptyDir` volume loses both H2 data and the master key on Pod replacement.

When upgrading a release that used the old container-local default
`/hubble/data/text2gql-master.key`, **re-enter and save the Text2GQL model API key
once after upgrading**, unless the old master key was separately preserved at
the new path. The chart does not migrate that file automatically. H2 can still
show a saved API key even though generation returns HTTP 503;
saving other settings without re-entering the API key does not repair it.
Hubble creates a missing master key on the next API-key save, not at startup or
when decrypting an existing value.

For non-root deployments, keep the same Hubble UID and ownership of the key
file across replacements. `fsGroup` can add group permissions on volume mount;
the startup wrapper attempts to restore an existing regular key file to `0600`,
as Hubble requires owner-only permissions. If it cannot change the mode, it logs
a warning and continues starting Hubble. Text2GQL still rejects an insecure or
unreadable key with HTTP 503; this optional feature must not block the rest of
the UI. `fsGroup` changes the group, not the file's owning UID. Before intentionally
changing Hubble's UID, arrange for the existing key to be owned by the new UID
with mode `0600`, preserving its contents. The Vermeer integration honors an
explicit Hubble container or Pod `runAsUser`, otherwise using UID `0`; set the UID
explicitly for custom non-root Hubble images.

If `HUBBLE_TEXT2GQL_MASTER_KEY` is supplied from a Secret through
`hubble.extraEnv`, Hubble uses that value instead of the file; preserve the same
Secret value to decrypt existing credentials.

## Startup and probes

Store's init container waits for a majority of PD peers on `store.waitPath`
(default `/v1/ready`) for up to `store.waitTimeoutSeconds` (default 900).
PD readiness requires a Raft leader. Images with the fatal-health fix return
`503` from `/v1/health` for terminal Raft errors or shutdown, while elections
and temporary quorum loss remain healthy. Older images only check the listener.
Store readiness uses `/v1/ready` after application startup, PD registration
and local restore. Each assigned group needs an active Raft node with a known
leader. This does not establish replica catch-up. Keep the manual rollout barrier.
Server `/readiness` returns only 200 or 503. With PD enabled it checks loaded
graphs, PD cluster state and a read-only gRPC call to at least one active Store.
It does not verify every graph binding. Startup and liveness remain on
`/v1/health` (Store) and `/versions` (Server). For older images override
`store.readinessPath=/v1/health` and `server.readinessPath=/versions`.

Upgrade PD first so leader discovery can skip the per-peer Raft queries.
The three JVMs default to a three-second positive OpenJDK DNS cache. The
Server startup script also changes the bundled 30-second security property
to three seconds because it overrides the JDK fallback. Supplying
`JDK_JAVA_OPTIONS` through a component's `extraEnv` opts out of both defaults
for that component. Negative DNS caching and CoreDNS settings are unchanged.

The Server reuses probe connections and caches the result for one second.
A failed Store restore is retried after a successful heartbeat. Readiness
requests themselves never initiate a restore.

Server waits for storage for `server.storageWaitTimeoutSeconds` (default 300),
passed as `WAIT_STORAGE_TIMEOUT_S`. An unspecified startup threshold is derived
from that wait plus a 150-second startup allowance. Explicit thresholds are
preserved and must leave at least 120 seconds beyond the storage wait.
The probe budget is `initialDelaySeconds + (failureThreshold - 1) * periodSeconds`;
without an initial delay, the first probe can run immediately. Contradictory budgets fail rendering with
the relevant parameter names; `HG_SERVER_STARTUP_TIMEOUT_S` is chart-managed.
Legacy reused values retain their earlier probe-budget compatibility behavior.

`store.waitImage` and `server.waitImage` default empty and reuse the Store/Server
images, respectively. Those images already include `/bin/sh` and `curl`.
Explicit helper overrides remain supported for custom images. To clear an older
override without resetting other release settings:

```bash
helm upgrade hugegraph ./helm/hugegraph -n hugegraph --reuse-values \
  --set-string store.waitImage= --set-string server.waitImage=
```

## Topology and scheduling

The startup wrapper sets `usePD=true` and the chart PD peers so all Servers
share graph metadata. Distributed Servers keep `initStoreEnabled=false` and do
not concurrently run `init-store`. Each Server registers its Pod address with
PD unless `server.advertiseUrl` specifies one shared discovery address.
The chart trims surrounding whitespace from `server.advertiseUrl`; the result
must be a single-line ASCII URL without whitespace, control characters or
backslashes.

### Server local caches with several replicas

Each Server keeps its own vertex and edge cache. A commit updates only the
cache of the Server that handled it, and other Servers drop their entries only
when cache RPC is configured between them. This chart does not configure cache
RPC, so with several Server Pods a read can return a value another Server
replaced until that entry is evicted (600 s by default), and an update that
reads the cached element first can write the old value back.

`server.localCache` controls the local caches:

- `auto` (default): the wrapper adds missing `vertex.cache_capacity=0` and
  `edge.cache_capacity=0` to the REST and local graph properties when the
  release can run more than one Server Pod (HPA `maxReplicas > 1`, or
  `replicas > 1` without HPA). Otherwise it keeps the image settings.
- `disabled`: adds missing zero capacities even for one Pod.
- `enabled`: adds missing image-default capacities. Use this only with a single Server,
  or when cache RPC has been configured outside this chart. With several
  Servers and no cache RPC it reintroduces the stale reads described above.

With zero capacities, element lookups require additional Store reads, so
repeated reads and traversals can be slower than a warm local cache.
Concurrent read-modify-write operations can still lose updates. A one-replica
release without HPA growth can keep its caches with `server.localCache: auto`.

The wrapper adds the missing capacities to `rest-server.properties` and to
every `*.properties` file in the directory `graphs` names in
`rest-server.properties` (`conf/graphs` by default). A Server attaches the
`rest-server.properties` values to PD-managed graphs that do not define their
own; with authentication enabled (the chart default) the auth graph is opened
from that directory on every start, `init-store` scans the directory, and the
Gremlin Server and `GraphManager` open every graph file in it (a reload with
`graph.load_from_local_config=true` does too), so every file needs the zero.
A PD graph that already stores a
capacity keeps it. A graph with an alias is never attached local values: if it
stores no capacity, it keeps the image defaults (caches on). When several
Server Pods serve it, configure cache RPC or create that graph with
`vertex.cache_capacity=0` and `edge.cache_capacity=0` in its configs; the
Server's graph create API accepts them, and it has no endpoint that changes an
existing graph's stored cache capacities, so changing them means recreating
the graph.
Any explicit capacity in PD or a local file is an override; set it to `0` too
when several Server Pods serve that graph.

For the capacities, the wrapper writes only the keys a file does not define
and rewrites nothing the file already holds, so comments and non-ASCII values
are preserved. The capacities are written in front of a file's own bytes. The
wrapper needs a JDK in the Server image, because it parses each file with the
Server's own configuration library to decide what is missing.

The Server image rewrites several keys in these files after the wrapper runs,
and what those edits can reach is decided by the file's physical shape. The
image replaces the first physical line of a key and deletes the rest, and
Commons Configuration joins a line into the next one where the line ends in an
odd number of backslashes once every character up to `U+0020` has been trimmed
from its end. A comment or blank line is skipped outright and never continues,
so one ending in a backslash is fine. The image encodes a space as a backslash
and a space, so a value ending in a space, or in a space followed only by
trimmed control characters, would create such a continuation. The wrapper
refuses `HG_SERVER_USE_PD`, `HG_SERVER_REST_URL`,
`HG_SERVER_TASK_GREMLIN_TIMEOUT`, `HG_SERVER_MIN_FREE_MEMORY`,
`HG_SERVER_CLUSTER`, `HG_SERVER_BACKEND` and the legacy `BACKEND` alias when
their value contains a space. The chart reserves the legacy `BACKEND` and
`PD_PEERS` names, and the wrapper applies the same guards to them as to their
`HG_SERVER_*` aliases. The chart rejects a trimmed `server.advertiseUrl` that
is not a single-line ASCII URL without whitespace, control characters or
backslashes, and the wrapper refuses a newline or carriage return in the raw
`HG_SERVER_PD_PEERS`, `PD_PEERS` or `HG_SERVER_URLS_TO_PD` environment
variable if one still reaches it. While `server.localCache` manages the caches
or authentication is enabled, the wrapper refuses a newline or carriage return
in any environment variable value (including values from Secrets), and the
chart refuses `server.extraEnv` values and `server.javaOpts` containing one,
because `wait-storage.sh` reads the environment line by line and would map the
extra lines into the graph file. The chart and wrapper also refuse
`hugegraph.*` names whose suffix could match
`vertex.cache_capacity` or `edge.cache_capacity` as `wait-storage.sh`'s
unescaped ERE (dots are wildcards and spaces around `=` are allowed) while
`server.localCache` is disabled (`auto` with several Pods, or `disabled`).
While it is enabled they allow only the literal
`hugegraph.vertex.cache_capacity` and `hugegraph.edge.cache_capacity` names:
any other suffix that matches a capacity line as an ERE would rewrite an
unrelated property and leave the capacity unchanged. `wait-storage.sh` then
applies such an explicit capacity after the helper adds the missing image
defaults, but only to `conf/graphs/hugegraph.properties`;
`rest-server.properties`, whose values PD-managed graphs inherit, keeps the
defaults. The chart and wrapper refuse `hugegraph.include` or
`hugegraph.includeoptional` in any letter case while either the caches are
managed or authentication is enabled, because Commons Configuration resolves
them as include directives when the Server loads the file. The wrapper
refuses whitespace, control characters, backslashes, `#`, `&` or glob
characters in the values of those `hugegraph.*` variables, because
`wait-storage.sh` applies those to the graph file, and it applies the same
value guard to `HG_SERVER_BACKEND`, `HG_SERVER_PD_PEERS` and the legacy
`BACKEND` and `PD_PEERS` aliases,
which it maps as `hugegraph.backend` and `hugegraph.pd.peers`. While
authentication is enabled, the chart and wrapper also refuse a
`hugegraph.*` name whose suffix matches `gremlin.graph` or
`auth.token_secret` as that ERE, because `wait-storage.sh` runs after
`enable-auth.sh` and would rewrite those keys in the graph configuration.
With those refused, a file that ends in a newline and has no NUL byte, no
carriage return, no continuing line, no repeated key and no escaped spelling
of a key the image maps or of a capacity has one property
per line, which the image's own edits cannot reshape, and only such a file is
updated. A file that includes another one is refused too: an include is
resolved when the Server loads the file, and its path can interpolate a key
the image rewrites or a system property the Server sets. A capacity line must
be written as
`vertex.cache_capacity=0` or `edge.cache_capacity=0` (spaces before `=` are
allowed), because `wait-storage.sh` matches the key only before `=`. While
authentication is enabled and the image has not written `conf-bak` yet,
`enable-auth.sh` appends `auth.authenticator` and `auth.graph_store` to
`rest-server.properties` and rewrites `gremlin.graph` in
`conf/graphs/hugegraph.properties` (only that file, whatever `graphs` names).
The helper therefore refuses a `rest-server.properties` that already defines
either appended key or an `auth.token_secret` whose text the script would
rewrite; requires the auth graph, `<graphs>/hugegraph.properties`, to exist;
and requires the auth graph and every other graph file in that directory to
resolve `gremlin.graph` to `org.apache.hugegraph.auth.HugeFactoryAuthProxy`
after `enable-auth.sh` runs. The file the script rewrites (`conf/graphs` is
the default `graphs` directory) must be written as
`gremlin.graph=org.apache.hugegraph.HugeFactory`, which the script replaces,
or already name the auth proxy. If that path is a symlink, `sed -i` replaces
the symlink entry with a new regular file holding the rewritten target text;
a target that is itself a loaded `*.properties` file in the `graphs`
directory must therefore already name the auth proxy, and every other loaded
graph file must already name it. The helper also refuses a non-ASCII line
that matches the rewrite under either byte or UTF-8 matching, because GNU
sed and the helper's byte view can disagree on `.`.
A `conf-bak` that exists but is not a directory, or a working directory the
script cannot create it in, is refused as well.

A file refused for a missing final newline, a NUL byte, a carriage return, a
continuing line, a repeated key, an escaped image or capacity key, a capacity
line without `=` or an include must be fixed accordingly: one line per
property, one definition per key, literal keys, with includes inlined.
An explicitly empty capacity must be set to a number (0 disables the cache) or
removed.
Setting `vertex.cache_capacity` and `edge.cache_capacity` explicitly does not
bypass those checks, and the configuration files the Server image ships already
satisfy them. Explicit capacities avoid only the
write-time refusals for a file the wrapper cannot update safely: one that is
not writable or that resolves outside the working directory. A missing
`graphs` directory, or one that resolves outside the working directory, is
refused regardless of explicit capacities. A file the wrapper cannot read must
be made readable, and a non-regular `*.properties` entry must be removed or
replaced with a regular file. A Server JVM option that moves `user.dir`, or an
argument file that could, is refused as well, because the Server resolves a
relative `graphs` path against it.

The wrapper re-reads every file after writing it and requires each one to
resolve the capacities it added and no other value differently. One that does
not is restored to its original bytes and stops the Pod, rather than starting a
Server whose caches are still on. If that rollback cannot restore a file, the
Pod stops and names it instead of starting on a half-applied set.

`auto` follows Helm values, not the live replica count. Scale with
`helm upgrade`, not `kubectl scale`, so the wrapper changes with the topology.
Quiesce affected traffic during rollout, or use a load-balancer rule that
keeps cached and uncached Pods from serving concurrently. Before growing a
one-replica installation, set `server.localCache: disabled` and finish that
rollout even when the subsequent scale uses Helm. Explicit PD/file overrides
also require an operator-managed transition.

This matters most when the mode changes. The Server Deployment keeps the
Kubernetes default `RollingUpdate`, whose `maxSurge` of 25% starts at least one
extra Pod, so an upgrade from one cached Pod starts a second one before the
first is removed and both can serve at once. To switch to the zero capacities
without that window, route traffic away for the duration of the rollout, or
pause the HPA and run `kubectl scale` to zero Server replicas, upgrade, then
scale back.
`server.replicas` has a schema minimum of one, so Helm cannot do that step.

At first bootstrap, the chart seeds three shard replicas with at least three
Stores, or one otherwise. PD persists those settings. Chart changes after
initialization do not rewrite the partition metadata; use the PD configuration
API and coordinate partition patrol for existing groups.

PD Raft addresses, Store Raft addresses and StatefulSet names are persisted
identities. Do not change those hostnames/ports as an ordinary upgrade.
PD membership changes and Store shrink require explicit member/shard operations;
the chart rejects unsupported changes against initialized live StatefulSets.
Fresh installs do not perform the upgrade-only StatefulSet query.

For Store shrink, first confirm the remaining Stores can hold the configured
shard replica count and data. Retire the leaving Store IDs through PD and run
partition patrol on the PD leader. Wait until no shard group references a retired ID and
all remaining groups have their full membership and one leader. Only then
scale the live StatefulSet and upgrade with the matching `store.replicas`;
PVC removal is a separate step after retirement. Keep the installed PD count
unless its persisted voting configuration is reconfigured outside Helm; a
fresh release with data migration is the alternative. The
[PD management API](../../../hugegraph-pd/docs/api-reference.md) documents the
Store state and task endpoints.

Default preferred anti-affinity permits fewer nodes than replicas. The cluster
preset requires separate nodes for PD/Store; explicit affinity overrides presets.
Local PV node affinity must agree with scheduling rules. PDBs protect voluntary
eviction, not controller-driven updates. PD needs a majority available; Store
needs enough shard copies to remain available.

Server replicas can be changed routinely; CPU-utilization HPA requires positive
CPU requests. Store growth still needs volume and shard planning. Use chart
updates for Store scale changes so Hubble's endpoint list is updated too.

## Stable bootstrap topology

Every installation records its initial PD peer count, Store allowlist count and
startup Store threshold in an immutable, retained `<fullname>-bootstrap`
ConfigMap. The Helm caller needs namespace ConfigMap-read and PVC-list permissions.
There is no enable/disable switch. Bootstrap history is an
initialization snapshot, not the current Raft voting configuration or a list of
all admitted Stores. Changing replicas does not perform database member changes,
approve Pending Stores or prove that a Store can be deleted.

Use PD images with separate bootstrap admission and runtime voting-quorum checks.
Pin a compatible version or digest: this chart cannot infer that capability from
an image tag. See the [PD configuration guide](../../../hugegraph-pd/docs/configuration.md).

### New installations and replica policy

On a new installation, empty `bootstrap.pdReplicas`, `bootstrap.storeReplicas`
and `bootstrap.initialStoreCount` use the requested PD count, Store count and
Store count. A fresh five-PD installation starts with five initial voters;
set `pd.pdb.minAvailable=3` when `pd.replicas=5`. The default PDB value `2`
does not preserve a five-PD majority and is rejected.

Configure voting replica policy independently with
`pd.partition.defaultShardCount`. With no explicit value, initial Store counts
below three seed RF=1; counts of three or more seed RF=3. Growing an initialized
RF=1 cluster from one Store to three preserves RF=1, including existing shard
groups. Store capacity changes do not migrate data or change the persisted RF.
An RF change requires a separate database replica-migration operation.

The record supplies initial peer/allowlist inputs, client PD seeds, Store startup
waiting and the implicit first-bootstrap RF. PDB validation uses the current
desired PD majority. Crossing the one-PD boundary can change the inherited
liveness path; pin a compatible `pd.livenessPath` before a controlled operation
when existing Pod templates must remain unchanged.

### Adopting same-topology test data

Only an unchanged test-cluster topology can be adopted without a record: PD and
Store counts, persisted RF, StatefulSet/DNS names, ports, PVC bindings and Raft
identities must match. Automatic migration of older or already changed
topologies is unsupported. Do not infer original membership from current
replicas or remove a conflicting record to make an upgrade pass.

1. Stop concurrent Helm/GitOps topology changes and back up the data that must be
   preserved. Pin component images, names, addresses, storage and replica policy.
2. Run the read-only `helm/check_bootstrap_adoption.py` preflight manually against
   the live PD and every Store REST endpoint. It checks observed membership,
   voting RF, Store state and Kubernetes storage identities. Provide explicit
   expected counts and RF; keep its output for the post-upgrade comparison.
3. Upgrade with the same topology and verified `pd.partition.defaultShardCount`.
   The chart checks live initialization parameters and resource conflicts before
   creating a record. Missing or mismatched inputs are rejected. Use
   `--reset-values -f reviewed-values.yaml` if old saved values contain the removed
   `bootstrap.enabled` key; do not carry that key through `--reuse-values`.
4. Re-run the preflight with `--before` and the saved report. Compare PD/Store/
   Server Pod templates, PVC/Store identities and actual Raft members, then read
   existing graph data and write/read new data. A render or Pod Ready result is
   not data-upgrade acceptance.

For example, after exposing the authenticated PD and Store REST endpoints with
reviewed port-forwards, run:

```bash
python3 helm/check_bootstrap_adoption.py \
  --namespace hugegraph --release hugegraph --fullname hugegraph \
  --pd-count 3 --store-count 3 --replica-count 3 \
  --pd-url http://127.0.0.1:8620 \
  --store-url http://127.0.0.1:8520 --store-url http://127.0.0.1:8521 \
  --store-url http://127.0.0.1:8522 > before-adoption.json
```

Create one port-forward per Store Pod, in ordinal order; verify each forwarding
target. A load-balanced Service URL cannot establish which Store was checked,
and Store REST does not directly expose its local persisted Store ID.

Supply HTTP credentials through `HG_ADOPTION_HTTP_USER` and
`HG_ADOPTION_HTTP_PASSWORD`, not command arguments. The script needs read access
to its Kubernetes resources; `--help` lists its requirements. It does not create
port-forwards, modify members or repair mismatches. The preflight is an operator
step, not an automatic Helm gate, and must be combined with the graph read/write
checks above. Helm cannot itself prove the live database's committed membership.

### Controlled node changes and recovery limits

Prepare and verify PD membership through the database before scaling PD
resources. For Store growth, prepare storage and explicitly admit the new
Pending identity after capacity checks. For Store shrink, set Exiting, wait for
migration and full recovery, verify actual members exclude the source and its
local engines are empty, then reduce resources and reconcile Helm. Preserve PVCs
until the retirement and data checks are complete. Use the detailed sequence in
[Topology and scheduling](#topology-and-scheduling).

Retained bootstrap history must remain unchanged during these operations. An
online render rejects conflicting pins; an install that finds retained history
or an initialized cluster is rejected. Uninstall can retain the record and PVCs.
Reinstalling against those volumes is a recovery operation requiring review of
original initialization inputs, actual membership and volume identities; this
chart does not provide an automatic restore mode. Rollbacks must preserve the
record and use a chart version that understands it.

Offline upgrades cannot discover retained history. Use `--is-upgrade` and pin all
three counts from the record. Offline rendering cannot establish that old PVCs
are safe to reuse. Unattended GitOps topology reconciliation is unsupported;
suspend competing reconciliation during manual resource steps.

Client discovery and Store startup still use historical PD seeds. An initial
one-PD cluster expanded to three still waits for PD0; if PD0 fails, PD1/PD2 may
retain current voting quorum while a new Store cannot start. Likewise, an
initial five-PD cluster shrunk to three still waits for three of the five seeds;
one additional failure can block new Stores. Shrinking below the recorded seed
majority is unsupported. Before any Store restart or addition, verify that the
recorded seed majority is reachable as well as checking actual PD quorum.
Dynamic discovery and RF migration are separate work; this chart does not claim
automatic scaling or failure recovery.

## Verifying PD address changes

In a disposable cluster with three replicas of each component, warm the clients
by writing through each Server and reading from the others. Replace PDs 0, 1
and 2 in order. Record the old and new Pod UID, IP, DNS answers, leader and
readiness timestamps for each step. A replacement retaining its IP does not
exercise address changes. Wait for quorum and readiness before the next step,
without adding a DNS cooldown. Include a leader replacement.

Keep a cross-Server workload running throughout. Use a unique key per write,
a 30-second HTTP deadline and no automatic write retries. After each replacement,
check the write on all three Servers and record the longest interruption, failed
writes and time from PD readiness to the first successful read and write.
Correlate stale-IP attempts on 8610 and 8686 with the DNS answers. Stop on
timeouts, missing data or repeated connections to a retired IP after DNS converges.
Retain the namespace and timestamped logs for diagnosis.

## Rolling Store updates and recovery

Use `store.updateStrategy.type=OnDelete` for a controlled rollout. Replace one
Store Pod at a time. Before replacing another, confirm the previous Pod is
Ready, its Store heartbeat is fresh, and every shard group reports full
membership and exactly one leader from the PD leader's view.
PD `Up` status alone does not prove shard recovery; stop on missing members or
leaders. The [website operations guide](https://hugegraph.apache.org/docs/quickstart/hugegraph/hugegraph-helm-operations/)
explains the rollout and recovery constraints.
A single Store replacement can still cause request errors or timeouts while Raft
leadership and client routes converge. Observe application errors as well as
shard recovery before continuing; do not blindly retry writes.

### PD patrol and leader balance

Partition patrol repairs shard membership; it does not balance shard leaders.
After a Store replacement, leader counts can remain uneven because leader
balancing is not scheduled automatically. Use the existing manual task when
all Stores have fresh heartbeats and every group has full, healthy membership.

Find the PD leader through authenticated `/v1/members` (`data.pdLeader.restUrl`).
Forward that Pod in a separate terminal, not a randomly selected Service peer:

```bash
kubectl -n hugegraph port-forward pod/<pd-leader-pod> 8620:8620
```

In the terminal holding `PD_SECRET` from the credentials section, check that
`/v1/ready` reports `isLeader: true`, then inspect the current group and Store state:

```bash
PD_REST=http://127.0.0.1:8620
curl "${PD_REST}/v1/ready"
curl --user "hg:${PD_SECRET}" "${PD_REST}/v1/partitions"
curl --user "hg:${PD_SECRET}" "${PD_REST}/v1/stores"
```

After an intentional member retirement or shard-count change, patrol on that
leader if needed; it is not a leader-balancing command:

```bash
curl --user "hg:${PD_SECRET}" "${PD_REST}/v1/task/patrolPartitions"
```

Wait for membership recovery and split/move tasks to finish before requesting
leader balance separately:

```bash
curl --user "hg:${PD_SECRET}" "${PD_REST}/v1/task/balanceLeaders"
```

A busy task returns body `status: 1001`; inspect the result and wait for current
maintenance to finish rather than looping patrol/balance calls. A follower can
return an empty success, and leader transfers are asynchronous: HTTP 200 or a
returned transfer plan does not prove completion. Recheck `/v1/partitions` and
`/v1/stores` for actual leaders, full membership and fresh heartbeats before
continuing maintenance.

Preserve volumes and recorded member identities during recovery. Deleting a
RocksDB lock file or assigning an empty volume does not recover shard data.
The chart does not provide backup or automatic disk-loss recovery; keep backups
outside the data PVs and validate recovery separately.

## PD metadata namespace

`metadataCluster` is the shared PD metadata prefix for Server and Store. It
defaults to `hg-test`, matching the existing Server default. The chart sets
`HG_SERVER_CLUSTER` and `PD_CLUSTER` together; use this shared field rather than
overriding either environment variable or adding `-Dpd.cluster` to Store options.
It is independent of graph spaces, partition identifiers and Raft membership.

Keep the initialized value when upgrading. A different prefix does not migrate
Schema or graph metadata, and the chart rejects a change from the namespace
recorded on the existing Server Deployment. Standard older installations using
`hg-test` need no adoption step.

For an older custom image or a cluster value supplied through `valueFrom`, first
inspect the running Server configuration and startup log (`Meta cluster bound
to ...`) to establish its actual existing prefix. Only after verifying that
value, record it on the Server Deployment and retain it in the Helm values:

```bash
# Replace current-prefix only with the verified existing Server metadata prefix.
kubectl -n hugegraph annotate deployment hugegraph-server \
  hugegraph.apache.org/metadata-cluster=current-prefix --overwrite
# Set metadataCluster: current-prefix in the reviewed values used for upgrade.
```

This records an existing namespace; it is not a migration command. A conflicting
literal `HG_SERVER_CLUSTER` is still rejected. With Store `updateStrategy=OnDelete`,
apply the existing one-at-a-time Store update procedure before expecting a new
`PD_CLUSTER` environment value to take effect. Retain data volumes throughout
that procedure; restarting a temporary Store is not a data-preserving upgrade.

If Vermeer loading reports a missing vertex/edge label from Store, compare this
prefix on Server and Store before changing Schema or retrying data imports.

## Networking and Hubble

Easy mode leaves full base-service NetworkPolicy isolation off; strict enables
it. Explicit base-service settings win. SeaTunnel/Vermeer HTTP inherits NodePort
in easy mode and ClusterIP in strict mode; explicit types are preserved and
authentication stays enabled. Only NodePort HTTP admits outside callers; native
RPC/Worker HTTP and member/CLI port 5801 remain internal, including with
`networkPolicy.enabled=false`. Their extra ingress rules require
explicit internal Pod/namespace selectors; IP blocks and allow-all forms are
rejected. Strict additionally restricts engine egress. Actual isolation needs
a NetworkPolicy-capable CNI.

For PD, Store, Server and Hubble, full isolation allows component traffic and DNS.
See the [internal monitoring example](../examples/README.md#internal-pd-and-store-monitoring)
for a shared monitoring peer on PD and Store. Admit actual outside clients/controllers with their
`extraIngress`, and external destinations with `extraEgress`. Selecting strict
mode and overriding a base Service to NodePort/LoadBalancer, setting `externalIPs`
or enabling Ingress does not admit callers automatically. NOTES identifies
exposed base components with no outside ingress rule. Empty outside rule lists
can block clients; `{}` is an allow-all form for base-service rules only.
Consider NodePort source NAT when selecting source ranges. For Hubble discovery
via an external `server.advertiseUrl`, also configure Hubble's `extraEgress`.
Native entry and login steps are in the [SeaTunnel](seatunnel.md) and
[Vermeer](vermeer.md#optional-native-administration) guides; Hubble service tokens stay automatic.

Client Services accept native Kubernetes traffic and load-balancer fields under
`pd.service`, `server.service` and `hubble.service`. LoadBalancer-specific fields
need that Service type and a compatible controller. Hostless HTTP Ingress is
supported; install an Ingress controller separately. TLS is optional.

In-chart Hubble is wired to internal PD/Server endpoints. `hubble.mode=direct`
uses only the Server Service and has no PD operations view. External Hubble
needs reachable Server addresses; PD discovery additionally needs reachable PD
gRPC and a suitable `server.advertiseUrl`. That override affects every discovery
client, including in-cluster Hubble. Current Hubble login requires Server auth;
use `hubble.enabled=false` for an unauthenticated API-only deployment.

API response compression follows `Accept-Encoding`. Clients that support gzip
can request it explicitly or use `curl --compressed`; requests with `identity`
or without a compression header receive plain responses. Quality factors `q=0.`
and `q=1.` are equivalent to `q=0` and `q=1`. Explicit gzip exclusion overrides
`*`; a higher `identity` quality selects a plain response.
Older images can still force gzip; use a Server image built from current source.
Updating chart values alone does not change an existing image's behavior.

## Gremlin job timeouts

In policy mode, `task.gremlin_timeout` controls asynchronous jobs in seconds
(default 300, range 1–86400). Select the setting by the source of the graph
configuration, even on HStore. This example sets the file-backed default
graph to 600 seconds and the Server fallback for PD-managed graphs to 900.

```yaml
server:
  extraEnv:
    - name: hugegraph.task.gremlin_timeout
      value: "600"
    - name: HG_SERVER_TASK_GREMLIN_TIMEOUT
      value: "900"
```

- `hugegraph.task.gremlin_timeout` updates only `conf/graphs/hugegraph.properties`
  during storage initialization. If the image's initialization marker already
  exists, that step is skipped. Update the active graph file in that case and
  for any other file-backed graph.
- `HG_SERVER_TASK_GREMLIN_TIMEOUT` sets `task.gremlin_timeout` in
  `conf/rest-server.properties` on startup. Only PD-managed graphs missing
  the key inherit this fallback. An explicit PD value, even 300, wins. Without
  either setting a PD-managed graph uses 300. The fallback leaves PD metadata
  unchanged. The graph update API cannot edit an explicit timeout in place.

Keep existing entries when setting `server.extraEnv` because Helm replaces
the list. Use a Server image that supports these settings and roll out the
same configuration to every Server replica. See the
[script policy guide](../../../docs/security/groovy-script-policies.md#check-timeouts)
for synchronous limits and job deadline semantics.

## Business query assertions

The default `helm test` checks the `server.testGraphAlias` binding (`DEFAULT-hugegraph` by default)
and requires `CREATED` indexes
associated with the vertex/edge labels visible on each Pod. It reads those
indexes by ID, using the same local cache path as queries; it does not refresh
the full index cache. This does not detect missing/stale label associations,
orphaned indexes or incorrect index data, and does not prove range-query results.
Run it after index creation/rebuild jobs finish, with no schema changes during
the test. Like indexed queries, the check rejects every other status, including
`CREATING`, `REBUILDING` and `INVALID`. On HStore, the Pod that runs the job
publishes each status change, and the other Pods drop their cached schema and read
it again, so they see `CREATED` shortly after the job succeeds. A Pod whose PD
watch is down sees it when the watch is back. This check does not prove that, and
it does not cover the limits listed under
[Schema caches across HStore Servers](../../../docs/server-runtime.md#schema-caches-across-hstore-servers).
An index created before this behavior on a cluster with several Server Pods may
miss entries; rebuild it after the upgrade.

Upgrade every Server Pod before running this chart's hook. The hook calls
`graph.schema().checkAttachedIndexesReady()` on each Pod. Both the default
check and `server.testGremlin` bind `graph` to the selected alias and `g` to
its traversal source (`__g_<alias>`). Use `g.V()` in existing assertions in
place of `graph.traversal().V()` when migrating to policy mode.

For a graph with existing test data, provide a read-only Gremlin script that
asserts the expected result. For example, with 40 existing `person` vertices
(ages 0–39), save this as `assertions.groovy`, adapting names/results to your data:

```groovy
def n = g.V().hasLabel('person').has('age', gte(20)).count().next()
assert n == 20L
true
```

```bash
helm upgrade hugegraph ./helm/hugegraph -n hugegraph --reuse-values \
  --set-file server.testGremlin=assertions.groovy
helm test hugegraph -n hugegraph --logs --timeout 5m
```

In each attempt, the hook checks binding/index state on every Ready Server Pod,
then runs optional business assertions on Pods where that check succeeds. A failing
request or assertion reports its Pod IP, check stage and response, and fails
the hook if no complete attempt succeeds before its deadline. Use
`kubectl -n hugegraph get pods -o wide` to map IPs to Pod names. Returning a value
or `false` alone is not a failure: use `assert` or throw an exception. Without a
script, the hook explicitly reports business assertions as skipped. The hook
creates no schema/data by default. Custom scripts use the hook's Server credential
(`admin` when authentication is enabled); read-only execution is not enforced,
so supply trusted, read-only assertions. The hook does not guarantee the first request
after startup succeeds; its retries allow transient elections to settle.

## Troubleshooting

| Symptom | First checks |
|---|---|
| PVC Pending | StorageClass/provisioner, matching PVs, PVC and Pod events; initial `WaitForFirstConsumer` Pending can be normal |
| Mount failure | Host directory, node affinity and image UID/GID permissions |
| ImagePullBackOff | Pod events, registry reachability, image tags/digests and `imagePullSecrets` |
| `HG_PD_AUTH_SECRET_KEY` missing | PD Pod Secret reference and key; chart injects the shared PD REST password automatically |
| Server storage wait timeout | Ready PD majority, Store registration, network policies and `server.storageWaitTimeoutSeconds` |
| NodePort/Ingress unreachable | Assigned port, reachable node/controller address, firewall and NetworkPolicy rules |
| REST works but Gremlin reports `Could not rebind` | Run `helm test`. Server images built from source that includes apache/hugegraph#3351 (the fix for #3228) rebind Gremlin when REST loads the graph; if it persists, check the Server log for `could not be bound in Gremlin Server` or `can't be rebound in Gremlin Server`, then replace the failing Server Pod after PD stabilizes and retry |

```bash
kubectl -n hugegraph get pods,pvc,svc
kubectl -n hugegraph describe pod <pod-name>
kubectl -n hugegraph logs <pod-name>
helm test hugegraph -n hugegraph --logs --timeout 5m
```

Never print credential values in diagnostic logs. Ready and `/versions` do not
prove graph binding or fresh UI login; verify graph queries and a new login too.
